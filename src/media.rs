pub const PREFIX: usize = 12;
pub const BODY: usize = crate::wire::MAX_PAYLOAD - PREFIX;
pub const MAX_PARTS: u16 = 256;
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct Chunk<'a> {
    pub frame: u32,
    pub timestamp: u32,
    pub index: u16,
    pub count: u16,
    pub data: &'a [u8],
}
impl Chunk<'_> {
    pub fn valid(&self) -> bool {
        self.index < self.count && self.count <= MAX_PARTS && (1..=BODY).contains(&self.data.len())
    }
    pub fn encode(&self) -> Option<Vec<u8>> {
        if !self.valid() {
            return None;
        }
        let mut out = Vec::with_capacity(PREFIX + self.data.len());
        self.append_to(&mut out);
        Some(out)
    }
    pub(crate) fn append_to(&self, out: &mut Vec<u8>) {
        out.extend(self.frame.to_be_bytes());
        out.extend(self.timestamp.to_be_bytes());
        out.extend(self.index.to_be_bytes());
        out.extend(self.count.to_be_bytes());
        out.extend_from_slice(self.data);
    }
}
impl<'a> Chunk<'a> {
    pub fn parse(input: &'a [u8]) -> Option<Self> {
        let (head, data) = input.split_at_checked(PREFIX)?;
        let mut b = head;
        use bytes::Buf;
        let part = Self {
            frame: b.get_u32(),
            timestamp: b.get_u32(),
            index: b.get_u16(),
            count: b.get_u16(),
            data,
        };
        part.valid().then_some(part)
    }
}
pub fn chunks(
    frame: u32,
    timestamp: u32,
    data: &[u8],
    payload_limit: usize,
) -> Option<impl ExactSizeIterator<Item = Chunk<'_>>> {
    let size = payload_limit
        .min(crate::wire::MAX_PAYLOAD)
        .checked_sub(PREFIX + 1)?
        + 1;
    let count = data.len().div_ceil(size);
    if !(1..=usize::from(MAX_PARTS)).contains(&count) {
        return None;
    }
    Some(data.chunks(size).enumerate().map(move |(i, data)| Chunk {
        frame,
        timestamp,
        index: i as u16,
        count: count as u16,
        data,
    }))
}
pub struct Assembly {
    bytes: usize,
    frame: u32,
    timestamp: u32,
    parts: Vec<Option<Box<[u8]>>>,
    remaining: usize,
}
#[derive(PartialEq, Eq, Debug)]
pub enum Part {
    Invalid,
    Duplicate,
    Added,
    Complete,
}
impl Assembly {
    pub fn start(p: Chunk<'_>) -> Option<Self> {
        if !p.valid() {
            return None;
        }
        let mut a = Self {
            bytes: 0,
            frame: p.frame,
            timestamp: p.timestamp,
            parts: vec![None; p.count as usize],
            remaining: p.count as usize,
        };
        a.insert(p);
        Some(a)
    }
    pub fn insert(&mut self, p: Chunk<'_>) -> Part {
        if !p.valid()
            || p.frame != self.frame
            || p.timestamp != self.timestamp
            || p.count as usize != self.parts.len()
        {
            return Part::Invalid;
        }
        let slot = &mut self.parts[p.index as usize];
        if slot.is_some() {
            return Part::Duplicate;
        }
        *slot = Some(p.data.into());
        self.remaining -= 1;
        self.bytes += p.data.len();
        if self.remaining == 0 {
            Part::Complete
        } else {
            Part::Added
        }
    }
    pub fn finish(self) -> Option<Vec<u8>> {
        if self.remaining != 0 {
            return None;
        }
        let mut out = Vec::with_capacity(self.bytes);
        for part in self.parts {
            out.extend_from_slice(&part?);
        }
        Some(out)
    }
}
impl Assembly {
    pub fn buffered(&self) -> usize {
        self.bytes
    }
}
use std::time::{Duration, Instant};
pub struct TimedFrame {
    inner: Assembly,
    deadline: Instant,
}
impl TimedFrame {
    pub fn start(p: Chunk<'_>, now: Instant, ttl: Duration) -> Option<Self> {
        if ttl.is_zero() {
            return None;
        }
        Some(Self {
            inner: Assembly::start(p)?,
            deadline: now.checked_add(ttl)?,
        })
    }
    pub fn expired(&self, now: Instant) -> bool {
        now >= self.deadline
    }
    pub fn insert(&mut self, p: Chunk<'_>, now: Instant) -> Option<Part> {
        (!self.expired(now)).then(|| self.inner.insert(p))
    }
    pub fn finish(self, now: Instant) -> Option<Vec<u8>> {
        if self.expired(now) {
            return None;
        }
        self.inner.finish()
    }
}
#[derive(PartialEq, Eq)]
pub struct Sample {
    pub frame: u32,
    pub timestamp: u32,
    pub data: Vec<u8>,
}
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

/// Shared across channels and connections by cloning the handle.
/// Accounts for fragment payloads, slot storage and the contiguous output
/// during reconstruction. Caller-held samples are outside this budget.
#[derive(Clone)]
pub struct ReassemblyBudget(Arc<AtomicUsize>);

impl ReassemblyBudget {
    pub fn new(bytes: usize) -> Self {
        Self(Arc::new(AtomicUsize::new(bytes)))
    }

    pub fn available(&self) -> usize {
        self.0.load(Ordering::Relaxed)
    }

    /// Reserve worst-case storage per declared part, even for short fragments.
    pub fn cost(count: u16) -> Option<usize> {
        if !(1..=MAX_PARTS).contains(&count) {
            return None;
        }
        let per_part = 2 * BODY + std::mem::size_of::<Option<Box<[u8]>>>();
        usize::from(count).checked_mul(per_part)
    }

    pub(crate) fn acquire(&self, count: u16) -> Result<Reservation, BudgetExhausted> {
        let bytes = Self::cost(count).ok_or(BudgetExhausted)?;
        // Only the counter is shared. Each assembly owns its payload buffers.
        self.0
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |remaining| {
                remaining.checked_sub(bytes)
            })
            .map_err(|_| BudgetExhausted)?;
        Ok(Reservation {
            budget: self.clone(),
            bytes,
        })
    }
}

#[derive(Debug, PartialEq, Eq)]
pub struct BudgetExhausted;
impl std::fmt::Display for BudgetExhausted {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("media reassembly budget exhausted")
    }
}
impl std::error::Error for BudgetExhausted {}

pub(crate) struct Reservation {
    budget: ReassemblyBudget,
    bytes: usize,
}
impl Drop for Reservation {
    fn drop(&mut self) {
        self.budget.0.fetch_add(self.bytes, Ordering::Relaxed);
    }
}

struct PendingFrame {
    frame: TimedFrame,
    _reservation: Option<Reservation>,
}

pub struct Reassembler {
    latest: crate::LatestSequence,
    current: Option<PendingFrame>,
    ttl: Duration,
    budget: Option<ReassemblyBudget>,
}
impl Reassembler {
    /// Apply the protocol limits to one channel without an aggregate budget.
    pub fn new(ttl: Duration) -> Self {
        Self {
            latest: Default::default(),
            current: None,
            ttl,
            budget: None,
        }
    }

    pub fn with_budget(ttl: Duration, budget: ReassemblyBudget) -> Self {
        Self {
            budget: Some(budget),
            ..Self::new(ttl)
        }
    }

    pub fn expire(&mut self, now: Instant) {
        if self.current.as_ref().is_some_and(|x| x.frame.expired(now)) {
            self.current = None
        }
    }

    /// Returns None for dropped, incomplete or over-budget frames.
    pub fn push(&mut self, p: Chunk<'_>, now: Instant) -> Option<Sample> {
        self.try_push(p, now).ok().flatten()
    }

    /// Admission failure drops the entire frame. Later parts of that frame
    /// cannot restart allocation or extend a previous deadline.
    pub fn try_push(
        &mut self,
        p: Chunk<'_>,
        now: Instant,
    ) -> Result<Option<Sample>, BudgetExhausted> {
        self.expire(now);
        if !p.valid() {
            return Ok(None);
        }
        if self.latest.accept(p.frame) {
            // Release the superseded frame before claiming space for its replacement.
            self.current = None;
            let reservation = self
                .budget
                .as_ref()
                .map(|b| b.acquire(p.count))
                .transpose()?;
            let Some(frame) = TimedFrame::start(p, now, self.ttl) else {
                return Ok(None);
            };
            self.current = Some(PendingFrame {
                frame,
                _reservation: reservation,
            });
        } else {
            let Some(active) = &mut self.current else {
                return Ok(None);
            };
            if active.frame.insert(p, now) != Some(Part::Complete) {
                return Ok(None);
            }
        }
        if self
            .current
            .as_ref()
            .is_none_or(|f| f.frame.inner.remaining != 0)
        {
            return Ok(None);
        }
        let data = self
            .current
            .take()
            .and_then(|active| active.frame.finish(now));
        Ok(data.map(|data| Sample {
            frame: p.frame,
            timestamp: p.timestamp,
            data,
        }))
    }
}
pub struct SampleClock {
    rate: std::num::NonZeroU32,
    ticks: u32,
}
impl SampleClock {
    pub fn new(rate: u32, initial: u32) -> Option<Self> {
        Some(Self {
            rate: rate.try_into().ok()?,
            ticks: initial,
        })
    }
    pub fn advance(&mut self, frames: u32) -> u32 {
        let start = self.ticks;
        self.ticks = self.ticks.wrapping_add(frames);
        start
    }
    pub fn duration(&self, frames: u32) -> Duration {
        Duration::from_nanos(u64::from(frames) * 1_000_000_000 / u64::from(self.rate.get()))
    }
}
impl std::fmt::Debug for Sample {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Sample")
            .field("frame", &self.frame)
            .field("bytes", &self.data.len())
            .finish_non_exhaustive()
    }
}
impl std::fmt::Debug for Chunk<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Chunk")
            .field("frame", &self.frame)
            .field("bytes", &self.data.len())
            .finish_non_exhaustive()
    }
}
