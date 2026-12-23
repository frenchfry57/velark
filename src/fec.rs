//! XOR parity for fragmented media, on a channel dedicated to this format.
//!
//! [`encode`](crate::fec::encode) splits one frame into data fragments and `G` parity fragments.
//! Data fragment `i` belongs to group `i % G` and each group rebuilds at most
//! one lost fragment. Send the payloads unordered and in the order given, so a
//! run of up to `G` consecutive losses within a frame stays recoverable. Parity
//! detects no corruption. Integrity comes from QUIC authentication. See
//! `docs/fec.md` for the byte layout, overhead and limits.
//!
//! ```
//! use std::time::{Duration, Instant};
//! use velark::fec::{self, Packet, Reassembler};
//!
//! let now = Instant::now();
//! let mut rx = Reassembler::new(Duration::from_millis(80));
//! let mut sample = None;
//! for (n, payload) in fec::encode(7, 90, &[5; 3000], 1100, 2).unwrap().enumerate() {
//!     if n == 1 {
//!         continue; // Lost in transit.
//!     }
//!     sample = sample.or(rx.push(Packet::parse(&payload).unwrap(), now));
//! }
//! assert_eq!(sample.unwrap().data, [5; 3000]);
//! ```
use crate::{
    LatestSequence,
    media::{BudgetExhausted, MAX_PARTS, ReassemblyBudget, Reservation, Sample},
    wire::MAX_PAYLOAD,
};
use std::time::{Duration, Instant};

/// Bytes of FEC metadata ahead of every fragment.
pub const HEADER: usize = 20;
/// Largest data or parity fragment. A frame holds at most `MAX_PARTS` of them.
pub const BODY: usize = MAX_PAYLOAD - HEADER;
const VERSION: u8 = 1;

type Slot = Option<Box<[u8]>>;
// `ReassemblyBudget::cost` must cover a data and a parity slot per fragment,
// plus the fragments and the contiguous output.
const _: () =
    assert!(2 * BODY + 2 * size_of::<Slot>() <= 2 * crate::media::BODY + size_of::<Slot>());

/// One data or parity fragment, with enough metadata to stand alone.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct Packet<'a> {
    pub frame: u32,
    pub timestamp: u32,
    /// Bytes in the whole frame.
    pub length: u32,
    /// Bytes in every data fragment except possibly the last.
    pub size: u16,
    /// Number of parity groups in this frame.
    pub groups: u16,
    /// Data fragment number, or group number for parity.
    pub index: u16,
    pub parity: bool,
    pub data: &'a [u8],
}

impl<'a> Packet<'a> {
    /// Number of data fragments, if the declared length and size are in range.
    pub fn count(&self) -> Option<u16> {
        if !(1..=BODY).contains(&usize::from(self.size)) {
            return None;
        }
        let count = self.length.div_ceil(u32::from(self.size));
        (1..=u32::from(MAX_PARTS))
            .contains(&count)
            .then_some(count as u16)
    }

    /// Whether the metadata is consistent and `data` has the exact length it implies.
    pub fn valid(&self) -> bool {
        let Some(count) = self.count() else {
            return false;
        };
        let limit = if self.parity { self.groups } else { count };
        // A parity fragment is as long as the first, longest, member of its group.
        (1..=count).contains(&self.groups)
            && self.index < limit
            && self.data.len() == fragment_len(self.length, self.size, usize::from(self.index))
    }

    pub fn encode(&self) -> Option<Vec<u8>> {
        if !self.valid() {
            return None;
        }
        let mut out = Vec::with_capacity(HEADER + self.data.len());
        out.extend([VERSION, u8::from(self.parity)]);
        out.extend(self.groups.to_be_bytes());
        out.extend(self.frame.to_be_bytes());
        out.extend(self.timestamp.to_be_bytes());
        out.extend(self.length.to_be_bytes());
        out.extend(self.size.to_be_bytes());
        out.extend(self.index.to_be_bytes());
        out.extend_from_slice(self.data);
        Some(out)
    }

    pub fn parse(input: &'a [u8]) -> Option<Self> {
        use bytes::Buf;
        let (mut head, data) = input.split_at_checked(HEADER)?;
        let (version, kind) = (head.get_u8(), head.get_u8());
        if version != VERSION || kind > 1 {
            return None;
        }
        let packet = Self {
            parity: kind == 1,
            groups: head.get_u16(),
            frame: head.get_u32(),
            timestamp: head.get_u32(),
            length: head.get_u32(),
            size: head.get_u16(),
            index: head.get_u16(),
            data,
        };
        packet.valid().then_some(packet)
    }

    /// Everything that all packets of one frame must agree on.
    fn shape(&self) -> (u32, u32, u32, u16, u16) {
        (
            self.frame,
            self.timestamp,
            self.length,
            self.size,
            self.groups,
        )
    }
}

impl std::fmt::Debug for Packet<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Packet")
            .field("frame", &self.frame)
            .field("parity", &self.parity)
            .field("index", &self.index)
            .field("bytes", &self.data.len())
            .finish_non_exhaustive()
    }
}

fn fragment_len(length: u32, size: u16, index: usize) -> usize {
    (length as usize)
        .saturating_sub(index * usize::from(size))
        .min(usize::from(size))
}

fn xor(into: &mut [u8], from: &[u8]) {
    for (a, b) in into.iter_mut().zip(from) {
        *a ^= b;
    }
}

/// Payloads for one frame, ready for `Sender::send` or `queue::Pending` in
/// unordered mode. Keep their order. `groups` is capped at the data fragment
/// count, so a one-fragment frame gets a single copy as its parity.
///
/// Returns None for zero groups, an empty frame, a payload limit that leaves no
/// room after [HEADER], or a frame needing more than `MAX_PARTS` data fragments.
pub fn encode(
    frame: u32,
    timestamp: u32,
    data: &[u8],
    payload_limit: usize,
    groups: u16,
) -> Option<impl ExactSizeIterator<Item = Vec<u8>>> {
    let size = payload_limit.min(MAX_PAYLOAD).checked_sub(HEADER)?;
    if size == 0 || groups == 0 {
        return None;
    }
    let count = data.len().div_ceil(size);
    if !(1..=usize::from(MAX_PARTS)).contains(&count) {
        return None;
    }
    let groups = usize::from(groups).min(count);
    let head = Packet {
        frame,
        timestamp,
        length: data.len() as u32,
        size: size as u16,
        groups: groups as u16,
        index: 0,
        parity: false,
        data: &[],
    };
    // Position n belongs to group n % groups for data and parity alike, so any
    // `groups` consecutive packets touch each group once.
    Some((0..count + groups).map(move |n| {
        if n < count {
            let start = n * size;
            let part = &data[start..data.len().min(start + size)];
            let packet = Packet {
                index: n as u16,
                data: part,
                ..head
            };
            return packet.encode().expect("fragment matches its frame");
        }
        let group = n % groups;
        let mut sum = vec![0; fragment_len(head.length, head.size, group)];
        for part in data.chunks(size).skip(group).step_by(groups) {
            xor(&mut sum, part);
        }
        let packet = Packet {
            index: group as u16,
            parity: true,
            data: &sum,
            ..head
        };
        packet.encode().expect("parity matches its frame")
    }))
}

struct Pending {
    shape: (u32, u32, u32, u16, u16),
    data: Vec<Slot>,
    parity: Vec<Slot>,
    missing: usize,
    deadline: Instant,
    _reservation: Option<Reservation>,
}

impl Pending {
    fn insert(&mut self, p: Packet<'_>) {
        let index = usize::from(p.index);
        let group = if p.parity {
            self.parity[index].get_or_insert_with(|| p.data.into());
            index
        } else {
            if self.data[index].is_some() {
                return;
            }
            self.data[index] = Some(p.data.into());
            self.missing -= 1;
            index % self.parity.len()
        };
        self.repair(group);
    }

    /// Rebuild the only hole in a group. Parity is dropped once it has no use,
    /// so a group never holds more fragments than it has members.
    fn repair(&mut self, group: usize) {
        let step = self.parity.len();
        let mut holes = (group..self.data.len())
            .step_by(step)
            .filter(|&i| self.data[i].is_none());
        let (first, second) = (holes.next(), holes.next());
        let Some(hole) = first else {
            self.parity[group] = None;
            return;
        };
        if second.is_some() {
            return;
        }
        let Some(mut sum) = self.parity[group].take() else {
            return;
        };
        for part in self.data.iter().skip(group).step_by(step).flatten() {
            xor(&mut sum, part);
        }
        let (_, _, length, size, _) = self.shape;
        let mut sum = sum.into_vec();
        sum.truncate(fragment_len(length, size, hole));
        self.data[hole] = Some(sum.into_boxed_slice());
        self.missing -= 1;
    }

    fn finish(self) -> Sample {
        let (frame, timestamp, length, _, _) = self.shape;
        let mut data = Vec::with_capacity(length as usize);
        for part in self.data.iter().flatten() {
            data.extend_from_slice(part);
        }
        Sample {
            frame,
            timestamp,
            data,
        }
    }
}

/// Holds at most one incomplete frame for one channel, like
/// [crate::media::Reassembler]. A packet of a newer frame abandons the older one.
pub struct Reassembler {
    latest: LatestSequence,
    current: Option<Pending>,
    ttl: Duration,
    budget: Option<ReassemblyBudget>,
}

impl Reassembler {
    /// Apply the protocol limits to one channel without an aggregate budget.
    /// A zero `ttl` accepts nothing.
    pub fn new(ttl: Duration) -> Self {
        Self {
            latest: Default::default(),
            current: None,
            ttl,
            budget: None,
        }
    }

    /// Charge each frame [ReassemblyBudget::cost] of its data fragment count,
    /// which also covers its parity.
    pub fn with_budget(ttl: Duration, budget: ReassemblyBudget) -> Self {
        Self {
            budget: Some(budget),
            ..Self::new(ttl)
        }
    }

    pub fn expire(&mut self, now: Instant) {
        if self.current.as_ref().is_some_and(|f| now >= f.deadline) {
            self.current = None;
        }
    }

    /// Returns None for dropped, incomplete or over-budget frames.
    pub fn push(&mut self, p: Packet<'_>, now: Instant) -> Option<Sample> {
        self.try_push(p, now).ok().flatten()
    }

    /// Returns each frame at most once, as soon as its data is complete or
    /// rebuilt. Admission failure drops the entire frame. Later packets of that
    /// frame cannot restart allocation or extend a previous deadline.
    pub fn try_push(
        &mut self,
        p: Packet<'_>,
        now: Instant,
    ) -> Result<Option<Sample>, BudgetExhausted> {
        self.expire(now);
        let Some(count) = p.count().filter(|_| p.valid()) else {
            return Ok(None);
        };
        if self.latest.accept(p.frame) {
            // Release the superseded frame before claiming space for its replacement.
            self.current = None;
            let reservation = self.budget.as_ref().map(|b| b.acquire(count)).transpose()?;
            let Some(deadline) = now.checked_add(self.ttl).filter(|&d| d > now) else {
                return Ok(None);
            };
            self.current = Some(Pending {
                shape: p.shape(),
                data: vec![None; usize::from(count)],
                parity: vec![None; usize::from(p.groups)],
                missing: usize::from(count),
                deadline,
                _reservation: reservation,
            });
        }
        let Some(frame) = self.current.as_mut().filter(|f| f.shape == p.shape()) else {
            return Ok(None);
        };
        frame.insert(p);
        if frame.missing != 0 {
            return Ok(None);
        }
        Ok(self.current.take().map(Pending::finish))
    }
}
