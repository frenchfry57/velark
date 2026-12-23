use crate::wire::{HEADER, MAX_PAYLOAD, Mode};
use std::time::Instant;
#[derive(Debug, Copy, Clone, Eq, PartialEq, Ord, PartialOrd)]
pub enum Priority {
    Interactive,
    Audio,
    Video,
    Background,
}
#[derive(Clone)]
pub struct Pending {
    pub channel: u8,
    pub mode: Mode,
    pub priority: Priority,
    pub deadline: Instant,
    data: bytes::Bytes,
}
impl Pending {
    pub fn new(
        channel: u8,
        mode: Mode,
        priority: Priority,
        deadline: Instant,
        data: &[u8],
    ) -> Option<Self> {
        (data.len() <= MAX_PAYLOAD).then(|| Self {
            channel,
            mode,
            priority,
            deadline,
            data: bytes::Bytes::copy_from_slice(data),
        })
    }
    pub fn payload(&self) -> &[u8] {
        &self.data
    }
}
#[derive(Debug, Copy, Clone, Eq, PartialEq)]
pub enum Admission {
    Queued,
    Full,
    Expired,
    Replaced,
}
pub struct Queue {
    fair: Option<Fair>,
    reserve: Option<(usize, usize)>,
    slots: usize,
    budget: usize,
    bytes: usize,
    items: std::collections::VecDeque<Pending>,
}
impl Queue {
    pub fn new(slots: usize, budget: usize) -> Self {
        Self {
            fair: None,
            reserve: None,
            slots,
            budget,
            bytes: 0,
            items: Default::default(),
        }
    }
    pub fn bytes(&self) -> usize {
        self.bytes
    }
    pub fn depth(&self) -> usize {
        self.items.len()
    }
    /// Reserve packet slots and payload bytes for locally classified interactive work.
    /// Configure an empty queue. A zero reserve preserves the default policy.
    pub fn reserve_interactive(&mut self, slots: usize, bytes: usize) -> bool {
        if !self.items.is_empty() || slots > self.slots || bytes > self.budget {
            return false;
        }
        self.reserve = if slots == 0 && bytes == 0 {
            None
        } else {
            Some((slots, bytes))
        };
        true
    }
    fn fits_reserve(&self, item: &Pending, replaced: Option<usize>) -> bool {
        let Some((slots, bytes)) = self.reserve else {
            return true;
        };
        if item.priority == Priority::Interactive {
            return true;
        }
        // Exclude the old value only for a genuine latest-mode replacement.
        let (mut used_slots, mut used_bytes) = (0, 0);
        for (i, p) in self.items.iter().enumerate() {
            if Some(i) != replaced && p.priority != Priority::Interactive {
                used_slots += 1;
                used_bytes += p.data.len();
            }
        }
        used_slots < self.slots - slots && item.data.len() <= self.budget - bytes - used_bytes
    }
    pub fn push(&mut self, item: Pending, now: Instant) -> Admission {
        self.expire(now);
        if item.deadline <= now {
            return Admission::Expired;
        }
        let replaced = if item.mode == Mode::Latest {
            self.items
                .iter()
                .position(|p| p.mode == Mode::Latest && p.channel == item.channel)
        } else {
            None
        };
        let old_bytes = replaced.map_or(0, |i| self.items[i].data.len());
        let rest = self.bytes - old_bytes;
        if (replaced.is_none() && self.depth() >= self.slots)
            || item.data.len() > self.budget - rest
            || !self.fits_reserve(&item, replaced)
        {
            return Admission::Full;
        }
        self.bytes = rest + item.data.len();
        if let Some(index) = replaced {
            self.items[index] = item;
            Admission::Replaced
        } else {
            self.items.push_back(item);
            Admission::Queued
        }
    }
}
impl Queue {
    pub fn expire(&mut self, now: Instant) -> usize {
        let before = self.depth();
        self.items.retain(|p| {
            if p.deadline <= now {
                self.bytes -= p.data.len();
                false
            } else {
                true
            }
        });
        before - self.depth()
    }
}
impl Queue {
    pub fn pop(&mut self, now: Instant) -> Option<Pending> {
        self.select(now, Policy::Priority)
    }
}
impl Queue {
    pub fn cancel(&mut self, channel: u8) -> usize {
        let before = self.depth();
        self.items.retain(|p| {
            if p.channel == channel {
                self.bytes -= p.data.len();
                false
            } else {
                true
            }
        });
        before - self.depth()
    }
}
/// Byte shares for the four [Priority] classes, listed in declaration order.
///
/// Install them with [Queue::set_shares]. `docs/scheduling.md` states the bounds.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Shares {
    weights: [u16; 4],
    burst: u16,
}
impl Shares {
    /// Weights are relative. `[4, 2, 3, 1]` gives video three tenths of the bytes
    /// while every class has work. Zero is rejected, so every class makes progress.
    pub fn new(weights: [u16; 4]) -> Option<Self> {
        (!weights.contains(&0)).then_some(Self {
            weights,
            burst: (MAX_PAYLOAD + HEADER) as u16,
        })
    }
    /// How many bytes [Priority::Interactive] may run ahead of its share while
    /// still being sent first. Defaults to one full frame. Zero removes the
    /// precedence and leaves only the weight.
    pub fn interactive_burst(mut self, bytes: u16) -> Self {
        self.burst = bytes;
        self
    }
}
// Start-time fair queuing over the classes. Each class tags how far its sent bytes
// reach in weighted virtual time, and the lowest start tag goes next.
struct Fair {
    shares: Shares,
    // Virtual time per byte. Scaling by the product of all weights keeps it exact.
    step: [u128; 4],
    finish: [u128; 4],
    // Raising an idle class's tag to this stops it from banking credit.
    clock: u128,
}
#[derive(Clone, Copy)]
struct Charge {
    class: usize,
    clock: u128,
    finish: u128,
}
impl Fair {
    fn new(shares: Shares) -> Self {
        let product: u128 = shares.weights.iter().map(|&w| u128::from(w)).product();
        Self {
            shares,
            step: shares.weights.map(|w| product / u128::from(w)),
            finish: [0; 4],
            clock: 0,
        }
    }
    // Reads state only, so a refused or repeated choice costs nothing.
    fn pick<'a>(
        &self,
        items: &'a std::collections::VecDeque<Pending>,
    ) -> Option<(usize, &'a Pending, Charge)> {
        let mut heads: [Option<(usize, &Pending)>; 4] = [None; 4];
        for (i, p) in items.iter().enumerate() {
            let head = &mut heads[p.priority as usize];
            if head.is_none_or(|(_, h)| p.deadline < h.deadline) {
                *head = Some((i, p));
            }
        }
        let start = self.finish.map(|f| f.max(self.clock));
        // Ties go to the higher priority class.
        let (first, clock) = (0..4)
            .filter(|&c| heads[c].is_some())
            .map(|c| (c, start[c]))
            .min_by_key(|&(_, s)| s)?;
        let interactive = Priority::Interactive as usize;
        let ahead = u128::from(self.shares.burst) * self.step[interactive];
        let class = if heads[interactive].is_some() && start[interactive] <= clock + ahead {
            interactive
        } else {
            first
        };
        let (index, item) = heads[class]?;
        let finish = start[class] + (item.data.len() + HEADER) as u128 * self.step[class];
        Some((
            index,
            item,
            Charge {
                class,
                clock,
                finish,
            },
        ))
    }
}
impl Queue {
    /// Opt in to weighted byte shares, or pass None to return to strict priority.
    ///
    /// Shares change what [Policy::Priority] does on this queue, including [Queue::pop].
    /// [Policy::Deadline] ignores them. Passing different shares restarts the
    /// accounting, so call this on configuration changes, not per packet.
    pub fn set_shares(&mut self, shares: Option<Shares>) {
        if self.fair.as_ref().map(|f| f.shares) != shares {
            self.fair = shares.map(Fair::new);
        }
    }
}
/// The order [Queue::take] serves in.
#[derive(Clone, Copy, Debug)]
pub enum Policy {
    Priority,
    Deadline,
}
impl Queue {
    pub fn select(&mut self, now: Instant, policy: Policy) -> Option<Pending> {
        self.take(now, policy, None).ok().flatten()
    }
}
pub struct Pacer {
    rate: u64,
    capacity: u128,
    credit: u128,
    last: Instant,
}
const UNIT: u128 = 1_000_000_000;
impl Pacer {
    pub fn new(bytes_per_second: u64, burst: u32, now: Instant) -> Option<Self> {
        let capacity = u128::from(burst) * UNIT;
        (bytes_per_second > 0 && burst > 0).then_some(Self {
            rate: bytes_per_second,
            capacity,
            credit: capacity,
            last: now,
        })
    }
    /// Change the refill rate. Time up to `now` is first credited at the old rate,
    /// still capped at the burst, so a change grants no extra credit. Waits computed
    /// earlier are stale. Returns false and changes nothing for a zero rate.
    pub fn set_rate(&mut self, bytes_per_second: u64, now: Instant) -> bool {
        if bytes_per_second == 0 {
            return false;
        }
        self.allow(0, now);
        self.rate = bytes_per_second;
        true
    }
    pub fn allow(&mut self, bytes: u32, now: Instant) -> bool {
        let refill = now
            .saturating_duration_since(self.last)
            .as_nanos()
            .saturating_mul(self.rate as u128);
        self.last = self.last.max(now);
        self.credit = self.credit.saturating_add(refill).min(self.capacity);
        let cost = u128::from(bytes) * UNIT;
        if cost > self.credit {
            return false;
        }
        self.credit -= cost;
        true
    }
}
#[derive(Debug)]
pub struct Paced;
impl Queue {
    pub fn take(
        &mut self,
        now: Instant,
        policy: Policy,
        pacer: Option<&mut Pacer>,
    ) -> Result<Option<Pending>, Paced> {
        self.expire(now);
        let Some((index, item, charge)) = self.candidate(policy) else {
            return Ok(None);
        };
        if let Some(p) = pacer
            && !p.allow((item.data.len() + HEADER) as u32, now)
        {
            return Err(Paced);
        }
        if let (Some(fair), Some(c)) = (&mut self.fair, charge) {
            fair.clock = c.clock;
            fair.finish[c.class] = c.finish;
        }
        let item = self.items.remove(index);
        if let Some(p) = &item {
            self.bytes -= p.data.len()
        }
        Ok(item)
    }
}
impl Pacer {
    pub fn for_datagrams(rate: u64, burst: u32, now: Instant) -> Option<Self> {
        if (burst as usize) < MAX_PAYLOAD + HEADER {
            return None;
        }
        Self::new(rate, burst, now)
    }
    /// None means the requested size can never fit.
    pub fn wait_for(&mut self, bytes: u32, now: Instant) -> Option<std::time::Duration> {
        self.allow(0, now);
        let cost = u128::from(bytes) * UNIT;
        if cost > self.capacity {
            return None;
        }
        let ns = cost.saturating_sub(self.credit).div_ceil(self.rate as u128);
        Some(std::time::Duration::from_nanos(ns as u64))
    }
}
impl Queue {
    // The charge is present only when shares apply, and take alone records it.
    fn candidate(&self, policy: Policy) -> Option<(usize, &Pending, Option<Charge>)> {
        let it = self.items.iter().enumerate();
        let strict = match policy {
            Policy::Priority => {
                if let Some(fair) = &self.fair {
                    return fair.pick(&self.items).map(|(i, p, c)| (i, p, Some(c)));
                }
                it.min_by_key(|(_, p)| (p.priority, p.deadline))
            }
            Policy::Deadline => it.min_by_key(|(_, p)| (p.deadline, p.priority)),
        };
        strict.map(|(i, p)| (i, p, None))
    }
    pub fn wake_after(
        &mut self,
        now: Instant,
        policy: Policy,
        pacer: &mut Pacer,
    ) -> Option<std::time::Duration> {
        self.expire(now);
        let (_, p, _) = self.candidate(policy)?;
        let expiry = self
            .items
            .iter()
            .map(|p| p.deadline)
            .min()?
            .saturating_duration_since(now);
        let wait = pacer
            .wait_for((p.data.len() + HEADER) as u32, now)
            .unwrap_or(expiry);
        Some(wait.min(expiry))
    }
}
impl std::fmt::Debug for Pending {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Pending")
            .field("channel", &self.channel)
            .field("bytes", &self.data.len())
            .finish_non_exhaustive()
    }
}
