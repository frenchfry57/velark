//! Unreliable messages: what the sender keeps for repair, and reassembly.
use crate::{
    channel::{ChannelConfig, Mode, Violation, Written},
    fec,
    repair::{Capacity, Path},
    replay::Window,
    time::{Duration, Instant},
    wire::{Data, MAX_FRAGMENT, MAX_SMALL, Shard, short_enough},
};
use std::collections::VecDeque;

/// Messages one channel may keep, sent or not.
const MAX_KEPT: usize = 4096;
const SPARE: usize = 8;
/// Most messages in reassembly at once, whatever their size.
const MAX_PARTIALS: usize = 64;
/// Allowance for scheduling when judging whether a message can still make it.
const MARGIN: Duration = Duration::from_millis(5);

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Unit {
    Unsent,
    Flying,
    Lost,
    Acked,
}

/// The state of every unit of a message. Most messages have just one.
struct Units {
    one: Unit,
    /// Empty unless there are several.
    many: Vec<Unit>,
}
impl Units {
    fn len(&self) -> usize {
        self.many.len().max(1)
    }
    fn get(&self, i: usize) -> Option<Unit> {
        if self.many.is_empty() {
            (i == 0).then_some(self.one)
        } else {
            self.many.get(i).copied()
        }
    }
    fn set(&mut self, i: usize, unit: Unit) {
        if self.many.is_empty() {
            self.one = unit;
        } else {
            self.many[i] = unit;
        }
    }
    fn first_lost(&self) -> Option<usize> {
        (0..self.len()).find(|&i| self.get(i) == Some(Unit::Lost))
    }
}

/// One message. Its units are the data shards followed by parity shards.
struct Message {
    data: Vec<u8>,
    units: Units,
    /// Data shards. The receiver needs this many distinct units.
    k: u16,
    /// Units before this one were sent at least once.
    next: u16,
    acked: u16,
    flying: u16,
    lost: u16,
    /// Unsent parts are worthless from here on.
    stale: Instant,
    /// Repairs must arrive before this.
    expires: Instant,
    done: bool,
}
impl Message {
    fn wants_repair(&self, arrival: Instant) -> bool {
        if self.done || self.lost == 0 || arrival > self.expires {
            return false;
        }
        let coming = self.acked + self.flying + (self.units.len() as u16 - self.next);
        coming < self.k
    }
}

/// Sending side of an unreliable channel.
pub(crate) struct Outbox {
    mode: Mode,
    id: u8,
    max_age: Option<Duration>,
    max_bytes: usize,
    repair: bool,
    /// Contiguous sequence numbers starting at `base`.
    kept: VecDeque<Message>,
    base: u32,
    /// The newest message known to have arrived.
    heard: u32,
    bytes: usize,
    /// Index of the first message with units never sent.
    fresh: usize,
    /// Some message may want a retransmission.
    lossy: bool,
    spare: Vec<(Vec<u8>, Vec<Unit>)>,
    path: Path,
    /// Parity counts already worked out for the current path.
    plans: Vec<(u16, u16)>,
    /// Room to write parity in. Empty until the first is sent: most channels never need it.
    parity: Vec<u8>,
    /// Messages dropped before being sent completely.
    pub dropped: u64,
}

impl Outbox {
    pub fn new(cfg: &ChannelConfig) -> Self {
        Self {
            mode: cfg.mode,
            id: cfg.id,
            max_age: cfg.max_age.map(Into::into),
            max_bytes: cfg.queue_bytes,
            repair: cfg.repair,
            kept: VecDeque::new(),
            base: 0,
            heard: 0,
            bytes: 0,
            fresh: 0,
            lossy: false,
            spare: Vec::new(),
            path: Path::default(),
            plans: Vec::new(),
            parity: Vec::new(),
            dropped: 0,
        }
    }

    pub fn retained(&self) -> usize {
        self.bytes
    }

    /// Recomputed before each admission when the session has a shared budget.
    pub fn limit(&mut self, bytes: usize) {
        self.max_bytes = bytes;
    }

    /// Plan for changed path conditions.
    pub fn adapt(&mut self, path: &Path) {
        self.path = *path;
        self.plans.clear();
    }
    fn plan(&mut self, k: usize) -> usize {
        if !self.repair || !(2..=fec::MAX_DATA).contains(&k) {
            return 0;
        }
        if let Some((_, r)) = self.plans.iter().find(|p| p.0 as usize == k) {
            return *r as usize;
        }
        let r = self.path.parity(k, Path::lifetime(self.max_age));
        if self.plans.len() < 32 {
            self.plans.push((k as u16, r as u16));
        }
        r
    }

    /// Nothing new is waiting for its first transmission.
    pub fn idle(&self) -> bool {
        self.fresh == self.kept.len()
    }
    pub fn waiting(&self) -> bool {
        !self.idle() || self.lossy
    }

    #[inline(always)]
    fn insert(&mut self, now: Instant, payload: &[u8], parity: usize) -> &mut Message {
        let k = payload.len().div_ceil(MAX_FRAGMENT).max(1);
        // Not the buffer of a much larger message: `queue_bytes` would not count the rest.
        let most = (2 * payload.len()).max(64);
        let fits = self.spare.iter().rposition(|s| s.0.capacity() <= most);
        let (mut data, mut many) = fits.map(|i| self.spare.swap_remove(i)).unwrap_or_default();
        data.clear();
        data.extend_from_slice(payload);
        many.clear();
        if k + parity > 1 {
            many.resize(k + parity, Unit::Unsent);
        }
        self.bytes += payload.len();
        self.kept.push_back(Message {
            data,
            units: Units {
                one: Unit::Unsent,
                many,
            },
            k: k as u16,
            next: 0,
            acked: 0,
            flying: 0,
            lost: 0,
            stale: self.max_age.map_or(Instant::FAR, |age| now + age),
            expires: now + Path::lifetime(self.max_age),
            done: false,
        });
        let last = self.kept.len() - 1;
        &mut self.kept[last]
    }

    /// Account for an unfragmented message that is being sent right now.
    #[inline(always)]
    pub fn direct(&mut self, now: Instant, payload: &[u8]) {
        if !self.repair {
            // Nothing is kept, and `idle` held, so the deque is empty.
            self.base = self.base.wrapping_add(1);
            return;
        }
        if self.mode == Mode::Latest {
            // This message replaces everything before it.
            self.clear();
        }
        self.expire(now);
        self.make_room(payload.len());
        let m = self.insert(now, payload, 0);
        m.units.set(0, Unit::Flying);
        m.next = 1;
        m.flying = 1;
        self.fresh = self.kept.len();
    }
    /// Whether the peer can tell the number of the next message from its low 16 bits.
    #[inline(always)]
    pub fn short(&self) -> bool {
        short_enough(self.next_number(), self.heard)
    }
    /// The number of the next message. Making room does not change it.
    pub fn next_number(&self) -> u32 {
        self.base.wrapping_add(self.kept.len() as u32)
    }

    pub fn enqueue(&mut self, now: Instant, payload: &[u8]) {
        // Each Latest enqueue replaces the previous unsent message. Only the
        // tail can still be wholly unsent. Earlier slots are already on the
        // wire or were retired behind a message that is still in progress.
        if self.mode == Mode::Latest && self.kept.back().is_some_and(|m| m.next == 0) {
            self.finish(self.kept.len() - 1);
        }
        self.make_room(payload.len());
        let k = payload.len().div_ceil(MAX_FRAGMENT).max(1);
        let parity = self.plan(k);
        self.insert(now, payload, parity);
        self.settle();
    }

    /// Drop the oldest messages until `len` more bytes fit.
    fn make_room(&mut self, len: usize) {
        while self.kept.len() >= MAX_KEPT || self.bytes + len > self.max_bytes {
            // Prefer messages that were sent, then whole unsent ones. A message
            // in the middle of its first transmission goes last.
            let victim = (0..self.kept.len())
                .find(|&i| {
                    let m = &self.kept[i];
                    !m.done && (i < self.fresh || m.next == 0)
                })
                .or_else(|| (0..self.kept.len()).find(|&i| !self.kept[i].done));
            let Some(i) = victim else { break };
            self.finish(i);
            self.settle();
        }
    }

    /// Release a message. Its slot stays until everything before it is gone too.
    /// Settle everything at once, the usual end of a lone message.
    fn clear(&mut self) {
        while let Some(m) = self.kept.pop_front() {
            self.base = self.base.wrapping_add(1);
            if !m.done {
                self.dropped += u64::from(m.next < m.k);
                self.recycle(m.data, m.units.many);
            }
        }
        self.bytes = 0;
        self.fresh = 0;
    }
    fn recycle(&mut self, data: Vec<u8>, units: Vec<Unit>) {
        if self.spare.len() < SPARE && data.capacity() <= 64 * 1024 {
            self.spare.push((data, units));
        }
    }
    fn finish(&mut self, i: usize) {
        let m = &mut self.kept[i];
        if m.done {
            return;
        }
        if m.next < m.k {
            self.dropped += 1;
        }
        m.done = true;
        self.bytes -= m.data.len();
        let (data, units) = (
            std::mem::take(&mut m.data),
            std::mem::take(&mut m.units.many),
        );
        self.recycle(data, units);
    }
    fn retire_before(&mut self, end: usize) {
        for i in 0..end {
            self.finish(i);
        }
        self.settle();
    }
    /// Restore the invariants on `base` and `fresh`.
    fn settle(&mut self) {
        while self.kept.front().is_some_and(|m| m.done) {
            self.kept.pop_front();
            self.base = self.base.wrapping_add(1);
            self.fresh = self.fresh.saturating_sub(1);
        }
        while self
            .kept
            .get(self.fresh)
            .is_some_and(|m| m.done || m.next as usize == m.units.len())
        {
            self.fresh += 1;
        }
    }
    /// Give up on messages that are too old to send or to repair.
    pub fn expire(&mut self, now: Instant) {
        // Lifetimes are equal within a channel, so the oldest expire first.
        while let Some(m) = self.kept.front()
            && if self.fresh > 0 {
                m.expires <= now
            } else {
                m.stale <= now
            }
        {
            self.finish(0);
            self.settle();
        }
        // Unsent messages can be stale while one before them is under repair.
        while let Some(m) = self.kept.get(self.fresh)
            && m.stale <= now
        {
            self.finish(self.fresh);
            self.settle();
        }
    }

    /// Skip messages that would arrive too late to be useful, as long as a newer
    /// one is waiting. Sending them would only make the newer one late as well.
    fn skip_hopeless(&mut self, now: Instant, capacity: &Capacity) {
        while self.fresh + 1 < self.kept.len() {
            let m = &self.kept[self.fresh];
            let (Some(age), stale) = (self.max_age, m.stale) else {
                return;
            };
            // With some margin: finishing just too late is the worst outcome.
            let needed =
                capacity.time_for(m.data.len()) * 3 / 2 + self.path.one_way().min(age / 2) + MARGIN;
            if m.next > 0 || now + needed <= stale {
                return;
            }
            self.finish(self.fresh);
            self.settle();
        }
    }

    /// Whether the next message never sent is a small one.
    pub fn small_next(&self) -> bool {
        self.kept
            .get(self.fresh)
            .is_some_and(|m| m.data.len() <= MAX_SMALL)
    }

    /// Offer the next frame to `write`, which returns false if it does not fit.
    /// `None` means there is nothing to send.
    pub fn next_frame(
        &mut self,
        now: Instant,
        capacity: &Capacity,
        allow_parity: bool,
        write: impl FnOnce(&Data<'_>) -> bool,
    ) -> Option<Option<Written>> {
        self.expire(now);
        self.skip_hopeless(now, capacity);
        if self.lossy {
            let arrival = now + self.path.one_way();
            if let Some(i) = (0..self.kept.len()).find(|&i| self.kept[i].wants_repair(arrival)) {
                let m = &self.kept[i];
                let unit = m.units.first_lost()?;
                return Some(self.write_unit(i, unit, write).then(|| Written {
                    number: self.base.wrapping_add(i as u32),
                    unit: unit as u16,
                    redundant: false,
                }));
            }
            self.lossy = false;
        }
        let i = self.fresh;
        let m = self.kept.get(i)?;
        let unit = m.next as usize;
        if unit >= m.k as usize && !allow_parity {
            // Over budget: this message goes without the rest of its parity.
            let m = &mut self.kept[i];
            m.units.many.truncate(unit);
            // It may have been about to replace something lost.
            self.lossy |= self.repair && m.lost > 0;
            self.settle();
            return self.next_frame(now, capacity, allow_parity, write);
        }
        let redundant = unit >= m.k as usize;
        let number = self.base.wrapping_add(i as u32);
        let wrote = self.write_unit(i, unit, write);
        if wrote {
            self.kept[i].next += 1;
            if !self.repair && self.kept[i].next as usize == self.kept[i].units.len() {
                self.finish(i);
            }
            self.settle();
        }
        Some(wrote.then_some(Written {
            number,
            unit: unit as u16,
            redundant,
        }))
    }

    fn write_unit(&mut self, i: usize, unit: usize, write: impl FnOnce(&Data<'_>) -> bool) -> bool {
        let m = &mut self.kept[i];
        let k = m.k as usize;
        let last_len = m.data.len() - (k - 1) * MAX_FRAGMENT;
        let (shard, payload) = if k == 1 {
            (None, &m.data[..])
        } else if unit < k {
            let start = unit * MAX_FRAGMENT;
            let end = m.data.len().min(start + MAX_FRAGMENT);
            let shard = Shard::Data {
                index: unit as u16,
                count: m.k,
            };
            (Some(shard), &m.data[start..end])
        } else {
            self.parity.resize(MAX_FRAGMENT, 0);
            fec::encode(&m.data, unit - k, &mut self.parity[..]);
            let shard = Shard::Parity {
                row: (unit - k) as u8,
                count: m.k,
                last_len: last_len as u16,
            };
            (Some(shard), &self.parity[..])
        };
        let seq = self.base.wrapping_add(i as u32);
        let wrote = write(&Data {
            mode: self.mode as u8,
            channel: self.id,
            seq,
            short: short_enough(seq, self.heard),
            shard,
            more: false,
            payload,
        });
        if wrote {
            if m.units.get(unit) == Some(Unit::Lost) {
                m.lost -= 1;
            }
            m.units.set(unit, Unit::Flying);
            m.flying += 1;
        }
        wrote
    }

    fn index(&self, number: u32) -> Option<usize> {
        let i = number.wrapping_sub(self.base) as usize;
        (i < self.kept.len() && !self.kept[i].done).then_some(i)
    }
    #[inline(always)]
    pub fn acked(&mut self, number: u32, unit: u16) {
        if number.wrapping_sub(self.heard) < 1 << 31 {
            self.heard = number;
        }
        let Some(i) = self.index(number) else { return };
        let m = &mut self.kept[i];
        let Some(u) = m.units.get(unit as usize) else {
            return;
        };
        match u {
            Unit::Acked => return,
            Unit::Lost => m.lost -= 1,
            Unit::Flying => m.flying -= 1,
            Unit::Unsent => return,
        }
        m.units.set(unit as usize, Unit::Acked);
        m.acked += 1;
        if m.acked >= m.k {
            let last = i + 1 == self.kept.len();
            if last && (i == 0 || self.mode == Mode::Latest) {
                return self.clear();
            }
            if self.mode == Mode::Latest {
                self.retire_before(i);
                // `retire_before` may have shifted the deque.
                if let Some(i) = self.index(number) {
                    self.finish(i);
                }
            } else {
                self.finish(i);
            }
            self.settle();
        }
    }
    /// A packet carrying this unit is gone. Returns true if that needs repair.
    pub fn lost(&mut self, number: u32, unit: u16) -> bool {
        let Some(i) = self.index(number) else {
            return false;
        };
        let m = &mut self.kept[i];
        let Some(u) = m.units.get(unit as usize) else {
            return false;
        };
        if u != Unit::Flying {
            return false;
        }
        m.flying -= 1;
        if m.k == 1 && m.flying > 0 {
            return false; // Another copy is still on its way.
        }
        m.units.set(unit as usize, Unit::Lost);
        m.lost += 1;
        self.lossy |= self.repair;
        self.repair
    }
}

/// Room for reassembly costs time to clear. Each byte that arrives pays for this many.
/// Messages of which a quarter arrives pay for themselves. Lone fragments do not.
const PAYS: usize = 4;

/// A message in reassembly.
struct Partial {
    seq: u64,
    k: u16,
    /// Data shards present.
    have: u16,
    present: Vec<u64>,
    len: usize,
    /// At most `k` shards in total, because `k` of them complete the message.
    data: Vec<u8>,
    parity: Vec<(usize, Vec<u8>)>,
}
impl Partial {
    fn bytes(&self) -> usize {
        self.data.len() + self.parity.len() * MAX_FRAGMENT
    }
}

/// Receiving side of an unreliable channel.
pub(crate) struct Inbox {
    mode: Mode,
    max_message: usize,
    budget: usize,
    partials: Vec<Partial>,
    bytes: usize,
    /// Sequence numbers already delivered, or too old to tell. 2 kB that a channel which
    /// has received nothing does without, as a reliable one always does.
    seen: Option<Box<Window<256>>>,
    /// Bytes of room that no arrived ones have paid for, see `PAYS`.
    unpaid: usize,
    newest: u64,
    /// Messages completed with the help of parity.
    pub rebuilt: u64,
}
impl Inbox {
    /// Reassembly memory a peer can make a channel hold.
    pub fn budget(cfg: &ChannelConfig) -> usize {
        // Room for one message with all its parity, or several smaller ones.
        let whole = cfg.max_message.div_ceil(MAX_FRAGMENT) * MAX_FRAGMENT;
        4 * whole
    }
    pub fn new(cfg: &ChannelConfig) -> Self {
        Self {
            mode: cfg.mode,
            max_message: cfg.max_message,
            budget: Self::budget(cfg),
            partials: Vec::new(),
            bytes: 0,
            seen: None,
            unpaid: 0,
            newest: 0,
            rebuilt: 0,
        }
    }
    fn fresh(&self, seq: u64) -> bool {
        match self.mode {
            // Only something newer than the last delivery counts.
            Mode::Latest => seq >= self.seen.as_ref().map_or(0, |s| s.next()),
            _ => self.seen.as_ref().is_none_or(|s| s.fresh(seq)),
        }
    }
    fn remove(&mut self, i: usize) -> Partial {
        let p = self.partials.swap_remove(i);
        self.bytes -= p.bytes();
        p
    }
    fn oldest_other(&self, seq: u64) -> Option<usize> {
        (0..self.partials.len())
            .filter(|&i| self.partials[i].seq != seq)
            .min_by_key(|&i| self.partials[i].seq)
    }

    pub fn receive(
        &mut self,
        d: &Data<'_>,
        mut deliver: impl FnMut(&[u8]),
    ) -> Result<(), Violation> {
        let Some(seq) = d.number(self.newest) else {
            return Ok(());
        };
        let Some(shard) = d.shard else {
            if d.payload.len() > self.max_message {
                return Err(Violation);
            }
            if self.fresh(seq) {
                self.newest = self.newest.max(seq);
                self.seen.get_or_insert_default().commit(seq);
                deliver(d.payload);
            }
            return Ok(());
        };
        let count = shard.count();
        if count < 2 || count as usize > self.max_message.div_ceil(MAX_FRAGMENT) {
            return Err(Violation);
        }
        let len_ok = match shard {
            Shard::Data { index, .. } if index + 1 == count => !d.payload.is_empty(),
            Shard::Data { index, .. } => index < count && d.payload.len() == MAX_FRAGMENT,
            Shard::Parity { row, last_len, .. } => {
                (row as usize) < fec::MAX_PARITY
                    && count as usize <= fec::MAX_DATA
                    && (1..=MAX_FRAGMENT).contains(&(last_len as usize))
                    && d.payload.len() == MAX_FRAGMENT
            }
            Shard::Half { .. } => false,
        };
        if !len_ok {
            return Err(Violation);
        }
        self.unpaid = self.unpaid.saturating_sub(PAYS * d.payload.len());
        if !self.fresh(seq) {
            return Ok(());
        }
        let size = count as usize * MAX_FRAGMENT;
        let i = match self.partials.iter().position(|p| p.seq == seq) {
            Some(i) => i,
            None => {
                // Twice of what may be held at once is free. Beyond that the message is
                // lost, or tiny fragments of ever new ones would keep us busy.
                if self.unpaid + size > 2 * self.budget {
                    self.newest = self.newest.max(seq);
                    return Ok(());
                }
                // Room of a message that gives way. Clearing it would cost more than all else
                // here, and nothing is read before a fragment or a repair has written it.
                let mut data = Vec::new();
                while self.partials.len() >= MAX_PARTIALS || self.bytes + size > self.budget {
                    let Some(old) = self.oldest_other(seq) else {
                        return Err(Violation);
                    };
                    if self.partials[old].seq > seq {
                        return Ok(()); // Everything held is newer than this.
                    }
                    data = self.remove(old).data;
                }
                if data.capacity() > 2 * size {
                    data = Vec::new(); // The budget would not count the rest.
                }
                self.unpaid += size;
                data.resize(size, 0);
                self.newest = self.newest.max(seq);
                self.bytes += size;
                self.partials.push(Partial {
                    seq,
                    k: count,
                    have: 0,
                    present: vec![0; (count as usize).div_ceil(64)],
                    len: 0,
                    data,
                    parity: Vec::new(),
                });
                self.partials.len() - 1
            }
        };
        let p = &mut self.partials[i];
        if p.k != count {
            return Err(Violation);
        }
        match shard {
            Shard::Data { index, .. } => {
                let (word, bit) = (index as usize / 64, 1u64 << (index % 64));
                if p.present[word] & bit != 0 {
                    return Ok(());
                }
                p.present[word] |= bit;
                p.have += 1;
                let start = index as usize * MAX_FRAGMENT;
                p.data[start..][..d.payload.len()].copy_from_slice(d.payload);
                if index + 1 == count {
                    p.data[start + d.payload.len()..].fill(0);
                    p.len = start + d.payload.len();
                }
            }
            Shard::Half { .. } => return Err(Violation),
            Shard::Parity { row, last_len, .. } => {
                if p.parity.iter().any(|(r, _)| *r == row as usize) {
                    return Ok(());
                }
                p.parity.push((row as usize, d.payload.to_vec()));
                self.bytes += MAX_FRAGMENT;
                if p.len == 0 {
                    p.len = (count as usize - 1) * MAX_FRAGMENT + last_len as usize;
                }
            }
        }
        if p.have as usize + p.parity.len() < count as usize {
            // Parity may have pushed the total over the budget.
            while self.bytes > self.budget {
                let Some(old) = self.oldest_other(seq) else {
                    break;
                };
                self.remove(old);
            }
            return Ok(());
        }
        let mut p = self.remove(i);
        if p.have < count {
            let missing: Vec<usize> = (0..count as usize)
                .filter(|i| p.present[i / 64] >> (i % 64) & 1 == 0)
                .collect();
            if !fec::decode(&mut p.data, MAX_FRAGMENT, &missing, &p.parity) {
                return Err(Violation);
            }
            self.rebuilt += 1;
        }
        if p.len > self.max_message {
            return Err(Violation);
        }
        self.seen.get_or_insert_default().commit(seq);
        deliver(&p.data[..p.len]);
        if self.mode == Mode::Latest {
            // Nothing older can be delivered any more.
            while let Some(old) = (0..self.partials.len()).find(|&i| self.partials[i].seq < seq) {
                self.remove(old);
            }
        }
        Ok(())
    }
}

#[cfg(test)]
impl Outbox {
    pub fn check(&self, cfg: &ChannelConfig) {
        let live = self.kept.iter().filter(|m| !m.done);
        assert_eq!(
            self.bytes,
            live.clone().map(|m| m.data.len()).sum(),
            "outbox bytes"
        );
        assert!(self.bytes <= cfg.queue_bytes, "outbox limit");
        assert!(self.kept.len() <= MAX_KEPT && self.fresh <= self.kept.len());
        for m in self.kept.iter().take(self.fresh) {
            assert!(
                m.done || m.next as usize == m.units.len(),
                "unsent before fresh"
            );
        }
        for m in live {
            let count = |u| {
                (0..m.units.len())
                    .filter(|&i| m.units.get(i) == Some(u))
                    .count()
            };
            assert_eq!(m.acked as usize, count(Unit::Acked), "acked units");
            assert_eq!(m.flying as usize, count(Unit::Flying), "flying units");
            assert_eq!(m.lost as usize, count(Unit::Lost), "lost units");
        }
    }
}
#[cfg(test)]
impl Inbox {
    pub fn newest(&self) -> u64 {
        self.newest
    }
    pub fn check(&self, cfg: &ChannelConfig) {
        let held: usize = self.partials.iter().map(Partial::bytes).sum();
        assert_eq!(self.bytes, held, "inbox bytes");
        assert!(self.bytes <= Self::budget(cfg), "reassembly budget");
        assert!(self.partials.len() <= MAX_PARTIALS);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MS: Duration = Duration::from_millis(1);

    fn capacity() -> Capacity {
        Capacity {
            now: 1 << 20,
            per_second: 1e9,
        }
    }
    fn lossy_path() -> Path {
        Path {
            rtt: 100 * MS,
            loss: 0.1,
            again: 0.1,
            ..Path::default()
        }
    }
    /// Take every frame that is ready, as owned parts.
    type Frame = (u32, Option<Shard>, Vec<u8>, Written);
    fn drain(o: &mut Outbox, now: Instant, parity: bool) -> Vec<Frame> {
        let mut frames = vec![];
        loop {
            let mut frame = None;
            let sent = o.next_frame(now, &capacity(), parity, |d| {
                frame = Some((d.seq, d.shard, d.payload.to_vec()));
                true
            });
            match (sent, frame) {
                (Some(Some(w)), Some((seq, shard, data))) => frames.push((seq, shard, data, w)),
                _ => return frames,
            }
        }
    }
    fn deliver(i: &mut Inbox, mode: Mode, f: &Frame) -> Result<Vec<Vec<u8>>, Violation> {
        let mut got = vec![];
        let d = Data {
            mode: mode as u8,
            channel: 1,
            seq: f.0,
            short: false,
            shard: f.1,
            more: false,
            payload: &f.2,
        };
        i.receive(&d, |m| got.push(m.to_vec())).map(|()| got)
    }

    #[test]
    fn parity_that_is_given_up_does_not_take_a_repair_with_it() {
        let now = Instant::now();
        let mut o = Outbox::new(&ChannelConfig::unordered(1));
        o.adapt(&lossy_path());
        o.enqueue(now, &[7; 4 * MAX_FRAGMENT]);
        let sent = drain(&mut o, now, false);
        assert_eq!(sent.len(), 4);

        o.enqueue(now, &[7; 4 * MAX_FRAGMENT]);
        for _ in 0..4 {
            o.next_frame(now, &capacity(), true, |_| true);
        }
        // Parity could replace this one, but then there is no allowance for it.
        o.lost(1, 2);
        assert!(matches!(
            o.next_frame(now, &capacity(), true, |_| false),
            Some(None)
        ));
        let units: Vec<_> = drain(&mut o, now, false).iter().map(|f| f.3.unit).collect();
        assert_eq!(units, [2]);
    }

    #[test]
    fn parity_replaces_any_lost_fragments_and_duplicates_are_ignored() {
        let cfg = ChannelConfig::unordered(1).max_age((150 * MS).into());
        let now = Instant::now();
        let mut o = Outbox::new(&cfg);
        o.adapt(&lossy_path());
        let message: Vec<u8> = (0..10_500).map(|i| i as u8).collect();
        for skip in 0..4 {
            let mut i = Inbox::new(&cfg);
            o.enqueue(now, &message);
            let frames = drain(&mut o, now, true);
            assert!(frames.len() > 13, "{}", frames.len());
            assert_eq!(
                frames.iter().filter(|f| f.3.redundant).count(),
                frames.len() - 10
            );
            let mut got = vec![];
            for f in frames.iter().skip(skip) {
                got.extend(deliver(&mut i, Mode::Unordered, f).unwrap());
                got.extend(deliver(&mut i, Mode::Unordered, f).unwrap());
            }
            assert_eq!(got, std::slice::from_ref(&message), "skipping {skip}");
            assert_eq!(i.rebuilt, u64::from(skip > 0));
            assert!(i.partials.is_empty() && i.bytes == 0);
        }
    }

    #[test]
    fn lost_fragments_are_repaired_only_while_useful_and_needed() {
        let cfg = ChannelConfig::unordered(1).max_age((150 * MS).into());
        let t = Instant::now();
        let mut o = Outbox::new(&cfg);
        o.adapt(&Path {
            loss: 0.0,
            ..lossy_path()
        });
        o.enqueue(t, &[1; 3000]);
        let frames = drain(&mut o, t, true);
        assert_eq!(frames.len(), 3);
        assert!(o.lost(0, 1) && !o.lost(0, 1));
        let again = drain(&mut o, t + 80 * MS, true);
        assert_eq!(again.len(), 1);
        assert_eq!(again[0].1, Some(Shard::Data { index: 1, count: 3 }));
        // The next repair could not arrive in time.
        assert!(o.lost(0, 1));
        assert!(drain(&mut o, t + 110 * MS, true).is_empty() && !o.waiting());
        // Afterwards nothing is kept.
        drain(&mut o, t + 150 * MS, true);
        assert_eq!((o.kept.len(), o.bytes, o.base), (0, 0, 1));
    }

    fn started_latest(repair: bool) -> (Outbox, Instant) {
        let now = Instant::now();
        let mut o = Outbox::new(&ChannelConfig::latest(1).repair(repair));
        o.enqueue(now, &[7; MAX_FRAGMENT + 1]);
        let sent = o.next_frame(now, &capacity(), false, |_| true);
        assert!(matches!(
            sent,
            Some(Some(Written {
                number: 0,
                unit: 0,
                ..
            }))
        ));
        (o, now)
    }

    #[test]
    fn latest_finishes_a_started_message_and_only_the_newest_replacement() {
        for repair in [false, true] {
            let (mut o, now) = started_latest(repair);
            for n in 1..MAX_KEPT as u32 {
                o.enqueue(now, &n.to_be_bytes());
            }
            assert_eq!(o.kept.len(), MAX_KEPT);
            assert_eq!(o.bytes, MAX_FRAGMENT + 1 + 4);
            assert_eq!(o.dropped, MAX_KEPT as u64 - 2);
            let sent = drain(&mut o, now, false);
            let newest = MAX_KEPT as u32 - 1;
            assert_eq!(sent.len(), 2);
            assert_eq!(
                (sent[0].0, sent[0].3.unit, &sent[0].2[..]),
                (0, 1, &[7][..])
            );
            assert_eq!(
                (sent[1].0, &sent[1].2[..]),
                (newest, &newest.to_be_bytes()[..])
            );
            o.acked(newest, 0);
            assert!(o.kept.is_empty());
            assert_eq!(o.next_number(), MAX_KEPT as u32);
        }
    }

    /// Enqueue updates while an earlier message is between fragments.
    #[test]
    #[ignore = "benchmark"]
    fn latest_replacement_cost() {
        use std::hint::black_box;
        for burst in [8, 64, 256, 1024, MAX_KEPT - 1] {
            let rounds = 100_000 / burst;
            let mut elapsed = std::time::Duration::ZERO;
            for _ in 0..rounds {
                let (mut o, now) = started_latest(true);
                let start = std::time::Instant::now();
                for _ in 0..burst {
                    o.enqueue(now, black_box(&[1; 64]));
                }
                elapsed += start.elapsed();
                black_box(o);
            }
            let ns = elapsed.as_nanos() as f64 / (rounds * burst) as f64;
            println!("{burst} updates: {ns:.1} ns/update");
        }
    }

    #[test]
    fn a_silent_peer_cannot_make_the_sender_hoard() {
        for cfg in [ChannelConfig::unordered(1), ChannelConfig::latest(1)] {
            let cfg = cfg.queue_bytes(100_000).max_message(50_000);
            let now = Instant::now();
            let mut o = Outbox::new(&cfg);
            o.adapt(&lossy_path());
            for i in 0..20_000u32 {
                if i % 7 == 0 {
                    o.enqueue(now, &vec![0; (i as usize * 31) % 50_000]);
                    drain(&mut o, now, i % 2 == 0);
                } else if o.idle() {
                    o.direct(now, b"small");
                }
                assert!(o.bytes <= 100_000 && o.kept.len() <= MAX_KEPT);
                assert_eq!(o.bytes, o.kept.iter().map(|m| m.data.len()).sum::<usize>());
            }
        }
    }

    /// The peer chooses what it acknowledges, so large messages can leave their buffers to
    /// small ones that then stay.
    #[test]
    fn a_small_message_does_not_keep_the_buffer_of_a_large_one() {
        let now = Instant::now();
        let mut o = Outbox::new(&ChannelConfig::unordered(1));
        for _ in 0..100 {
            o.enqueue(now, &[1; 32 * 1024]);
            for (.., sent) in drain(&mut o, now, false) {
                o.acked(sent.number, sent.unit);
            }
            o.enqueue(now, b"x");
            drain(&mut o, now, false);
        }
        assert_eq!(o.bytes, 100);
        let held: usize = o.kept.iter().map(|m| m.data.capacity()).sum();
        assert!(held <= 100 * 64, "{held} bytes held for {}", o.bytes);
    }

    #[test]
    fn overdue_messages_make_way_for_newer_ones() {
        let cfg = ChannelConfig::unordered(1).max_age((100 * MS).into());
        let t = Instant::now();
        let mut o = Outbox::new(&cfg);
        o.enqueue(t, &[1; 20_000]);
        o.enqueue(t + 60 * MS, &[2; 20_000]);
        // 20 kB take 80 ms here, so only the second can still make it.
        let slow = Capacity {
            now: 0,
            per_second: 500_000.0,
        };
        let sent = o.next_frame(t + 61 * MS, &slow, true, |d| d.seq == 1);
        assert!(matches!(sent, Some(Some(Written { number: 1, .. }))));
        assert_eq!(o.dropped, 1);
    }

    #[test]
    fn reassembly_stays_within_its_budget() {
        let cfg = ChannelConfig::unordered(1).max_message(20_000);
        let budget = Inbox::budget(&cfg);
        let mut i = Inbox::new(&cfg);
        let mut x = 1u64;
        for n in 0..200_000u32 {
            x = x.wrapping_mul(0x5851_f42d_4c95_7f2d).wrapping_add(11);
            let r = (x >> 33) as u32;
            let count = 2 + (r % 17) as u16;
            let shard = if r & 1 << 20 == 0 {
                Shard::Data { index: 0, count }
            } else {
                Shard::Parity {
                    row: (r >> 8) as u8 % 64,
                    count,
                    last_len: 1,
                }
            };
            // Counts differ for one sequence number, which is an offence.
            let frame = (
                n / 40 + r % 90,
                Some(shard),
                vec![1; MAX_FRAGMENT],
                Written {
                    number: 0,
                    unit: 0,
                    redundant: false,
                },
            );
            let _ = deliver(&mut i, Mode::Unordered, &frame);
            assert!(i.bytes <= budget && i.partials.len() <= MAX_PARTIALS);
            let held: usize = i.partials.iter().map(|p| p.data.capacity()).sum();
            assert!(held <= 2 * budget);
            assert_eq!(
                i.bytes,
                i.partials.iter().map(Partial::bytes).sum::<usize>()
            );
        }
    }

    #[test]
    fn without_repair_a_lost_fragment_stays_lost() {
        let now = Instant::now();
        let plenty = Capacity {
            now: 1 << 20,
            per_second: 1e9,
        };
        let mut o = Outbox::new(&ChannelConfig::unordered(1).repair(false));
        o.enqueue(now, &[7; 5 * MAX_FRAGMENT]);
        let next = |o: &mut Outbox| {
            let sent = o.next_frame(now, &plenty, true, |_| true);
            sent.flatten().map(|w| w.unit)
        };
        assert_eq!((next(&mut o), next(&mut o)), (Some(0), Some(1)));
        o.lost(0, 0);
        assert_eq!(next(&mut o), Some(2));
    }

    /// Hand over one fragment and return the room that it took for a new message.
    fn offer(i: &mut Inbox, seq: u32, index: u16, count: u16, payload: &[u8]) -> usize {
        let d = Data {
            mode: Mode::Unordered as u8,
            channel: 1,
            seq,
            short: false,
            shard: Some(Shard::Data { index, count }),
            more: false,
            payload,
        };
        let held = |i: &Inbox| i.partials.iter().any(|p| p.seq == u64::from(seq));
        let before = held(i);
        i.receive(&d, |_| {}).unwrap();
        usize::from(!before && held(i)) * usize::from(count) * MAX_FRAGMENT
    }

    #[test]
    fn tiny_fragments_of_many_messages_make_little_work() {
        let cfg = ChannelConfig::unordered(1).max_message(256 * 1024);
        let most = cfg.max_message.div_ceil(MAX_FRAGMENT) as u16;
        let mut i = Inbox::new(&cfg);
        let mut room = 0;
        for n in 0..1000 {
            let count = [most, most / 2 - 1][n as usize % 2];
            room += offer(&mut i, n, count - 1, count, &[1]);
        }
        assert!(room <= 2 * Inbox::budget(&cfg) + 1000 * PAYS, "{room}");
        // An honest sender is heard again soon.
        let whole = |i: &mut Inbox, n| {
            (0..most - 1).for_each(|index| _ = offer(i, n, index, most, &[2; MAX_FRAGMENT]));
            offer(i, n, most - 1, most, &[2]);
            !i.fresh(n.into())
        };
        whole(&mut i, 1000);
        assert!(whole(&mut i, 1001));
    }

    #[test]
    fn messages_that_lose_most_of_their_fragments_are_all_taken_up() {
        let cfg = ChannelConfig::unordered(1).max_message(64 * 1024);
        let most = cfg.max_message.div_ceil(MAX_FRAGMENT) as u16;
        let mut i = Inbox::new(&cfg);
        for n in 0..500 {
            // Three of ten arrive, the last one first.
            let mut taken = offer(&mut i, n, most - 1, most, &[1]);
            for index in (0..most - 1).filter(|index| index % 10 < 3) {
                taken += offer(&mut i, n, index, most, &[1; MAX_FRAGMENT]);
            }
            assert_eq!(taken, usize::from(most) * MAX_FRAGMENT, "message {n}");
        }
    }
}
