//! Per-channel settings, reliable ordering, and dispatch by delivery mode.
use crate::{
    repair::{Capacity, Path},
    shield::Cover,
    time::{Duration, Instant},
    unreliable::{Inbox, Outbox},
    wire::{BASE_DATAGRAM, Data, HEADER, MAX_FRAGMENT, MAX_SEGMENT, MIN_ACK, Shard, TAG},
};
use std::collections::VecDeque;

/// Largest accepted `max_message`.
pub(crate) const MAX_MESSAGE: usize = 1024 * MAX_FRAGMENT;
pub(crate) const MAX_RELIABLE_WINDOW: usize = 512;
const SPARE_BUFFERS: usize = 32;
/// Time to notice a loss and send again, beyond the round trip.
const RETRY: Duration = Duration::from_millis(20);

/// How a channel delivers messages.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum Mode {
    /// Each message arrives at most once, in any order.
    Unordered = 1,
    /// Older messages are discarded, both while queued and on arrival.
    Latest = 2,
    /// Every message arrives once and in order, or the connection fails.
    Reliable = 3,
}

/// Both peers must configure the same channels. Undeclared channels are refused.
#[derive(Clone, Debug)]
pub struct ChannelConfig {
    pub id: u8,
    pub mode: Mode,
    /// Lower values leave first when several channels are waiting.
    pub priority: u8,
    /// Largest message in bytes, at most 1024 fragments.
    pub max_message: usize,
    /// Bytes that may wait locally. An unordered channel drops its oldest
    /// message to stay within this. A reliable channel reports [`crate::SendError::Full`].
    pub queue_bytes: usize,
    /// Useful lifetime of an unreliable message. It is dropped after waiting this
    /// long locally, and not repaired if the repair would arrive later than this.
    pub max_age: Option<std::time::Duration>,
    /// Reliable segments that may be unacknowledged, at most 512.
    pub window: usize,
    /// Take a message that arrives with the handshake, and send one that way. See
    /// [`crate::Endpoint::connect_early`]. Off by default.
    pub early: bool,
    /// Protect messages against loss: retransmit unreliable ones while they are
    /// useful and add parity or sums when the path needs it.
    pub repair: bool,
}
impl ChannelConfig {
    fn new(id: u8, mode: Mode) -> Self {
        Self {
            id,
            mode,
            priority: 128,
            max_message: 64 * 1024,
            queue_bytes: 256 * 1024,
            max_age: None,
            window: 128,
            early: false,
            repair: true,
        }
    }
    pub fn unordered(id: u8) -> Self {
        Self::new(id, Mode::Unordered)
    }
    pub fn latest(id: u8) -> Self {
        Self::new(id, Mode::Latest)
    }
    pub fn reliable(id: u8) -> Self {
        Self::new(id, Mode::Reliable)
    }
    pub fn priority(mut self, priority: u8) -> Self {
        self.priority = priority;
        self
    }
    pub fn max_message(mut self, bytes: usize) -> Self {
        self.max_message = bytes;
        self
    }
    pub fn queue_bytes(mut self, bytes: usize) -> Self {
        self.queue_bytes = bytes;
        self
    }
    pub fn max_age(mut self, age: std::time::Duration) -> Self {
        self.max_age = Some(age);
        self
    }
    pub fn window(mut self, segments: usize) -> Self {
        self.window = segments;
        self
    }

    /// Turn protection against loss off or on. It is on by default.
    pub fn repair(mut self, on: bool) -> Self {
        self.repair = on;
        self
    }

    /// Allow messages that travel with the handshake. They are not forward secret.
    pub fn early(mut self, on: bool) -> Self {
        self.early = on;
        self
    }

    pub(crate) fn valid(&self) -> bool {
        (1..=MAX_MESSAGE).contains(&self.max_message)
            && self.queue_bytes >= self.max_message
            && (self.mode != Mode::Reliable || (1..=MAX_RELIABLE_WINDOW).contains(&self.window))
    }
    /// Upper bound on payload bytes a peer can make this channel hold.
    pub(crate) fn receive_memory(&self) -> usize {
        let whole = self.max_message.div_ceil(MAX_FRAGMENT) * MAX_FRAGMENT;
        match self.mode {
            Mode::Unordered | Mode::Latest => Inbox::budget(self),
            Mode::Reliable => self.window * MAX_SEGMENT + whole,
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum State {
    Unsent,
    Sent,
    Lost,
    Acked,
}
struct Outgoing {
    state: State,
    more: bool,
    /// For a segment that is too long for the path: the first half was just written,
    /// and which halves have arrived, one bit each.
    begun: bool,
    arrived: u8,
    data: Vec<u8>,
}
impl Outgoing {
    fn new(state: State, data: Vec<u8>, more: bool) -> Self {
        Self {
            state,
            more,
            begun: false,
            arrived: 0,
            data,
        }
    }
}

#[derive(Default)]
struct Incoming {
    present: bool,
    more: bool,
    /// Halves received while the segment is not complete, one bit each.
    halves: u8,
    data: Vec<u8>,
}
impl Incoming {
    /// Take a whole segment or one half. Returns whether the segment is complete.
    fn add(&mut self, d: &Data<'_>) -> Result<bool, Violation> {
        let Some(shard) = d.shard else {
            self.halves = 0;
            self.more = d.more;
            self.data.clear();
            self.data.extend_from_slice(d.payload);
            return Ok(true);
        };
        let Shard::Half { second, total } = shard else {
            return Err(Violation);
        };
        let total = total as usize;
        if !(MAX_FRAGMENT + 1..=MAX_SEGMENT).contains(&total) {
            return Err(Violation);
        }
        if self.halves == 0 {
            self.more = d.more;
            self.data.clear();
            self.data.resize(total, 0);
        }
        let middle = total.div_ceil(2);
        let place = match second {
            false => 0..middle,
            true => middle..total,
        };
        if self.data.len() != total || self.more != d.more || place.len() != d.payload.len() {
            return Err(Violation);
        }
        self.data[place].copy_from_slice(d.payload);
        self.halves |= 1 << u8::from(second);
        let complete = self.halves == 3;
        if complete {
            self.halves = 0;
        }
        Ok(complete)
    }
}

/// Whether a small message lost now may be noticed by a late acknowledgement.
fn patient(cfg: &ChannelConfig, path: &Path) -> bool {
    let lifetime = Path::lifetime(cfg.max_age.map(Into::into));
    cfg.mode != Mode::Reliable && (!cfg.repair || !path.hurries(lifetime))
}

/// The peer broke a rule that a correct implementation cannot break.
#[derive(Debug)]
pub(crate) struct Violation;

/// A frame that was written and must be tracked until its packet is settled.
#[derive(Clone, Copy)]
pub(crate) struct Written {
    pub number: u32,
    pub unit: u16,
    /// Parity, which the redundancy budget pays for.
    pub redundant: bool,
}

pub(crate) struct Channel {
    pub cfg: ChannelConfig,
    pub outbox: Outbox,
    pub inbox: Inbox,

    // Reliable, sending. `out[0]` is segment `base`.
    spare: Vec<Vec<u8>>,
    queued: usize,
    base: u64,
    out: VecDeque<Outgoing>,
    /// Index into `out` of the first segment never sent.
    fresh: usize,
    lost: usize,
    /// What small messages want from sums over several packets.
    pub cover: Cover,
    /// Losing a small message is no hurry: a later repair is still in time.
    pub patient: bool,
    /// Most bytes to put into a segment.
    segment: usize,

    // Reliable, receiving.
    expected: u64,
    held: Vec<Incoming>,
    waiting: usize,
    whole: Vec<u8>,
}

impl Channel {
    pub fn new(cfg: ChannelConfig) -> Self {
        Self {
            outbox: Outbox::new(&cfg),
            inbox: Inbox::new(&cfg),
            spare: Vec::new(),
            queued: 0,
            base: 0,
            out: VecDeque::new(),
            fresh: 0,
            lost: 0,
            cover: Cover::default(),
            patient: patient(&cfg, &Path::default()),
            segment: MAX_FRAGMENT,
            expected: 0,
            held: Vec::new(),
            waiting: 0,
            whole: Vec::new(),
            cfg,
        }
    }
    fn reliable(&self) -> bool {
        self.cfg.mode == Mode::Reliable
    }

    fn store(&mut self, bytes: &[u8]) -> Vec<u8> {
        let mut v = self.spare.pop().unwrap_or_default();
        v.clear();
        v.extend_from_slice(bytes);
        v
    }
    fn recycle(&mut self, v: Vec<u8>) {
        if self.spare.len() < SPARE_BUFFERS {
            self.spare.push(v);
        }
    }

    // ---- sending ----

    /// Plan repairs for changed path conditions. A packet with small messages leaves about
    /// every `interval`, and those alone would see the path as `thinned`. If they are `few`
    /// among larger ones, sums cost next to nothing.
    pub fn adapt(&mut self, path: &Path, thinned: &Path, interval: Duration, few: bool) {
        self.patient = patient(&self.cfg, path);
        if !self.cfg.repair {
            return;
        }
        if self.reliable() {
            // Retransmission always succeeds in the end. Sums only save time.
            self.cover = Cover {
                prompts: path.prompts(),
                useful: path.rtt * 3 / 2 + path.reorder + RETRY,
                ..Cover::default()
            };
            return;
        }
        self.outbox.adapt(path);
        let lifetime = Path::lifetime(self.cfg.max_age.map(Into::into));
        let (useful, mut rate) = (path.horizon(lifetime), thinned.rate(lifetime, interval));
        let latest = (self.cfg.mode == Mode::Latest).then_some(self.cfg.id);
        if latest.is_some() && rate > 0.0 {
            // Only the packets until the next message can help.
            rate = 1.0;
        }
        if few && rate > 0.0 {
            rate = rate.max(1.0);
        }
        self.cover = Cover {
            // Too few packets leave in time to carry a sum.
            prompts: match rate > 0.0 && useful < interval * 2 {
                true => path.prompts(),
                false => 0,
            },
            rate,
            useful,
            latest,
        };
    }

    /// Nothing is waiting, so a new message may go straight into a packet.
    #[inline(always)]
    pub fn idle(&self) -> bool {
        if self.reliable() {
            self.lost == 0 && self.fresh == self.out.len() && self.out.len() < self.cfg.window
        } else {
            self.outbox.idle()
        }
    }
    pub fn waiting_to_send(&self) -> bool {
        if self.reliable() {
            self.lost > 0 || self.fresh < self.out.len().min(self.cfg.window)
        } else {
            self.outbox.waiting()
        }
    }

    /// Record an unfragmented message that is being sent right now and return its
    /// number. `None` means a reliable channel reached its byte limit.
    #[inline(always)]
    pub fn direct(&mut self, now: Instant, payload: &[u8]) {
        if !self.reliable() {
            return self.outbox.direct(now, payload);
        }
        let data = self.store(payload);
        self.queued += payload.len();
        self.out.push_back(Outgoing::new(State::Sent, data, false));
        self.fresh = self.out.len();
    }
    /// Whether the peer can tell that number from its low 16 bits.
    #[inline(always)]
    pub fn short(&self) -> bool {
        self.reliable() || self.outbox.short()
    }
    /// The number `direct` will give to a message, unless there is no room for it.
    #[inline(always)]
    pub fn next_number(&self, len: usize) -> Option<u32> {
        if !self.reliable() {
            return Some(self.outbox.next_number());
        }
        let fits = self.queued + len <= self.cfg.queue_bytes;
        fits.then_some((self.base + self.out.len() as u64) as u32)
    }

    /// Returns false if a reliable queue has no room.
    pub fn enqueue(&mut self, now: Instant, payload: &[u8]) -> bool {
        if !self.reliable() {
            self.outbox.enqueue(now, payload);
            return true;
        }
        let count = payload.len().div_ceil(self.segment).max(1);
        // Empty and tiny messages still cost a segment, so bound the count too.
        if self.queued + payload.len() > self.cfg.queue_bytes
            || self.out.len() + count > self.cfg.window.max(count) + MAX_RELIABLE_WINDOW * 8
        {
            return false;
        }
        self.queued += payload.len();
        for i in 0..count {
            let end = payload.len().min((i + 1) * self.segment);
            let data = self.store(&payload[i * self.segment..end]);
            let more = i + 1 < count;
            self.out.push_back(Outgoing::new(State::Unsent, data, more));
        }
        true
    }
    /// Datagrams of this size get through now.
    pub fn fit(&mut self, datagram: usize) {
        // Leaves room for a short acknowledgement next to full segments.
        let room = datagram - HEADER - TAG - MIN_ACK;
        let each = room / room.div_ceil(MAX_SEGMENT + 8) - 8;
        self.segment = match each {
            _ if datagram <= BASE_DATAGRAM => MAX_FRAGMENT,
            MAX_FRAGMENT.. => each,
            // One more than fit would leave them too short.
            _ if room >= MAX_SEGMENT + 8 => MAX_SEGMENT,
            _ => MAX_FRAGMENT,
        };
    }

    /// Offer the next frame to `write`, which returns false if it does not fit.
    /// `None` means nothing can be sent, `Some(None)` that the frame did not fit.
    pub fn next_frame(
        &mut self,
        now: Instant,
        capacity: &Capacity,
        allow_parity: bool,
        write: impl FnOnce(&Data<'_>) -> bool,
    ) -> Option<Option<Written>> {
        if !self.reliable() {
            return self.outbox.next_frame(now, capacity, allow_parity, write);
        }
        let i = if self.lost > 0 {
            self.out.iter().position(|s| s.state == State::Lost)?
        } else if self.fresh < self.out.len().min(self.cfg.window) {
            self.fresh
        } else {
            return None;
        };
        Some(self.write_segment(i, write))
    }
    fn write_segment(
        &mut self,
        i: usize,
        write: impl FnOnce(&Data<'_>) -> bool,
    ) -> Option<Written> {
        let seg = &mut self.out[i];
        let number = (self.base + i as u64) as u32;
        // It was cut for a path that carried more. Write one half per call, and stay
        // in the same state until all that is missing has been written.
        let half = (seg.data.len() > self.segment).then_some(seg.begun || seg.arrived & 1 != 0);
        let middle = seg.data.len().div_ceil(2);
        let wrote = write(&Data {
            mode: Mode::Reliable as u8,
            channel: self.cfg.id,
            seq: number,
            // The peer expects one of the segments that `window` allows.
            short: true,
            shard: half.map(|second| Shard::Half {
                second,
                total: seg.data.len() as u16,
            }),
            more: seg.more,
            payload: match half {
                None => &seg.data,
                Some(false) => &seg.data[..middle],
                Some(true) => &seg.data[middle..],
            },
        });
        if !wrote {
            return None;
        }
        seg.begun = half == Some(false) && seg.arrived & 2 == 0;
        if !seg.begun {
            match seg.state {
                State::Lost => self.lost -= 1,
                State::Unsent => self.fresh += 1,
                _ => {}
            }
            seg.state = State::Sent;
        }
        Some(Written {
            number,
            unit: half.map_or(0, |second| 1 + u16::from(second)),
            redundant: false,
        })
    }

    /// Where a segment sits in `out`, unless it was acknowledged already.
    fn position(&self, number: u32) -> Option<usize> {
        let i = number.wrapping_sub(self.base as u32) as usize;
        (i < self.out.len()).then_some(i)
    }
    /// The peer has this frame. Returns true if that made room to send more.
    #[inline(always)]
    pub fn acked(&mut self, number: u32, unit: u16) -> bool {
        if !self.reliable() {
            self.outbox.acked(number, unit);
            return false;
        }
        let Some(i) = self.position(number) else {
            return false;
        };
        let seg = &mut self.out[i];
        if unit > 0 {
            seg.arrived |= unit as u8;
            if seg.arrived != 3 {
                return false;
            }
        }
        if seg.state == State::Lost {
            self.lost -= 1;
        }
        seg.state = State::Acked;
        while self.out.front().is_some_and(|s| s.state == State::Acked) {
            if let Some(done) = self.out.pop_front() {
                self.queued -= done.data.len();
                self.recycle(done.data);
                self.base += 1;
                self.fresh -= 1;
            }
        }
        self.waiting_to_send()
    }
    /// A packet with this frame is gone, or is suspected to be. Returns true if the
    /// frame will be sent again.
    pub fn lost(&mut self, number: u32, unit: u16) -> bool {
        if !self.reliable() {
            return self.outbox.lost(number, unit);
        }
        let Some(i) = self.position(number) else {
            return false;
        };
        let seg = &mut self.out[i];
        if unit == 1 {
            // Even if the second half has yet to be written.
            seg.begun = false;
        }
        if seg.state != State::Sent {
            return false;
        }
        seg.state = State::Lost;
        self.lost += 1;
        true
    }

    // ---- receiving ----

    /// Accept an authenticated frame and hand complete messages to `deliver`.
    #[inline(always)]
    pub fn receive(&mut self, d: &Data<'_>, deliver: impl FnMut(&[u8])) -> Result<(), Violation> {
        if d.mode != self.cfg.mode as u8 {
            return Err(Violation);
        }
        if self.reliable() {
            self.receive_reliable(d, deliver)
        } else {
            self.inbox.receive(d, deliver)
        }
    }

    fn receive_reliable(
        &mut self,
        d: &Data<'_>,
        mut deliver: impl FnMut(&[u8]),
    ) -> Result<(), Violation> {
        let Some(seq) = d.number(self.expected) else {
            return Ok(());
        };
        let Some(ahead) = seq.checked_sub(self.expected) else {
            return Ok(());
        };
        let window = self.cfg.window;
        if ahead >= window as u64 {
            return Err(Violation);
        }
        let max = self.cfg.max_message;
        let at = (seq % window as u64) as usize;
        if ahead > 0 || d.shard.is_some() {
            if self.held.is_empty() {
                self.held.resize_with(window, Incoming::default);
            }
            let slot = &mut self.held[at];
            if slot.present || !slot.add(d)? {
                return Ok(());
            }
            slot.present = true;
            self.waiting += 1;
        } else {
            join(&mut self.whole, max, d.payload, d.more, &mut deliver)?;
            self.expected += 1;
            if let Some(slot) = self.held.get_mut(at) {
                slot.halves = 0;
            }
        }
        while self.waiting > 0 {
            let slot = &mut self.held[(self.expected % window as u64) as usize];
            if !slot.present {
                break;
            }
            slot.present = false;
            self.waiting -= 1;
            self.expected += 1;
            join(&mut self.whole, max, &slot.data, slot.more, &mut deliver)?;
        }
        Ok(())
    }
}

/// Append an in-order segment and deliver the message if it is complete.
fn join(
    whole: &mut Vec<u8>,
    max: usize,
    segment: &[u8],
    more: bool,
    deliver: &mut impl FnMut(&[u8]),
) -> Result<(), Violation> {
    if whole.len() + segment.len() > max || (more && segment.is_empty()) {
        return Err(Violation);
    }
    if whole.is_empty() && !more {
        deliver(segment);
        return Ok(());
    }
    whole.extend_from_slice(segment);
    if !more {
        deliver(whole);
        whole.clear();
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sim::net::Rng;

    /// Frames of a segment that was cut for a larger datagram, lost and acknowledged in
    /// every order, also while only its first half has been written.
    #[test]
    fn halves_of_long_segments_all_arrive() {
        let mut rng = Rng(11);
        let now = Instant::now();
        let capacity = crate::recovery::Recovery::new(now).capacity();
        let cfg = ChannelConfig::reliable(1).window(16);
        let (mut from, mut to) = (Channel::new(cfg.clone()), Channel::new(cfg));
        let (mut sent, mut got, mut halves) = (0, 0, 0);
        let mut flying: Vec<(u32, u16)> = vec![];
        let message = |i: usize| vec![i as u8; 900 + i * 37 % 4000];
        let mut rounds = 0;
        while got < 3000 {
            rounds += 1;
            assert!(rounds < 1_000_000, "stuck");
            if sent < 3000 && from.enqueue(now, &message(sent)) {
                sent += 1;
            }
            if rng.chance(5.0) {
                from.fit([1200, 1300, 1452][rng.next() as usize % 3]);
            }
            let before = flying.len();
            for _ in 0..rng.next() % 4 {
                let mut arrives = rng.chance(70.0);
                let frame = from.next_frame(now, &capacity, false, |d| {
                    halves += u32::from(d.shard.is_some());
                    if arrives {
                        to.receive(d, |m| {
                            assert_eq!(m, message(got));
                            got += 1;
                        })
                        .unwrap();
                    }
                    true
                });
                let Some(Some(frame)) = frame else { break };
                // Now and then a loss is suspected although the frame arrived.
                arrives &= rng.chance(95.0);
                if arrives {
                    flying.push((frame.number, frame.unit));
                } else if rng.chance(50.0) {
                    from.lost(frame.number, frame.unit);
                } else {
                    flying.push((frame.number, frame.unit | 0x100));
                }
            }
            let idle = flying.len() == before;
            while flying.len() > 6 || (idle && !flying.is_empty()) {
                let i = rng.next() as usize % flying.len();
                match flying.swap_remove(i) {
                    (number, unit) if unit < 0x100 => from.acked(number, unit),
                    (number, unit) => from.lost(number, unit & 0xff),
                };
            }
        }
        assert!(halves > 500, "{halves}");
        assert!(from.out.iter().all(|s| s.state != State::Unsent));
    }

    #[test]
    fn segments_fill_datagrams() {
        let mut c = Channel::new(ChannelConfig::reliable(1));
        for (datagram, segment) in [
            (1200, 1120),
            (1300, 1249),
            (1452, 1400),
            (1700, 1400),
            (4000, 1311),
            (8952, 1264),
        ] {
            c.fit(datagram);
            assert_eq!(c.segment, segment, "{datagram}");
        }
    }
}
