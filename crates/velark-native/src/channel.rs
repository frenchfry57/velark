//! Per-channel settings, reliable ordering, and dispatch by delivery mode.
use crate::{
    repair::{Capacity, Path},
    shield::Cover,
    time::{Duration, Instant},
    unreliable::{Inbox, Outbox},
    wire::{
        BASE_DATAGRAM, Data, HEADER, LOOSE_REST, LOOSE_START, MAX_FRAGMENT, MAX_SEGMENT, MAX_SMALL,
        MIN_ACK, Shard, TAG,
    },
};
use std::collections::VecDeque;

/// Largest accepted `max_message`.
pub(crate) const MAX_MESSAGE: usize = 1024 * MAX_FRAGMENT;
pub(crate) const MAX_RELIABLE_WINDOW: usize = 2048;
/// Segments that may wait beyond the window, since empty messages take one too.
const MAX_WAITING: usize = 4096;
const SPARE_BUFFERS: usize = 32;
/// Time to notice a loss and send again, beyond the round trip.
const RETRY: Duration = Duration::from_millis(20);

/// How a channel delivers messages.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
#[non_exhaustive]
pub enum Mode {
    /// Each message arrives at most once, in any order.
    Unordered = 1,
    /// Older messages are discarded, both while queued and on arrival.
    Latest = 2,
    /// Every message arrives once and in order, or the connection fails. In any order with
    /// [`ChannelConfig::ordered`] off.
    Reliable = 3,
}

/// Both peers must configure the same channels. Undeclared channels are refused.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct ChannelConfig {
    /// Its number, 0 to 255, which `send` and [`crate::Event::Message`] use.
    pub id: u8,
    /// How it delivers.
    pub mode: Mode,
    /// Lower values leave first when several channels are waiting. Equal ones take turns.
    /// Messages that overtake others also make those build less of a queue in the network.
    pub priority: u8,
    /// Largest message in bytes, at most 1024 fragments.
    pub max_message: usize,
    /// Bytes that may wait locally. An unordered channel drops its oldest
    /// message to stay within this. A reliable channel reports [`crate::SendError::Full`].
    pub queue_bytes: usize,
    /// Useful lifetime of an unreliable message. It is dropped after waiting this
    /// long locally, and not repaired if the repair would arrive later than this.
    pub max_age: Option<std::time::Duration>,
    /// Reliable segments that may be unacknowledged, at most 2048. One carries 1120 to 1400
    /// bytes, so a channel cannot send more than `window * 1400` bytes, or `queue_bytes` if
    /// that is less, in one round trip. The 128 segments by default are enough for 14 Mbit/s
    /// at 100 ms. The peer may have to hold as much, see
    /// [`crate::Config::receive_memory_per_session`].
    pub window: usize,
    /// Reliable segments that the peer may have on the way to us, if more than `window`.
    /// It sends no more than its own `window` until [`crate::Endpoint::set_window`] there
    /// allows it. So a new version can take more, and learn from the first messages whether
    /// its peer does.
    pub accept: usize,
    /// Whether a reliable message waits for those sent before it. On by default.
    pub ordered: bool,
    /// Take a message that arrives with the handshake, and send one that way. See
    /// [`crate::Endpoint::connect_early`]. Off by default.
    pub early: bool,
    /// Protect messages against loss: retransmit unreliable ones while they are
    /// useful and add parity or sums when the path needs it.
    pub repair: bool,
    /// Repair a lost unordered message at once and not only in time for `max_age`. See
    /// [`ChannelConfig::prompt`]. Off by default.
    pub prompt: bool,
    /// How many packets in a row may leave without this channel while it waits, or 0 for any
    /// number. See [`ChannelConfig::patience`]. 0 by default.
    pub patience: u8,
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
            accept: 0,
            ordered: true,
            early: false,
            repair: true,
            prompt: false,
            patience: 0,
        }
    }
    /// A channel with [`Mode::Unordered`] and the default settings.
    pub fn unordered(id: u8) -> Self {
        Self::new(id, Mode::Unordered)
    }
    /// A channel with [`Mode::Latest`] and the default settings.
    pub fn latest(id: u8) -> Self {
        Self::new(id, Mode::Latest)
    }
    /// A channel with [`Mode::Reliable`] and the default settings.
    pub fn reliable(id: u8) -> Self {
        Self::new(id, Mode::Reliable)
    }
    /// Set [`ChannelConfig::priority`](#structfield.priority), 128 by default. Lower leaves first.
    pub fn priority(mut self, priority: u8) -> Self {
        self.priority = priority;
        self
    }
    /// Set [`ChannelConfig::max_message`](#structfield.max_message), 64 KiB by default.
    pub fn max_message(mut self, bytes: usize) -> Self {
        self.max_message = bytes;
        self
    }
    /// Set [`ChannelConfig::queue_bytes`](#structfield.queue_bytes), 256 KiB by default.
    pub fn queue_bytes(mut self, bytes: usize) -> Self {
        self.queue_bytes = bytes;
        self
    }
    /// Set [`ChannelConfig::max_age`](#structfield.max_age). Without it messages do not expire.
    pub fn max_age(mut self, age: std::time::Duration) -> Self {
        self.max_age = Some(age);
        self
    }
    /// Set [`ChannelConfig::window`](#structfield.window), 128 by default.
    pub fn window(mut self, segments: usize) -> Self {
        self.window = segments;
        self
    }
    /// Set [`ChannelConfig::accept`](#structfield.accept), by default no more than `window`.
    pub fn accept(mut self, segments: usize) -> Self {
        self.accept = segments;
        self
    }
    /// The window that the peer may use.
    fn accepts(&self) -> usize {
        self.window.max(self.accept)
    }

    /// With `false`, a reliable channel hands over every message as soon as it is complete.
    /// A lost one then holds up nobody else, but the order is no longer that of sending.
    /// For what is independent: events that carry their own time, parts of files, assets.
    /// No effect on other channels.
    pub fn ordered(mut self, on: bool) -> Self {
        self.ordered = on;
        self
    }

    /// Turn protection against loss off or on. It is on by default.
    pub fn repair(mut self, on: bool) -> Self {
        self.repair = on;
        self
    }

    /// For an unordered channel whose messages are worth more the sooner they arrive, such as
    /// input and commands. Without this a lost one is only brought back in time for
    /// `max_age`, which is all that voice in a buffer needs. With it small messages are
    /// protected as those of a reliable channel are: once the path loses packets, a little
    /// more is sent right after each, so that most losses cost milliseconds and not a round
    /// trip. Only affects the sender. No effect on other channels.
    pub fn prompt(mut self, on: bool) -> Self {
        self.prompt = on;
        self
    }

    /// Without this, channels of a lower [`priority`](#structfield.priority) value that always
    /// have something to send keep this one waiting for as long as they do. With it, once
    /// `packets` packets in a row had nothing of this channel although it was waiting, it goes
    /// first in the next one. So it always gets at least about one packet in `packets + 1`,
    /// and nothing changes for the others while the line has room for all. For what has to
    /// arrive even if voice or video is more than the line can carry. Only affects the sender.
    pub fn patience(mut self, packets: u8) -> Self {
        self.patience = packets;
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
            && (self.mode != Mode::Reliable
                || self.window > 0 && self.accepts() <= MAX_RELIABLE_WINDOW)
    }
    /// Upper bound on payload bytes a peer can make this channel hold.
    pub(crate) fn receive_memory(&self) -> usize {
        let whole = self.max_message.div_ceil(MAX_FRAGMENT) * MAX_FRAGMENT;
        match self.mode {
            Mode::Unordered | Mode::Latest => Inbox::budget(self),
            // One message in order, and one that is put together ahead of it.
            Mode::Reliable if !self.ordered => self.accepts() * MAX_SEGMENT + 2 * whole,
            Mode::Reliable => self.accepts() * MAX_SEGMENT + whole,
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
    /// It starts a message.
    first: bool,
    more: bool,
    /// For a segment that is too long for the path: the first half was just written,
    /// and which halves have arrived, one bit each.
    begun: bool,
    arrived: u8,
    data: Vec<u8>,
}
impl Outgoing {
    fn new(state: State, data: Vec<u8>, first: bool, more: bool) -> Self {
        Self {
            state,
            first,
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
    /// It starts a message. Only known on a channel without order.
    first: bool,
    /// Its message was delivered ahead of its turn.
    done: bool,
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

#[inline(always)]
fn kind(cfg: &ChannelConfig, first: bool) -> u8 {
    match (cfg.mode, cfg.ordered) {
        (Mode::Reliable, false) if first => LOOSE_START,
        (Mode::Reliable, false) => LOOSE_REST,
        (mode, _) => mode as u8,
    }
}

/// Header of a reliable segment that shares its packet, unless it is very short.
const FRAME: usize = 6;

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
    /// Reliable segments that may be on the way to the peer.
    pub window: usize,
    pub outbox: Outbox,
    pub inbox: Inbox,

    // Reliable, sending. `out[0]` is segment `base`.
    spare: Vec<Vec<u8>>,
    queued: usize,
    base: u64,
    out: VecDeque<Outgoing>,
    /// Index into `out` of the first segment never sent.
    fresh: usize,
    /// What the packet of the last segment has left, as long as that waits to be sent.
    left: usize,
    lost: usize,
    /// No pending repair precedes this absolute segment number. Late acknowledgements
    /// may advance `base` past it or leave an acknowledged segment here.
    retry_from: u64,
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
    /// Room to put a message together ahead of its turn.
    early: Vec<u8>,
}

impl Channel {
    pub fn new(cfg: ChannelConfig) -> Self {
        Self {
            window: cfg.window,
            outbox: Outbox::new(&cfg),
            inbox: Inbox::new(&cfg),
            spare: Vec::new(),
            queued: 0,
            base: 0,
            out: VecDeque::new(),
            fresh: 0,
            left: 0,
            lost: 0,
            retry_from: 0,
            cover: Cover::default(),
            patient: patient(&cfg, &Path::default()),
            segment: MAX_FRAGMENT,
            expected: 0,
            held: Vec::new(),
            waiting: 0,
            whole: Vec::new(),
            early: Vec::new(),
            cfg,
        }
    }
    pub fn retained(&self) -> usize {
        self.queued + self.outbox.retained()
    }

    fn reliable(&self) -> bool {
        self.cfg.mode == Mode::Reliable
    }

    /// What frames of this channel call themselves.
    #[inline(always)]
    pub fn kind(&self, first: bool) -> u8 {
        kind(&self.cfg, first)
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
        // Also tells what would arrive too late, which matters without repair as well.
        self.outbox.adapt(path);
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
        let lifetime = Path::lifetime(self.cfg.max_age.map(Into::into));
        let useful = path.horizon(lifetime);
        let latest = (self.cfg.mode == Mode::Latest).then_some(self.cfg.id);
        let mut rate = match latest {
            None => thinned.rate(lifetime, interval),
            // Only the packets until the next message can help.
            Some(_) => f32::from(u8::from(thinned.needs_sums(lifetime))),
        };
        if few && rate > 0.0 {
            rate = rate.max(1.0);
        }
        let prompt = self.cfg.prompt && self.cfg.mode == Mode::Unordered;
        self.cover = Cover {
            // Or if too few packets leave in time to carry a sum.
            prompts: match (rate > 0.0 && useful < interval * 2) || prompt {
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
            self.lost == 0 && self.fresh == self.out.len() && self.out.len() < self.window
        } else {
            self.outbox.idle()
        }
    }
    pub fn waiting_to_send(&self) -> bool {
        if self.reliable() {
            self.lost > 0 || self.fresh < self.out.len().min(self.window)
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
        self.out
            .push_back(Outgoing::new(State::Sent, data, true, false));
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

    /// How many more packets full of a message a reliable queue takes, if its bytes allow.
    pub fn packets_left(&self) -> usize {
        (self.window + MAX_WAITING).saturating_sub(self.out.len())
    }

    /// Returns false if a reliable queue has no room.
    pub fn enqueue(&mut self, now: Instant, payload: &[u8]) -> bool {
        if !self.reliable() {
            self.outbox.enqueue(now, payload);
            return true;
        }
        let count = payload.len().div_ceil(self.segment).max(1);
        let most = self.window.max(count) + MAX_WAITING;
        // Empty and tiny messages still cost a segment, so bound the count too.
        if self.queued + payload.len() > self.cfg.queue_bytes || self.out.len() + count > most {
            return false;
        }
        self.queued += payload.len();
        if self.fresh == self.out.len() {
            self.left = 0;
        }
        // A long message starts in the packet that the last one did not fill. Besides the space,
        // a short packet costs more calls, because the kernel only takes equal ones at once. A
        // message of one segment stays whole: it would be late if either packet got lost.
        let mut take = match self.left.saturating_sub(FRAME) {
            fits if fits > MAX_SMALL && count > 1 && self.out.len() + count < most => {
                fits.min(self.segment)
            }
            _ => self.segment,
        };
        let (mut rest, mut first) = (payload, true);
        loop {
            let (piece, after) = rest.split_at(take.min(rest.len()));
            let data = self.store(piece);
            let more = !after.is_empty();
            self.out
                .push_back(Outgoing::new(State::Unsent, data, first, more));
            let needs = FRAME + piece.len();
            self.left = match self.left.checked_sub(needs) {
                Some(left) => left,
                None => (FRAME + self.segment).saturating_sub(needs),
            };
            if !more {
                return true;
            }
            (rest, first, take) = (after, false, self.segment);
        }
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

    /// Whether the next message is small enough to leave although the window is full.
    pub fn small_next(&self) -> bool {
        if !self.reliable() {
            return self.outbox.small_next();
        }
        let next = match self.lost {
            0 => self.fresh,
            _ => self.retry_from.saturating_sub(self.base) as usize,
        };
        self.out
            .get(next)
            .is_some_and(|s| s.data.len() <= MAX_SMALL)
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
            let start = self.retry_from.saturating_sub(self.base) as usize;
            start
                + self
                    .out
                    .range(start..)
                    .position(|s| s.state == State::Lost)?
        } else if self.fresh < self.out.len().min(self.window) {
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
            mode: kind(&self.cfg, seg.first),
            channel: self.cfg.id,
            seq: number,
            // The peer expects one of the segments that it accepts.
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
                State::Lost => {
                    self.lost -= 1;
                    self.retry_from = self.base + i as u64 + 1;
                }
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
        let at = self.base + i as u64;
        if self.lost == 0 || at < self.retry_from {
            self.retry_from = at;
        }
        self.lost += 1;
        true
    }

    // ---- receiving ----

    /// Accept an authenticated frame and hand complete messages to `deliver`.
    #[inline(always)]
    pub fn receive(&mut self, d: &Data<'_>, deliver: impl FnMut(&[u8])) -> Result<(), Violation> {
        // Only one of the two that a channel without order uses passes here.
        if d.mode != self.kind(d.mode == LOOSE_START) {
            return Err(Violation);
        }
        if self.reliable() && !self.cfg.ordered {
            self.receive_loose(d, deliver)
        } else if self.reliable() {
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
        let window = self.cfg.accepts();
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

    /// Like `receive_reliable`, but a message does not wait for the ones before it. All is
    /// held until its turn comes, so that repeats are known and the window has an end.
    fn receive_loose(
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
        let (window, max) = (self.cfg.accepts() as u64, self.cfg.max_message);
        if ahead >= window {
            return Err(Violation);
        }
        let first = d.mode == LOOSE_START;
        if ahead == 0 && d.shard.is_none() {
            // Nothing is copied when nothing is missing.
            if first != self.whole.is_empty() {
                return Err(Violation);
            }
            join(&mut self.whole, max, d.payload, d.more, &mut deliver)?;
            self.expected += 1;
            if let Some(slot) = self.held.get_mut((seq % window) as usize) {
                slot.halves = 0;
            }
        } else {
            if self.held.is_empty() {
                self.held.resize_with(self.cfg.accepts(), Incoming::default);
            }
            let slot = &mut self.held[(seq % window) as usize];
            if slot.present || !slot.add(d)? {
                return Ok(());
            }
            (slot.present, slot.first, slot.done) = (true, first, false);
            self.waiting += 1;
            if ahead > 0 {
                self.deliver_early(seq, &mut deliver)?;
            }
        }
        while self.waiting > 0 {
            let slot = &mut self.held[(self.expected % window) as usize];
            if !slot.present {
                break;
            }
            slot.present = false;
            self.waiting -= 1;
            self.expected += 1;
            // Messages do not overlap.
            if self.whole.is_empty() != (slot.first || slot.done) {
                return Err(Violation);
            }
            if !slot.done {
                join(&mut self.whole, max, &slot.data, slot.more, &mut deliver)?;
            }
        }
        Ok(())
    }
    /// Deliver the message that the segment `seq` belongs to, if all of it is held.
    fn deliver_early(
        &mut self,
        seq: u64,
        deliver: &mut impl FnMut(&[u8]),
    ) -> Result<(), Violation> {
        let window = self.cfg.accepts() as u64;
        let slot = |n: u64| &self.held[(n % window) as usize];
        // The end first: while a long message comes in order, that takes one look.
        let (mut start, mut end) = (seq, seq);
        while slot(end).more {
            end += 1;
            if end >= self.expected + window || !slot(end).present {
                return Ok(());
            }
            if slot(end).first {
                return Err(Violation);
            }
        }
        while !slot(start).first {
            start -= 1;
            // The one that is expected is never held here.
            if !slot(start).present {
                return Ok(());
            }
            if !slot(start).more {
                return Err(Violation);
            }
        }
        // `whole` may hold the beginning of the message whose turn it is.
        let mut message = std::mem::take(&mut self.early);
        for n in start..=end {
            let slot = &mut self.held[(n % window) as usize];
            slot.done = true;
            join(
                &mut message,
                self.cfg.max_message,
                &slot.data,
                slot.more,
                deliver,
            )?;
        }
        self.early = message;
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
impl Channel {
    pub fn expects(&self) -> u64 {
        match self.reliable() {
            true => self.expected,
            false => self.inbox.newest(),
        }
    }
    pub fn check(&self) {
        let cfg = &self.cfg;
        self.outbox.check(cfg);
        self.inbox.check(cfg);
        let held: usize = self.out.iter().map(|s| s.data.len()).sum();
        assert_eq!(self.queued, held, "queued bytes");
        assert!(self.queued <= cfg.queue_bytes, "queue limit");
        let lost = self.out.iter().filter(|s| s.state == State::Lost).count();
        assert_eq!(self.lost, lost, "lost segments");
        assert!(self.fresh <= self.out.len(), "fresh");
        for (i, s) in self.out.iter().enumerate() {
            assert_eq!(s.state == State::Unsent, i >= self.fresh, "segment {i}");
            assert!(s.state != State::Lost || self.base + i as u64 >= self.retry_from);
        }
        assert!(self.held.is_empty() || self.held.len() == cfg.accepts());
        assert!(self.held.iter().all(|s| s.data.len() <= MAX_SEGMENT));
        let present = self.held.iter().filter(|s| s.present).count();
        assert_eq!(self.waiting, present, "waiting");
        assert!(self.whole.len() <= cfg.max_message && self.early.len() <= cfg.max_message);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sim::net::Rng;

    #[test]
    fn a_full_queue_is_foretold() {
        let now = Instant::now();
        let mut c = Channel::new(ChannelConfig::reliable(1).window(16));
        assert!(c.enqueue(now, &vec![0; 5 * c.segment]));
        let left = c.packets_left();
        assert_eq!(left, 16 + MAX_WAITING - 5);
        for n in (0..left).rev() {
            assert!(c.enqueue(now, &[]));
            assert_eq!(c.packets_left(), n);
        }
        assert!(!c.enqueue(now, &[]));
    }

    /// Lengths of the segments that wait.
    fn pieces(c: &Channel) -> Vec<usize> {
        c.out.iter().map(|s| s.data.len()).collect()
    }
    #[test]
    fn long_messages_leave_no_packet_half_empty() {
        let now = Instant::now();
        let mut c = Channel::new(ChannelConfig::reliable(1).window(64));
        for _ in 0..8 {
            assert!(c.enqueue(now, &[0; 16_384]));
        }
        let room = FRAME + c.segment;
        let (mut packets, mut used) = (vec![], 0);
        for n in pieces(&c) {
            if used + FRAME + n > room {
                packets.push(std::mem::take(&mut used));
            }
            used += FRAME + n;
        }
        // A rest that is too short to be worth a segment stays empty.
        let least = packets.iter().min().unwrap();
        assert!(*least >= room - FRAME - MAX_SMALL, "{packets:?}");
        let full = packets.iter().filter(|&&n| n == room).count();
        assert!(full * 10 >= packets.len() * 9, "{packets:?}");
    }
    #[test]
    fn only_long_messages_are_cut_to_fill_a_packet() {
        let now = Instant::now();
        let new = || Channel::new(ChannelConfig::reliable(1).window(64));
        let (mut c, full) = (new(), MAX_FRAGMENT);
        // One segment stays whole although it would start in the packet before.
        assert!(c.enqueue(now, &vec![0; full + 400]) && c.enqueue(now, &[0; 1000]));
        assert_eq!(pieces(&c), [full, 400, 1000]);
        // The packet that had room has left already.
        let mut c = new();
        assert!(c.enqueue(now, &vec![0; full + 400]));
        c.fresh = 2;
        assert!(c.enqueue(now, &vec![0; full + 400]));
        assert_eq!(pieces(&c)[2..], [full, 400]);
        // The queue takes as many as it promised.
        let mut c = new();
        assert!(c.enqueue(now, &vec![0; full + 400]));
        while c.packets_left() > 2 {
            assert!(c.enqueue(now, &[]));
        }
        c.left = FRAME + full - 100;
        assert!(c.enqueue(now, &vec![0; 2 * full]));
        assert_eq!(c.packets_left(), 0);
    }

    /// Frames of a segment that was cut for a larger datagram, lost and acknowledged in
    /// every order, also while only its first half has been written.
    #[test]
    fn halves_of_long_segments_all_arrive() {
        assert_eq!(halves_arrive(true), 0);
        // Many more would have waited for one that was lost.
        let early = halves_arrive(false);
        assert!(early > 500, "{early}");
    }
    /// Returns how many messages came before their turn.
    fn halves_arrive(ordered: bool) -> usize {
        let mut rng = Rng(11);
        let now = Instant::now();
        let capacity = crate::recovery::Recovery::new(now).capacity();
        let cfg = ChannelConfig::reliable(1).window(16).ordered(ordered);
        let (mut from, mut to) = (Channel::new(cfg.clone()), Channel::new(cfg));
        let (mut sent, mut got, mut halves) = (0, 0, 0);
        let mut flying: Vec<(u32, u16)> = vec![];
        let (mut there, mut early) = (vec![false; 3000], 0);
        let message = |i: usize| {
            let mut m = vec![i as u8; 900 + i * 37 % 4000];
            m[..4].copy_from_slice(&(i as u32).to_be_bytes());
            m
        };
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
                            let i = u32::from_be_bytes(m[..4].try_into().unwrap()) as usize;
                            assert_eq!(m, message(i));
                            assert!(!std::mem::replace(&mut there[i], true), "twice");
                            early += usize::from(there[..i].contains(&false));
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
        early
    }

    /// Feed segments, given as number, whether each starts a message, whether that goes on,
    /// and its byte. Returns what is delivered, one string for each segment.
    fn loose(segments: &[(u32, bool, bool, &str)]) -> Result<Vec<String>, Violation> {
        let mut c = Channel::new(ChannelConfig::reliable(1).window(8).ordered(false));
        let mut all = vec![];
        for &(seq, first, more, payload) in segments {
            let mut now = vec![];
            let d = Data {
                mode: c.kind(first),
                channel: 1,
                seq,
                short: true,
                shard: None,
                more,
                payload: payload.as_bytes(),
            };
            c.receive(&d, |m| now.push(String::from_utf8(m.to_vec()).unwrap()))?;
            all.push(now.join(","));
        }
        Ok(all)
    }

    #[test]
    fn without_order_complete_messages_wait_for_nobody() {
        let (a, b, c) = (
            (0, true, false, "a"),
            (1, true, true, "b"),
            (2, false, true, "c"),
        );
        let (d, e, f) = (
            (3, false, false, "d"),
            (4, true, false, ""),
            (5, true, false, "f"),
        );
        let run = |segments: &[_]| loose(segments).unwrap();
        assert_eq!(run(&[a, b, c, d, f]), ["a", "", "", "bcd", "f"]);
        assert_eq!(
            run(&[f, d, b, c, a, e, f]),
            ["f", "", "", "bcd", "a", "", ""]
        );
        // The middle comes last, as part of the message whose turn it is.
        assert_eq!(
            run(&[a, b, d, f, c, b, e]),
            ["a", "", "", "f", "bcd", "", ""]
        );
        // All eight places of the window are used again.
        let long: Vec<_> = (0..40).map(|i| (i ^ 1, true, false, "x")).collect();
        assert_eq!(run(&long), vec!["x"; 40]);
    }

    #[test]
    fn without_order_messages_cannot_overlap() {
        let (start, whole) = ((1, true, true, "s"), (2, true, false, "w"));
        let (rest, end) = ((2, false, true, "r"), (3, false, false, "e"));
        for bad in [
            // A rest of nothing.
            &[(0, false, false, "x")][..],
            &[(1, true, false, "x"), end, (2, false, false, "y")],
            // One that starts within another one, seen from each side.
            &[whole, start],
            &[start, whole, (0, true, false, "x")],
            &[(0, true, true, "x"), (1, true, false, "y")],
            &[(1, true, false, "y"), (0, true, true, "x")],
            // Neither is whole, so only their turn shows it.
            &[(1, true, true, "x"), (0, true, true, "y")],
            // Endless.
            &[start, end, (2, false, true, "")],
            &[(8, true, false, "x")],
        ] {
            assert!(loose(bad).is_err(), "{bad:?}");
        }
        assert!(loose(&[start, rest, end]).is_ok());
    }

    #[test]
    fn retransmits_the_oldest_loss_after_late_acks_and_new_losses() {
        let now = Instant::now();
        let capacity = crate::recovery::Recovery::new(now).capacity();
        let mut c = Channel::new(ChannelConfig::reliable(1));
        c.base = u64::from(u32::MAX) - 3;
        for _ in 0..9 {
            c.direct(now, b"data");
        }
        let number = |i: u32| (u32::MAX - 3).wrapping_add(i);
        let next = |c: &mut Channel| {
            c.next_frame(now, &capacity, false, |_| true)
                .unwrap()
                .unwrap()
                .number
        };
        for i in [8, 5, 6] {
            assert!(c.lost(number(i), 0));
        }
        // A full packet must leave its first unsent repair at the front.
        assert!(matches!(
            c.next_frame(now, &capacity, false, |_| false),
            Some(None)
        ));
        assert_eq!(next(&mut c), number(5));
        assert!(c.lost(number(2), 0));
        assert_eq!(next(&mut c), number(2));
        // A late ACK removes the next repair and moves the base beyond it.
        for i in 0..7 {
            c.acked(number(i), 0);
        }
        assert_eq!(next(&mut c), number(8));
        assert!(!c.waiting_to_send());
        assert!(c.lost(number(7), 0));
        assert_eq!(next(&mut c), number(7));
        assert!(!c.waiting_to_send());
    }

    /// cargo test --release -p velark-native --lib bench_retransmit -- --ignored --nocapture
    #[test]
    #[ignore = "benchmark"]
    fn bench_retransmit() {
        let now = Instant::now();
        let capacity = crate::recovery::Recovery::new(now).capacity();
        for (window, stride) in [(128, 128), (128, 16), (512, 16), (512, 1)] {
            let mut c = Channel::new(ChannelConfig::reliable(1).window(window));
            for _ in 0..window {
                c.direct(now, &[0; 64]);
            }
            let count = 512_000;
            let start = std::time::Instant::now();
            for _ in 0..count / (window / stride) {
                for i in (stride - 1..window).step_by(stride) {
                    assert!(c.lost(i as u32, 0));
                }
                for i in (stride - 1..window).step_by(stride) {
                    let written = c.next_frame(now, &capacity, false, |d| {
                        std::hint::black_box(d);
                        true
                    });
                    assert_eq!(written.unwrap().unwrap().number, i as u32);
                }
            }
            let ns = start.elapsed().as_nanos() as f64 / count as f64;
            println!("window {window}, lose every {stride}: {ns:.1} ns/repair");
        }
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
