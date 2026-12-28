//! One established session: packet assembly, acknowledgements and timers.
use crate::time::{Duration, Instant};
use crate::{
    channel::{Channel, ChannelConfig, MAX_RELIABLE_WINDOW, Mode},
    crypto::{Opener, Sealer},
    handshake::Keys,
    mtu::Search,
    recovery::{Fate, LAZY_ACK_DELAY, MAX_ACK_DELAY, MAX_TRACKED, Recovery, Segment, Segments},
    repair::Path,
    replay::Window,
    shield::{Rebuild, Shield},
    wire::*,
};

/// Acknowledge at least once per this many ack-eliciting packets.
const ACK_EVERY: u32 = 8;
/// Fill datagrams beyond the ordinary size only while the window holds this many, so that
/// a small window is not spent on one or two.
const LARGE_AFTER: u64 = 8;
/// Without a sign of life for this long, larger datagrams are suspected.
const SILENCE: Duration = Duration::from_secs(1);
/// Redundancy allowed per data packet on top of its own size, so that small messages
/// can ride along more than once.
const PACKET_CREDIT: usize = 256;
/// Redundant bytes that can be saved up, about one large video frame.
const MAX_CREDIT: usize = 64 * 1024;
const NO_CHANNEL: u8 = u8::MAX;
/// Reserved so a slot index always differs from `NO_CHANNEL`.
pub(crate) const MAX_CHANNELS: usize = 255;

/// Why a session ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum CloseReason {
    /// Closed by the local application.
    Local,
    /// The peer closed the session with this application code.
    Peer(u16),
    /// Nothing authentic arrived within the idle timeout.
    Idle,
    /// The handshake did not finish in time.
    HandshakeTimeout,
    /// An authenticated peer broke the protocol.
    Protocol,
    /// Replaced by a newer session from the same peer key, or its key was revoked.
    Superseded,
}

impl CloseReason {
    /// The code in [`CloseReason::Peer`] when the peer ended the session because we broke
    /// the protocol, usually with channels that are not the same as its own.
    pub const VIOLATION: u16 = u16::MAX;
}

/// What happened to a message passed to `send`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Sent {
    /// A datagram of this length was written and should be transmitted now.
    Datagram(usize),
    /// Queued. Call `poll_transmit` until it returns `None`.
    Queued,
}

/// Why a message was not accepted for sending.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum SendError {
    /// No such session, or its handshake is unfinished.
    NotConnected,
    /// No channel of this number is configured.
    UnknownChannel,
    /// The message is longer than [`crate::ChannelConfig::max_message`].
    TooLarge,
    /// The channel or session queue is full. Retry after space becomes available.
    Full,
}
impl std::fmt::Display for SendError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::NotConnected => "session is not established",
            Self::UnknownChannel => "channel is not configured",
            Self::TooLarge => "message exceeds the channel limit",
            Self::Full => "send queue is full",
        })
    }
}
impl std::error::Error for SendError {}

/// Counters for one session.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct Stats {
    /// Datagrams sent.
    pub packets_sent: u64,
    /// Datagrams that were authentic and not replayed.
    pub packets_received: u64,
    /// Packets that failed authentication.
    pub forged: u64,
    /// Duplicates and packets older than the replay window.
    pub replayed: u64,
    /// Packets sent that the peer has to acknowledge, unlike those that only acknowledge.
    /// Of the others nobody learns whether they arrived, so losses are among these.
    pub packets_tracked: u64,
    /// Datagrams that the peer did not acknowledge in time.
    pub packets_lost: u64,
    /// Bytes of parity and sums sent to survive loss. Never more than the
    /// other bytes sent plus 256 per data packet.
    pub redundant_bytes: u64,
    /// Fragmented messages completed from parity.
    pub messages_rebuilt: u64,
    /// Lost packets whose small messages were rebuilt from sums over several packets.
    pub packets_rebuilt: u64,
    /// Unreliable messages dropped locally by replacement, age or queue limits.
    pub messages_dropped: u64,
    /// Average round trip of late. `None` until the first one is measured.
    pub smoothed_rtt: Option<std::time::Duration>,
    /// Round trip of the path itself, without waiting in queues. How far `smoothed_rtt` is
    /// above it tells how full they are.
    pub min_rtt: Option<std::time::Duration>,
    /// How much round trips vary, the RTTVAR of RFC 9002. A jitter buffer needs a few of it.
    pub rtt_variation: std::time::Duration,
    /// Recent packets lost out of a million, over about the last 256. Repairs hide most of
    /// it from the application.
    pub loss_ppm: u32,
    /// Bytes per second that congestion control lets through now, for everything: headers
    /// and repairs as well. An encoder should stay below. It is a guess at first, and only
    /// grows while the session sends about that much.
    pub send_rate: u64,
    /// Bytes that congestion control lets be on the way at once.
    pub congestion_window: u64,
    /// Bytes on the way that are neither acknowledged nor given up.
    pub bytes_in_flight: u64,
    /// Payload bytes still held for transmission or repair across all channels.
    pub queued_bytes: usize,
    /// Times the peer proved a new address.
    pub migrations: u64,
    /// Bytes in the largest datagram that the path is known to carry for bulk data.
    pub datagram_size: usize,
}

#[derive(Clone, Debug)]
pub(crate) struct Tuning {
    pub session_queue_bytes: usize,
    pub idle: Duration,
    pub keepalive: Option<Duration>,
    /// Largest datagram to try, once `Connection::allow_large` says so.
    pub max_datagram: usize,
    /// Datagrams with messages grow to a multiple of this, unless it is 0.
    pub padding: usize,
}

/// The session must end with this reason.
#[derive(Debug)]
pub(crate) struct Fatal(pub CloseReason);

/// Which received packets the peer already knows we have, so that acknowledgements
/// need not repeat them.
#[derive(Default)]
struct Reported {
    /// The peer saw the acknowledgement of everything received below this.
    known: u64,
    /// A packet of ours with an acknowledgement, and what it reported up to.
    mark: Option<(u64, u64)>,
}
impl Reported {
    /// Give up on a mark the peer has not confirmed after this many packets.
    const PATIENCE: u64 = 128;

    /// Packets an acknowledgement in packet `pn` has to report, if `next` is the next one
    /// expected from the peer.
    #[inline(always)]
    fn span(&mut self, pn: u64, next: u64) -> u64 {
        if self.mark.is_none_or(|(at, _)| pn > at + Self::PATIENCE) {
            self.mark = Some((pn, next));
        }
        next.saturating_sub(self.known)
    }
    /// A packet arrived. If it is a late one, no earlier report mentioned it.
    #[inline(always)]
    fn received(&mut self, pn: u64) {
        if self.mark.is_some_and(|(_, below)| pn < below) {
            self.mark = None;
        }
        self.known = self.known.min(pn);
    }
    /// The peer acknowledged packets of ours.
    #[inline(always)]
    fn confirmed(&mut self, ack: &Ack) {
        if let Some((pn, below)) = self.mark {
            let back = ack.largest.wrapping_sub(pn as u32) as usize;
            if back < 64 * ACK_WORDS && ack.words[back / 64] >> (back % 64) & 1 == 1 {
                self.known = below;
                self.mark = None;
            }
        }
    }
}

/// Deliver small frames that were rebuilt. Channels drop what they have already.
fn replay(
    channels: &mut [Channel],
    lookup: &[u8; 256],
    frames: &[u8],
    deliver: &mut impl FnMut(u8, &[u8]),
) -> Result<(), Fatal> {
    const BROKEN: Fatal = Fatal(CloseReason::Protocol);
    let mut r = Reader(frames);
    while !r.0.is_empty() {
        // Only messages belong here. Anything else has to arrive in a packet of its own.
        let Some(Frame::Data(d)) = read_frame(&mut r) else {
            return Err(BROKEN);
        };
        let i = lookup[d.channel as usize] as usize;
        let c = channels.get_mut(i).ok_or(BROKEN)?;
        c.receive(&d, |m| deliver(d.channel, m))
            .map_err(|_| BROKEN)?;
    }
    Ok(())
}

/// Usual time between packets, not counting those that leave together.
struct Rhythm {
    last: Instant,
    interval: Duration,
}
impl Rhythm {
    fn new(now: Instant) -> Self {
        Self {
            last: now,
            interval: LAZY_ACK_DELAY,
        }
    }
    #[inline(always)]
    fn beat(&mut self, now: Instant) {
        const TOGETHER: Duration = Duration::from_millis(1);
        const LONGEST: Duration = Duration::from_millis(100);
        let since = now.saturating_duration_since(self.last);
        if since >= TOGETHER {
            self.interval = (self.interval * 7 + since.min(LONGEST)) / 8;
            self.last = now;
        }
    }
}
/// The rhythm of sending, which tells how soon another packet will reveal a loss.
struct Pulse {
    all: Rhythm,
    /// Packets with small messages, and the interval that repairs were planned with.
    small: Rhythm,
    planned: Duration,
    /// When data last came from the peer, and the share of packets that answer some.
    heard_at: Instant,
    answers: f32,
}
impl Pulse {
    fn new(now: Instant) -> Self {
        Self {
            all: Rhythm::new(now),
            small: Rhythm::new(now),
            planned: LAZY_ACK_DELAY,
            heard_at: now,
            answers: 0.0,
        }
    }
    #[inline(always)]
    fn beat(&mut self, now: Instant, small: bool) {
        const PROMPTLY: Duration = Duration::from_millis(2);
        self.all.beat(now);
        if small {
            self.small.beat(now);
        }
        let answer = now.saturating_duration_since(self.heard_at) < PROMPTLY;
        self.answers += (f32::from(u8::from(answer)) - self.answers) / 8.0;
    }
    /// Whether the next packet will soon reveal a loss of this one. One that waits for an
    /// answer to this one will not, which is only worth the risk if hardly any get lost.
    #[inline(always)]
    fn reveals_loss(&self, lossy: bool) -> bool {
        const DENSE: Duration = Duration::from_millis(40);
        self.all.interval < DENSE && (!lossy || self.answers < 0.5)
    }
    fn changed(&self) -> bool {
        let (a, b) = (self.small.interval, self.planned);
        a.abs_diff(b) > a.min(b) / 3
    }
}

/// Candidates for the next packet, indexed by priority-sorted channel slot.
/// A stale bit costs one visit. Clear it only when the channel reports no
/// sendable frame. A full packet leaves the rest queued.
#[derive(Clone, Copy, Default)]
struct Backlog {
    slots: [u64; MAX_CHANNELS.div_ceil(64)],
    /// One bit per nonempty word. Check the common empty case in one load.
    active: u8,
}

impl Backlog {
    fn mark(&mut self, i: usize) {
        self.slots[i / 64] |= 1 << (i % 64);
        self.active |= 1 << (i / 64);
    }

    fn clear(&mut self, i: usize) {
        let word = &mut self.slots[i / 64];
        *word &= !(1 << (i % 64));
        if *word == 0 {
            self.active &= !(1 << (i / 64));
        }
    }

    fn any(&self) -> bool {
        self.active != 0
    }

    fn first(&self) -> Option<usize> {
        let word = self.any().then(|| self.active.trailing_zeros() as usize)?;
        Some(word * 64 + self.slots[word].trailing_zeros() as usize)
    }

    /// Whether slot `i` or a later one is marked.
    fn any_from(&self, i: usize) -> bool {
        let first = self.slots.get(i / 64).is_some_and(|w| w >> (i % 64) != 0);
        first || self.active.checked_shr(i as u32 / 64 + 1).unwrap_or(0) != 0
    }

    fn has(&self, i: usize) -> bool {
        self.slots[i / 64] >> (i % 64) & 1 == 1
    }
}

/// Channels of equal priority take turns, or the first one with much to send would keep
/// the others waiting for as long as it has more.
struct Turns {
    /// For each slot, where the slots of its priority begin and end.
    equals: Vec<(u8, u8)>,
    /// The slot to begin with, kept where its priority begins.
    begin: Vec<u8>,
    /// The slots with a `patience`, and for each slot how many more packets it lets pass.
    limited: Backlog,
    patience: Vec<(u8, u8)>,
}

impl Turns {
    /// Expects the channels in the order of their priority.
    fn new(channels: &[Channel]) -> Self {
        let same = |a: &Channel, b: &Channel| a.cfg.priority == b.cfg.priority;
        let mut equals = Vec::with_capacity(channels.len());
        for run in channels.chunk_by(same) {
            let start = equals.len();
            equals.resize(start + run.len(), (start as u8, (start + run.len()) as u8));
        }
        let begin = equals.iter().map(|(start, _)| *start).collect();
        let patience: Vec<_> = channels.iter().map(|c| c.cfg.patience).collect();
        let mut limited = Backlog::default();
        let with = |i: &usize| patience[*i] > 0;
        (0..channels.len())
            .filter(with)
            .for_each(|i| limited.mark(i));
        Self {
            equals,
            begin,
            limited,
            patience: patience.into_iter().map(|p| (p, p)).collect(),
        }
    }

    /// The first slot of those `waiting` that has let enough packets pass. Counts this packet
    /// for the others, and `served` starts anew.
    #[inline]
    fn overdue(&mut self, waiting: &Backlog) -> Option<usize> {
        let mut limited = self.limited;
        let mut overdue = None;
        while let Some(i) = limited.first() {
            limited.clear(i);
            let (full, left) = &mut self.patience[i];
            match (waiting.has(i), *left) {
                (false, _) => *left = *full,
                (true, 0) => overdue = overdue.or(Some(i)),
                (true, _) => *left -= 1,
            }
        }
        overdue
    }

    /// Take the slot that comes next out of those `left` for this packet.
    #[inline]
    fn next(&self, left: &mut Backlog) -> Option<usize> {
        let first = left.first()?;
        let (start, end) = self.equals[first];
        let begin = self.begin[start as usize].max(first as u8);
        let i = (begin..end).map(usize::from).find(|i| left.has(*i));
        let i = i.unwrap_or(first);
        left.clear(i);
        Some(i)
    }

    /// The first slot that is less important than slot `i`.
    fn after(&self, i: usize) -> usize {
        self.equals[i].1.into()
    }

    /// Slot `i` had its turn.
    #[inline]
    fn served(&mut self, i: usize) {
        let (start, end) = self.equals[i];
        let next = i as u8 + 1;
        self.begin[start as usize] = if next == end { start } else { next };
        self.patience[i].1 = self.patience[i].0;
    }
}

pub(crate) struct Connection {
    remote_cid: u32,
    sealer: Sealer,
    opener: Opener,
    window: Window,
    /// Acknowledgement owed for what arrived before a jump of numbers, and since when.
    overtaken: Option<(Ack, Instant)>,
    /// The oldest and the newest packet that came after later ones, since the last
    /// acknowledgement.
    late: Option<(u64, u64)>,
    pub recovery: Recovery,
    pub tuning: Tuning,

    /// Sorted by priority. `lookup` maps channel ids to indices.
    channels: Vec<Channel>,
    lookup: [u8; 256],
    backlog: Backlog,
    turns: Turns,

    unacked: u32,
    /// An acknowledgement is owed by this time, `FAR` when nothing is owed.
    ack_by: Instant,
    /// The latest packet arrived out of sequence.
    hurry: bool,
    newest_at: Instant,
    last_received: Instant,
    last_sent: Instant,
    ping: bool,
    /// First ack-eliciting transmission since anything authentic arrived.
    awaiting: Option<Instant>,
    path_challenge: Option<PathToken>,
    path_response: Option<PathToken>,
    closing: Option<u16>,
    /// See [`Self::due`].
    due: Instant,
    reported: Reported,
    mtu: Search,
    /// Datagram size the channels were told.
    pub fitted: usize,
    /// Protection of small messages, and rebuilding those of the peer.
    shield: Shield,
    rebuild: Rebuild,
    /// Small frames of the packet being processed.
    small: Vec<u8>,
    pulse: Pulse,
    /// What repairs were planned for, and whether it loses packets.
    path: Path,
    lossy: bool,
    /// Header length of the packet being written.
    head: usize,
    /// Number of the packet being processed.
    newest: u64,
    /// The first packet of ours after a change of keys, and the oldest of the peer's that is
    /// known to have reported it or a later one.
    settled: (u64, u64),

    /// Redundant bytes that may still be sent.
    credit: usize,
    skip_at: u64,
    rng: u64,
    stats: Stats,
}

impl Connection {
    pub fn new(
        now: Instant,
        keys: &Keys,
        channels: &[ChannelConfig],
        tuning: Tuning,
        seed: u64,
    ) -> Self {
        let mut channels: Vec<_> = channels.iter().cloned().map(Channel::new).collect();
        channels.sort_by_key(|c| c.cfg.priority);
        let turns = Turns::new(&channels);
        let mut lookup = [NO_CHANNEL; 256];
        for (i, c) in channels.iter().enumerate() {
            lookup[c.cfg.id as usize] = i as u8;
        }
        let mut this = Self {
            remote_cid: keys.remote_cid,
            sealer: Sealer::new(&keys.send, &keys.transcript, now),
            opener: Opener::new(&keys.recv, &keys.transcript),
            window: Window::default(),
            overtaken: None,
            late: None,
            recovery: Recovery::new(now),
            tuning,
            channels,
            lookup,
            backlog: Backlog::default(),
            turns,
            unacked: 0,
            ack_by: Instant::FAR,
            hurry: false,
            newest_at: now,
            last_received: now,
            last_sent: now,
            ping: false,
            awaiting: None,
            path_challenge: None,
            path_response: None,
            closing: None,
            due: now,
            reported: Reported::default(),
            mtu: Search::new(BASE_DATAGRAM, now),
            fitted: BASE_DATAGRAM,
            shield: Shield::new(now),
            rebuild: Rebuild::default(),
            small: Vec::new(),
            pulse: Pulse::new(now),
            path: Path::default(),
            lossy: false,
            head: HEADER,
            newest: 0,
            settled: (0, 0),
            credit: 0,
            skip_at: 0,
            rng: seed,
            stats: Stats::default(),
        };
        this.schedule_skip();
        this
    }

    pub fn stats(&self) -> Stats {
        Stats {
            packets_lost: self.recovery.lost,
            messages_dropped: self.channels.iter().map(|c| c.outbox.dropped).sum(),
            messages_rebuilt: self.channels.iter().map(|c| c.inbox.rebuilt).sum(),
            packets_rebuilt: self.rebuild.count,
            datagram_size: self.mtu.size(),
            smoothed_rtt: self.recovery.rtt().map(Into::into),
            min_rtt: self.recovery.min_rtt().map(Into::into),
            rtt_variation: self.recovery.rtt_variation().into(),
            loss_ppm: (self.recovery.loss() * 1e6) as u32,
            send_rate: self.recovery.capacity().per_second as u64,
            congestion_window: self.recovery.window(),
            bytes_in_flight: self.recovery.in_flight(),
            queued_bytes: self.channels.iter().map(Channel::retained).sum(),
            ..self.stats
        }
    }
    pub fn packets_left(&self, channel: u8) -> Option<usize> {
        let c = self.channels.get(self.lookup[channel as usize] as usize)?;
        (c.cfg.mode == Mode::Reliable).then(|| c.packets_left())
    }
    /// Queue a message that has not been sent yet. Its channel must exist.
    pub fn queue(&mut self, now: Instant, channel: u8, payload: &[u8]) {
        let i = self.lookup[channel as usize] as usize;
        if let Some(c) = self.channels.get_mut(i)
            && c.enqueue(now, payload)
        {
            self.backlog.mark(i);
        }
    }
    /// Solicit an acknowledgement with the next transmission.
    pub fn ping(&mut self) {
        self.ping = true;
    }
    pub fn close(&mut self, code: u16) {
        self.closing = Some(code);
    }
    pub fn closing(&self) -> bool {
        self.closing.is_some()
    }

    fn schedule_skip(&mut self) {
        // SplitMix64 over an OS-provided seed that never leaves this host.
        self.rng = self.rng.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.rng;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        self.skip_at = self.sealer.next_pn() + 256 + (z ^ (z >> 31)) % 2048;
    }

    // ---- sending ----

    /// Begin the next packet: choose its header, which depends on its number.
    #[inline(always)]
    fn begin<'a>(&mut self, now: Instant, out: &'a mut [u8; MAX_DATAGRAM]) -> Writer<'a> {
        if self.sealer.next_pn() >= self.skip_at {
            self.recovery.skipped = Some(self.sealer.skip());
            self.schedule_skip();
        }
        // The peer picks the number closest to the next one it expects, which lies between
        // the last one it acknowledged and this one.
        let near = self.sealer.upcoming(now) - self.recovery.arrived() < 1 << 14;
        self.head = if near { SHORT_HEADER } else { HEADER };
        Writer {
            buf: out,
            at: self.head,
            end: PLAIN_END,
        }
    }

    /// See [`crate::Endpoint::set_window`].
    pub fn set_window(&mut self, channel: u8, segments: usize) -> bool {
        let i = self.lookup[channel as usize];
        let c = self.channels.get_mut(i as usize);
        let Some(c) = c.filter(|c| c.cfg.mode == Mode::Reliable) else {
            return false;
        };
        c.window = segments.clamp(1, MAX_RELIABLE_WINDOW);
        true
    }

    /// Send with no queueing when nothing stands in the way, else queue. With `later`,
    /// always queue, so that what follows can share the datagram.
    #[inline]
    pub fn send(
        &mut self,
        now: Instant,
        channel: u8,
        payload: &[u8],
        later: bool,
        out: &mut [u8; MAX_DATAGRAM],
        emit: impl FnOnce(&[u8]),
    ) -> Result<Sent, SendError> {
        if self.closing() {
            return Err(SendError::NotConnected);
        }
        let i = self.lookup[channel as usize];
        let c = self
            .channels
            .get(i as usize)
            .ok_or(SendError::UnknownChannel)?;
        if payload.len() > c.cfg.max_message {
            return Err(SendError::TooLarge);
        }
        // There may be two acknowledgements to carry.
        let taken = if self.two_acks() { MAX_ACK } else { 0 };
        let direct = !later
            && !self.backlog.any()
            && payload.len() + taken <= MAX_FRAGMENT
            && c.idle()
            && self.recovery.can_send(now);
        // Only a direct, unprotected datagram leaves no payload behind. Do the
        // check before assigning a sequence number or emitting anything. Reuse
        // the channels' own accounting so ACKs and expiry release space once.
        let budget = self.tuning.session_queue_bytes;
        if budget != usize::MAX && (!direct || c.cfg.repair || c.cfg.mode == Mode::Reliable) {
            let mut available = self.available(i as usize);
            if payload.len() > available {
                // Nothing visits a quiet channel when its messages expire.
                self.channels.iter_mut().for_each(|c| c.outbox.expire(now));
                available = self.available(i as usize);
            }
            if payload.len() > available {
                return Err(SendError::Full);
            }
            let c = &self.channels[i as usize];
            if c.cfg.mode != Mode::Reliable {
                let limit = available.min(c.cfg.queue_bytes);
                self.channels[i as usize].outbox.limit(limit);
            }
        }
        let c = &mut self.channels[i as usize];
        if !direct {
            if !c.enqueue(now, payload) {
                return Err(SendError::Full);
            }
            let less_important = self.turns.after(i as usize);
            if self.backlog.any_from(less_important) {
                self.recovery.hurry(now);
            }
            self.backlog.mark(i as usize);
            return Ok(Sent::Queued);
        }
        let number = c.next_number(payload.len()).ok_or(SendError::Full)?;
        let tracked = c.cfg.repair || c.cfg.mode == Mode::Reliable;
        let frame = Data {
            mode: c.kind(true),
            channel,
            seq: number,
            short: c.short(),
            shard: None,
            more: false,
            payload,
        };
        let (cover, patient) = (c.cover, c.patient && frame.small());
        let covered = frame.small() && cover.wanted();
        let lazy = patient && self.pulse.reveals_loss(self.lossy);
        let mut w = self.begin(now, out);
        self.write_ack(now, &mut w);
        if lazy {
            w.put(&[F_LAZY]);
        }
        let mut extra = 0;
        if self.shield.active() {
            let reserved = frame.header_len(false) + payload.len();
            extra = self.write_sums(now, &mut w, reserved, false);
        }
        // The last frame has no length, so padding goes in front.
        extra += self.pad(&mut w, frame.header_len(false) + payload.len());
        let from = w.at;
        frame.write_last(&mut w);
        let end = w.at;
        if covered {
            self.shield.begin();
            self.shield.stage(&out[from..end], &cover);
        }
        let (pn, len) = self.seal(now, out, end).ok_or(SendError::NotConnected)?;
        // The rest is bookkeeping, which the datagram need not wait for.
        emit(&out[..len]);
        self.pulse.beat(now, frame.small());
        self.channels[i as usize].direct(now, payload);
        self.credit(end - extra);
        let mut segments = Segments::default();
        let segment = Segment {
            channel: i,
            unit: 0,
            number,
        };
        match covered {
            true => segments.push_covered(segment),
            false if tracked => segments.push(segment),
            false => {}
        }
        self.track(now, pn, len, lazy, segments);
        if covered {
            self.shield.sent(now, pn);
            self.sooner(self.shield.due());
        }
        Ok(Sent::Datagram(len))
    }

    /// What the budget of the session leaves to channel `i`. An unreliable one can replace
    /// what it holds itself.
    fn available(&self, i: usize) -> usize {
        let mut available = self.tuning.session_queue_bytes;
        for (j, c) in self.channels.iter().enumerate() {
            if j != i || c.cfg.mode == Mode::Reliable {
                available = available.saturating_sub(c.retained());
            }
        }
        available
    }

    /// Primary traffic earns the right to send as many redundant bytes.
    fn credit(&mut self, primary: usize) {
        self.credit = (self.credit + primary + PACKET_CREDIT).min(MAX_CREDIT);
    }

    /// Fill up a packet that will hold `more` bytes besides, to hide how long its messages
    /// are. Returns the bytes added.
    #[inline(always)]
    fn pad(&self, w: &mut Writer<'_>, more: usize) -> usize {
        let (step, end) = (self.tuning.padding, w.at + more);
        if step == 0 || end >= PLAIN_END {
            return 0;
        }
        let len = (end + TAG).next_multiple_of(step).min(PLAIN_END + TAG) - TAG - end;
        w.buf[w.at..w.at + len].fill(F_PING);
        w.at += len;
        len
    }

    /// Write sums over earlier small frames, as far as they are owed and fit next to
    /// `reserved` more bytes. Returns the bytes written.
    fn write_sums(
        &mut self,
        now: Instant,
        w: &mut Writer<'_>,
        reserved: usize,
        alone: bool,
    ) -> usize {
        if self.recovery.silent() {
            return 0;
        }
        let room = w.room().saturating_sub(reserved).min(self.credit);
        let pn = self.sealer.upcoming(now);
        let wrote = self.shield.write(now, pn, alone, room, w);
        self.credit -= wrote;
        self.stats.redundant_bytes += wrote as u64;
        wrote
    }

    /// Whether the usual acknowledgement cannot report everything, so that another one goes
    /// with it.
    fn two_acks(&self) -> bool {
        self.overtaken.is_some() || self.beyond().is_some()
    }
    /// The packets in `late` that are too old for the usual acknowledgement.
    fn beyond(&self) -> Option<(u64, u64)> {
        let reach = 64 * ACK_WORDS as u64;
        self.late
            .filter(|(old, _)| old + reach < self.window.next())
    }
    /// One acknowledgement for what is in `beyond`. Leaves there what it does not reach.
    #[cold]
    fn write_late(&mut self, (mut old, new): (u64, u64), w: &mut Writer<'_>) {
        // Begin above it, with one that is probably known to the peer. It would take the
        // round trip of a late packet for that of the path.
        const AHEAD: u64 = 64 * (ACK_WORDS as u64 - 1);
        self.late = None;
        // A peer may have left out any number of packets before it, and searching takes time.
        old = old.max(self.window.oldest());
        let top = loop {
            match self.window.highest(old + AHEAD) {
                Some(top) if top >= old => break top,
                _ if old + AHEAD >= new => return,
                // Nothing arrived there. Go on, or the same report would leave for ever.
                _ => old += AHEAD + 1,
            }
        };
        if top < new {
            self.late = Some((top + 1, new));
        }
        let (words, len) = self.window.ack_below(top + 1, ACK_WORDS);
        let ack = Ack {
            largest: top as u32,
            short: false,
            delay_us: 0,
            words,
            len,
        };
        ack.write(64, w);
    }

    #[inline(always)]
    fn write_ack(&mut self, now: Instant, w: &mut Writer<'_>) {
        if self.ack_by == Instant::FAR {
            return;
        }
        if let Some((mut ack, since)) = self.overtaken.take() {
            let delay = now.saturating_duration_since(since).as_micros();
            ack.delay_us = u32::try_from(delay).unwrap_or(u32::MAX);
            ack.write(64, w);
        } else if let Some(late) = self.beyond() {
            self.write_late(late, w);
        }
        let next = self.window.next();
        let span = self.reported.span(self.sealer.upcoming(now), next);
        let (words, len) = self
            .window
            .ack(span.div_ceil(64).clamp(1, ACK_WORDS as u64) as usize);
        let delay = now.saturating_duration_since(self.newest_at).as_micros();
        let ack = Ack {
            largest: next.wrapping_sub(1) as u32,
            short: false,
            delay_us: u32::try_from(delay).unwrap_or(u32::MAX),
            words,
            len,
        };
        ack.write(span, w);
        if self.rebuild.on()
            && let Some((newest, mask)) = self.rebuild.report(next)
        {
            w.put(&[F_REBUILT]);
            w.put(&newest.to_be_bytes());
            w.put(&mask.to_be_bytes());
        }
        // Another packet follows if this one could not report all.
        self.late = self.beyond();
        self.ack_by = match self.late {
            None => Instant::FAR,
            Some(_) => now,
        };
        self.unacked = 0;
    }

    /// Protect a packet that `begin` started. Returns its number and length.
    #[inline(always)]
    fn seal(
        &mut self,
        now: Instant,
        out: &mut [u8; MAX_DATAGRAM],
        end: usize,
    ) -> Option<(u64, usize)> {
        let sealed = self.sealer.seal(now, self.remote_cid, out, self.head, end);
        if sealed.is_none() {
            self.closing = Some(0);
        }
        self.last_sent = now;
        self.stats.packets_sent += u64::from(sealed.is_some());
        sealed
    }
    /// Expect an acknowledgement of a packet, later if it asked to be `lazy`.
    #[inline(always)]
    fn track(&mut self, now: Instant, pn: u64, len: usize, lazy: bool, segments: Segments) {
        let first = self.recovery.in_flight() == 0 || !lazy;
        self.recovery.on_sent(now, pn, len, lazy, segments);
        self.stats.packets_tracked += 1;
        self.awaiting.get_or_insert(now);
        // With packets in flight already, an earlier deadline is known.
        if first && let Some(at) = self.recovery.deadline() {
            self.sooner(at);
        }
    }

    /// Something needs attention at `at`, maybe before anything else does.
    fn sooner(&mut self, at: Instant) {
        self.due = self.due.min(at);
    }
    /// Never later than the first real deadline. Being early costs one visit.
    pub fn due(&self) -> Instant {
        self.due
    }
    /// Work out the exact deadline again.
    pub fn refresh_due(&mut self) -> Instant {
        self.due = self.next_timeout();
        self.due
    }
    /// `poll_transmit` may have something to send.
    #[inline]
    pub fn wants_transmit(&self, now: Instant) -> bool {
        self.backlog.any()
            | self.ping
            | (self.ack_by <= now)
            | self.recovery.can_probe()
            | self.closing.is_some()
            | self.path_challenge.is_some()
            | (self.shield.active() && self.shield.due() <= now)
    }

    /// A small message waits, less important data as well, and the first one need not wait for
    /// the window.
    fn overtakes(&self, now: Instant) -> bool {
        self.backlog.first().is_some_and(|i| {
            self.backlog.any_from(self.turns.after(i))
                && self.recovery.can_overtake(now)
                && self.channels[i].small_next()
        })
    }

    /// Produce the next due datagram, or `None` when nothing may leave now.
    pub fn poll_transmit(&mut self, now: Instant, out: &mut [u8; MAX_DATAGRAM]) -> Option<usize> {
        let ack_due = self.ack_by <= now;
        let probe = self.recovery.can_probe();
        if !self.wants_transmit(now) {
            return None;
        }
        if let Some(token) = self.path_challenge.take_if(|_| self.closing.is_none()) {
            return self.path_frame(now, F_PATH_RESPONSE, &token, out);
        }
        let mut w = self.begin(now, out);
        if let Some(code) = self.closing {
            w.put(&[F_CLOSE]);
            w.put(&code.to_be_bytes());
            let end = w.at;
            return self.seal(now, out, end).map(|(_, len)| len);
        }
        let mut segments = Segments::default();
        let (mut eliciting, mut lazy) = (false, false);
        let (mut covered, mut any_small) = (false, false);
        let free = probe || self.recovery.can_send(now);
        let ahead = !free && self.overtakes(now);
        if self.backlog.any() && (free || ahead) {
            let channels = &mut self.channels;
            self.recovery.go_along(now, |s| {
                if channels[s.channel as usize].lost(s.number, s.unit) {
                    self.backlog.mark(s.channel as usize);
                }
            });
            // After silence, use the size that always works. It gets through if the size is
            // the reason, and what arrives tells the reason.
            let cautious = probe && self.fitted > BASE_DATAGRAM;
            if cautious {
                self.channels.iter_mut().for_each(|c| c.fit(BASE_DATAGRAM));
            }
            let mut large = PLAIN_END;
            let size = self.mtu.size();
            if free
                && !cautious
                && (size > BASE_DATAGRAM || self.recovery.window() >= LARGE_AFTER * ORDINARY as u64)
            {
                let share = (self.recovery.window() / LARGE_AFTER) as usize;
                large = size.min(share.max(ORDINARY)) - TAG;
                if !probe && let Some(size) = self.probe_size(now) {
                    return self.probe_path(now, size, out);
                }
            }
            self.write_ack(now, &mut w);
            let mut redundant = 0;
            let capacity = self.recovery.capacity();
            self.shield.begin();
            lazy = true;
            // Ahead of a full window, only the most important ones.
            let end = match self.backlog.first() {
                Some(i) if ahead => self.turns.after(i),
                _ => usize::MAX,
            };
            let mut left = self.backlog;
            // One that is less important has to wait for the window all the same.
            let mut overdue = match ahead {
                true => None,
                false => self.turns.overdue(&left),
            };
            overdue.iter().for_each(|i| left.clear(*i));
            'fill: while let Some(i) = overdue.take().or_else(|| self.turns.next(&mut left)) {
                if i >= end {
                    break;
                }
                let c = &mut self.channels[i];
                // A reliable segment loses nothing by sharing its fate with others.
                w.end = match c.cfg.mode {
                    Mode::Reliable => large,
                    _ => PLAIN_END,
                };
                loop {
                    if segments.full() {
                        break 'fill;
                    }
                    let before = w.at;
                    let allow_parity = self.credit >= redundant + MAX_FRAGMENT;
                    let mut small = false;
                    // A small message that a sum could not take in waits for the next
                    // packet, so that sharing a packet never costs it that protection.
                    let sum_room = match c.cover.wanted() {
                        true => self.shield.room(),
                        false => usize::MAX,
                    };
                    let result = c.next_frame(now, &capacity, allow_parity, |d| {
                        let len = d.header_len(true) + d.payload.len();
                        let fits = len <= w.room()
                            && (!d.small() || len <= sum_room)
                            && (free || d.small());
                        if fits {
                            d.write(&mut w, true);
                            small = d.small();
                        }
                        fits
                    });
                    match result {
                        None => {
                            self.backlog.clear(i);
                            break;
                        }
                        Some(None) => break,
                        Some(Some(frame)) => {
                            self.turns.served(i);
                            eliciting = true;
                            lazy &= small && c.patient;
                            any_small |= small;
                            if frame.redundant {
                                redundant += w.at - before;
                            }
                            let segment = Segment {
                                channel: i as u8,
                                unit: frame.unit,
                                number: frame.number,
                            };
                            // The peer takes every small frame into account, so all go in.
                            if small && self.shield.stage(&w.buf[before..w.at], &c.cover) {
                                covered = true;
                                segments.push_covered(segment);
                            } else {
                                segments.push(segment);
                            }
                        }
                    }
                }
            }
            w.end = PLAIN_END;
            if cautious {
                self.fit();
            }
            if eliciting {
                self.credit -= self.credit.min(redundant);
                self.stats.redundant_bytes += redundant as u64;
                self.pulse.beat(now, any_small);
                lazy &= w.room() > 0 && self.pulse.reveals_loss(self.lossy);
                if lazy {
                    w.put(&[F_LAZY]);
                }
                if self.shield.active() {
                    redundant += self.write_sums(now, &mut w, 0, false);
                }
                self.credit(w.at - redundant);
                self.pad(&mut w, 0);
            }
        } else if ack_due {
            self.write_ack(now, &mut w);
        }
        if !eliciting && self.shield.due() <= now {
            let acks = MAX_ACK * (1 + usize::from(self.two_acks()));
            if self.recovery.can_send(now) && self.write_sums(now, &mut w, acks + 6, true) > 0 {
                self.write_ack(now, &mut w);
                w.put(&[F_LAZY]);
                // A sum is as long as the longest message in it.
                self.pad(&mut w, 0);
                (eliciting, lazy) = (true, true);
            } else {
                self.shield.postpone(now);
            }
        }
        if !eliciting && (probe || self.ping) {
            self.write_ack(now, &mut w);
            w.put(&[F_PING]);
            // A keepalive leaves even if no further packet can be tracked, but then nothing
            // is kept for it. Else a slow or silent path piles them up without bound.
            self.ping = false;
            (eliciting, lazy) = (probe || self.recovery.has_room(), false);
        }
        if eliciting {
            self.ping = false;
        }
        let end = w.at;
        if end == self.head {
            return None;
        }
        let (pn, len) = self.seal(now, out, end)?;
        if eliciting {
            self.track(now, pn, len, lazy, segments);
        }
        if covered {
            self.shield.sent(now, pn);
            self.sooner(self.shield.due());
        }
        Some(len)
    }

    // ---- address changes ----

    /// A packet with one path frame. It is neither tracked nor congestion
    /// controlled: the peer keeps retrying until an acknowledgement arrives.
    pub fn path_frame(
        &mut self,
        now: Instant,
        kind: u8,
        token: &PathToken,
        out: &mut [u8; MAX_DATAGRAM],
    ) -> Option<usize> {
        let mut w = self.begin(now, out);
        w.put(&[kind]);
        w.put(token);
        let end = w.at;
        self.seal(now, out, end).map(|(_, len)| len)
    }
    /// Whether the packet processed last held a path response.
    pub fn has_path_response(&self) -> bool {
        self.path_response.is_some()
    }
    /// The token of a path response in the packet processed last.
    pub fn take_path_response(&mut self) -> Option<PathToken> {
        self.path_response.take()
    }
    /// One past the highest packet number received.
    pub fn received(&self) -> u64 {
        self.window.next()
    }
    /// Since when the peer has owed a reply.
    pub fn awaiting(&self) -> Option<Instant> {
        self.awaiting
    }
    /// The socket never fragments, so larger datagrams may be tried.
    pub fn allow_large(&mut self) {
        self.mtu.allow(self.tuning.max_datagram);
    }
    fn fit(&mut self) {
        self.fitted = self.mtu.size();
        let size = self.fitted;
        self.channels.iter_mut().for_each(|c| c.fit(size));
    }
    /// Return to the size that always works and look again, later if there was `trouble`.
    fn shrink(&mut self, now: Instant, trouble: bool) {
        self.mtu.restart(now, trouble);
        self.recovery.larger = Default::default();
        self.fit();
    }
    /// Only bulk data gains from larger datagrams.
    fn probe_size(&mut self, now: Instant) -> Option<usize> {
        let rtt = self.recovery.rtt()?;
        let size = self.mtu.next(now, rtt, self.last_received)?;
        let bulk = |c: &Channel| c.cfg.mode == Mode::Reliable && c.waiting_to_send();
        self.channels.iter().any(bulk).then_some(size)
    }
    /// Send a packet of `size` bytes, padded with PING frames. Its loss is expected and
    /// must not look like congestion, so it is not tracked.
    fn probe_path(
        &mut self,
        now: Instant,
        size: usize,
        out: &mut [u8; MAX_DATAGRAM],
    ) -> Option<usize> {
        let head = self.begin(now, out).at;
        let end = size - TAG;
        out[head..end].fill(F_PING);
        let (pn, len) = self.seal(now, out, end)?;
        self.mtu.sent(now, pn, size);
        Some(len)
    }
    /// Continue on another path: resend what was in flight, and tell the peer at
    /// once what arrived, since earlier acknowledgements may be lost too.
    pub fn path_changed(&mut self, now: Instant, new_network: bool) {
        self.start_over(now, new_network, false);
    }
    fn start_over(&mut self, now: Instant, new_network: bool, trouble: bool) {
        self.shrink(now, trouble);
        let channels = &mut self.channels;
        self.recovery.on_path_change(now, new_network, |s| {
            channels[s.channel as usize].lost(s.number, s.unit);
        });
        if new_network {
            // Redundancy chosen for the old path says nothing about this one.
            self.shield.clear();
            self.path = Path::default();
            self.adapt();
        }
        for (i, c) in self.channels.iter().enumerate() {
            if c.waiting_to_send() {
                self.backlog.mark(i);
            }
        }
        if self.window.next() > 0 {
            self.ack_by = now;
        }
        self.ping = true;
    }
    pub fn count_migration(&mut self) {
        self.stats.migrations += 1;
    }

    // ---- receiving ----

    /// Authenticate a packet. No state changes unless this succeeds.
    #[inline(always)]
    pub fn open<'a>(&mut self, now: Instant, packet: &'a mut [u8]) -> Option<&'a [u8]> {
        let next = self.window.next();
        let (pn, head) = match *packet.first()? {
            PKT_DATA_SHORT => {
                let low = packet.get(5..SHORT_HEADER)?.try_into().ok()?;
                (expand_short(u16::from_be_bytes(low), next)?, SHORT_HEADER)
            }
            _ => {
                let low = packet.get(5..HEADER)?.try_into().ok()?;
                (expand(u32::from_be_bytes(low), next)?, HEADER)
            }
        };
        if !self.window.fresh(pn) {
            self.stats.replayed += 1;
            return None;
        }
        let Some(plain) = self.opener.open(now, pn, packet, head) else {
            self.stats.forged += 1;
            return None;
        };
        if pn - next.min(pn) >= 64 && next > 0 && self.ack_by != Instant::FAR {
            let (words, len) = self.window.ack(ACK_WORDS);
            let ack = Ack {
                largest: (next - 1) as u32,
                short: false,
                delay_us: 0,
                words,
                len,
            };
            self.overtaken = Some((ack, self.newest_at));
        }
        self.window.commit(pn);
        self.newest = pn;
        self.reported.received(pn);
        if let Some(at) = self.opener.expiry() {
            self.sooner(at);
        }
        self.last_received = now;
        self.awaiting = None;
        self.stats.packets_received += 1;
        if pn >= next {
            self.newest_at = now;
        } else {
            let (old, new) = self.late.unwrap_or((pn, pn));
            self.late = Some((old.min(pn), new.max(pn)));
        }
        // Report gaps and reordering at once so the sender can repair quickly.
        self.hurry = pn != next;
        Some(plain)
    }

    /// Act on the frames of an authenticated packet.
    #[inline(always)]
    pub fn process(
        &mut self,
        now: Instant,
        plain: &[u8],
        mut deliver: impl FnMut(u8, &[u8]),
    ) -> Result<(), Fatal> {
        const BROKEN: Fatal = Fatal(CloseReason::Protocol);
        let mut r = Reader(plain);
        let (mut eliciting, mut lazy, mut data) = (false, false, false);
        let mut sums = 0;
        while !r.0.is_empty() {
            let rest = r.0;
            match read_frame(&mut r).ok_or(BROKEN)? {
                Frame::Ping => eliciting = true,
                Frame::Lazy => (eliciting, lazy) = (true, true),
                Frame::PathChallenge(token) => self.path_challenge = Some(token),
                Frame::PathResponse(token) => self.path_response = Some(token),
                Frame::Close(code) => return Err(Fatal(CloseReason::Peer(code))),
                Frame::Ack(ack) => {
                    self.on_ack(now, ack).map_err(|_| BROKEN)?;
                }
                Frame::Rebuilt(newest, mask) => {
                    self.on_rebuilt(newest, mask).ok_or(BROKEN)?;
                }
                Frame::Repair(sum) => {
                    // Solving them takes time, so a packet may not hold many.
                    sums += 1;
                    if sums > crate::shield::MOST {
                        return Err(BROKEN);
                    }
                    eliciting = true;
                    self.on_sum(&sum, &mut deliver)?;
                }
                Frame::Data(d) => {
                    (eliciting, data) = (true, true);
                    let i = self.lookup[d.channel as usize] as usize;
                    let c = self.channels.get_mut(i).ok_or(BROKEN)?;
                    c.receive(&d, |m| deliver(d.channel, m))
                        .map_err(|_| BROKEN)?;
                    if self.rebuild.on() && d.small() {
                        let frame = &rest[..rest.len() - r.0.len()];
                        if self.small.len() + frame.len() <= MAX_COVERED {
                            self.small.extend_from_slice(frame);
                        }
                    }
                }
            }
        }
        if !self.small.is_empty() {
            self.learn(&mut deliver)?;
        }
        if eliciting {
            if data {
                self.pulse.heard_at = now;
            }
            // A larger datagram counts as several, or a sender would wait for the timer.
            self.unacked += 1 + (plain.len() / ORDINARY) as u32;
            let by = if self.hurry || self.unacked >= ACK_EVERY {
                now
            } else {
                now + if lazy { LAZY_ACK_DELAY } else { MAX_ACK_DELAY }
            };
            self.ack_by = self.ack_by.min(by);
            self.sooner(by);
        }
        Ok(())
    }
    /// The packet processed last held small frames, which may complete earlier sums.
    #[cold]
    fn learn(&mut self, deliver: &mut impl FnMut(u8, &[u8])) -> Result<(), Fatal> {
        let Self {
            rebuild,
            channels,
            lookup,
            ..
        } = self;
        let mut result = Ok(());
        rebuild.arrived(self.newest, &self.small, |frames| {
            let replayed = replay(channels, lookup, frames, deliver);
            result = std::mem::replace(&mut result, Ok(())).and(replayed);
        });
        self.small.clear();
        result
    }
    #[cold]
    fn on_sum(
        &mut self,
        sum: &Repair<'_>,
        deliver: &mut impl FnMut(u8, &[u8]),
    ) -> Result<(), Fatal> {
        let Self {
            rebuild,
            channels,
            lookup,
            window,
            ..
        } = self;
        let mut result = Ok(());
        let missing = |pn| window.fresh(pn);
        let sound = rebuild.sum(self.newest, sum, missing, |frames| {
            let replayed = replay(channels, lookup, frames, deliver);
            result = std::mem::replace(&mut result, Ok(())).and(replayed);
        });
        match sound {
            true => result,
            false => Err(Fatal(CloseReason::Protocol)),
        }
    }

    #[inline(always)]
    fn on_ack(&mut self, now: Instant, mut ack: Ack) -> Result<(), crate::recovery::BogusAck> {
        if ack.short && (self.outdated() || self.ambiguous(ack.largest as u16)) {
            return Ok(());
        }
        if ack.short {
            let largest = self.sealer.sent(ack.largest as u16);
            ack.largest = largest.ok_or(crate::recovery::BogusAck)? as u32;
        }
        let ack = &ack;
        let next = self.sealer.next_pn();
        let changed = self.sealer.changed();
        if u64::from(ack.largest) >= changed
            && (changed > self.settled.0 || self.newest < self.settled.1)
        {
            self.settled = (changed, self.newest);
        }
        let channels = &mut self.channels;
        self.recovery.on_ack(now, next, ack, |s, fate| {
            let c = &mut channels[s.channel as usize];
            let ready = match fate {
                Fate::Acked => c.acked(s.number, s.unit),
                Fate::Lost => c.lost(s.number, s.unit),
            };
            if ready {
                self.backlog.mark(s.channel as usize);
            }
        })?;
        self.reported.confirmed(ack);
        self.mtu.on_ack(ack);
        if self.shield.active() {
            self.shield.acked(ack);
        }
        let size = self.mtu.size();
        if size != self.fitted {
            self.fit();
        } else if size > BASE_DATAGRAM && self.recovery.larger.certain() {
            // Its losses were not congestion, and what was learned from them is wrong. It is
            // most likely another path anyway.
            self.start_over(now, true, true);
        }
        let moved = self.recovery.changed_path(now);
        if moved.is_some() || (self.lossy && self.pulse.changed()) {
            self.path = moved.unwrap_or(self.path);
            self.adapt();
        }
        if let Some(at) = self.recovery.deadline() {
            self.sooner(at);
        }
        Ok(())
    }
    /// Many packets overtook the one being processed. Between two packets of the peer at most
    /// a full window of ours is new to it, so in a more recent one 16 bits cannot be taken for
    /// a packet sent since. What an outdated one reports is repeated in later ones.
    fn outdated(&self) -> bool {
        const OVERTAKEN: u64 = 32;
        const _: () = assert!((OVERTAKEN + 1) * (MAX_TRACKED as u64) < 1 << 16);
        self.window.next() - self.newest > OVERTAKEN
    }
    /// Right after a change of keys 16 bits may name a packet from either side of it. Then
    /// say nothing: a later report will.
    fn ambiguous(&self, low: u16) -> bool {
        // Once the peer has reported something from after it, it never goes back.
        if self.settled.0 == self.sealer.changed() && self.newest >= self.settled.1 {
            return false;
        }
        // A late packet may report less than has been reported since.
        let late = self.window.next() > self.newest + 1;
        let known = self.recovery.largest_acked().filter(|_| !late);
        self.sealer.ambiguous(low, known.unwrap_or(0))
    }
    /// Plan repairs for the path and the rhythm of sending.
    fn adapt(&mut self) {
        self.lossy = !self.path.is_clean();
        self.pulse.planned = self.pulse.small.interval;
        let (interval, between) = (self.pulse.small.interval, self.pulse.all.interval);
        let stride = interval.as_secs_f64() / between.as_secs_f64().max(1e-6);
        let (path, thinned) = (&self.path, self.path.thinned(stride));
        // With other packets in between there is a choice of when to send a sum.
        let few = between * 3 < interval * 2;
        let mut rate = 1.0f32;
        for c in &mut self.channels {
            c.adapt(path, &thinned, interval, few);
            rate = rate.max(c.cover.rate);
        }
        let apart = few.then(|| {
            let share = interval / (2.0 * rate).ceil() as u32;
            share.min(path.burst).max(Duration::from_millis(1))
        });
        self.shield.adapt(path.gap(), apart);
        self.sooner(self.shield.due());
    }
    /// The peer rebuilt small frames of lost packets, so they need no retransmission.
    #[cold]
    fn on_rebuilt(&mut self, newest: u16, mask: u16) -> Option<()> {
        if self.outdated() || self.ambiguous(newest) {
            return Some(());
        }
        let newest = self.sealer.sent(newest)?;
        let channels = &mut self.channels;
        for i in (0..16).filter(|i| mask >> i & 1 == 1) {
            let pn = newest.checked_sub(i)?;
            self.recovery.rebuilt(pn, |s| {
                if channels[s.channel as usize].acked(s.number, s.unit) {
                    self.backlog.mark(s.channel as usize);
                }
            });
            self.shield.rebuilt(pn);
        }
        Some(())
    }

    // ---- timers ----

    pub fn next_timeout(&self) -> Instant {
        let mut at = self.last_received + self.tuning.idle;
        let mut consider = |t: Option<Instant>| {
            if let Some(t) = t {
                at = at.min(t);
            }
        };
        consider(Some(self.ack_by));
        consider(self.recovery.deadline());
        consider(self.opener.expiry());
        consider(Some(self.shield.due()));
        consider(self.tuning.keepalive.map(|k| self.last_sent + k));
        if self.backlog.any() {
            consider(self.recovery.pacing_deadline());
        }
        at
    }

    pub fn on_timeout(&mut self, now: Instant) -> Result<(), Fatal> {
        if now.saturating_duration_since(self.last_received) >= self.tuning.idle {
            return Err(Fatal(CloseReason::Idle));
        }
        self.opener.expire(now);
        let silent = |t: Instant| now.saturating_duration_since(t) >= SILENCE;
        if self.mtu.size() > BASE_DATAGRAM && self.awaiting.is_some_and(silent) {
            // Not a verdict on size, so look again as soon as anything is heard.
            self.shrink(now, false);
        }
        let channels = &mut self.channels;
        self.recovery.on_timeout(now, |s| {
            if channels[s.channel as usize].lost(s.number, s.unit) {
                self.backlog.mark(s.channel as usize);
            }
        });
        if self
            .tuning
            .keepalive
            .is_some_and(|k| now.saturating_duration_since(self.last_sent) >= k)
        {
            self.ping = true;
        }
        Ok(())
    }
}

#[cfg(test)]
impl Connection {
    /// Seal any plaintext as the next packet, as a peer with the keys but no manners could.
    pub fn forge(&mut self, now: Instant, plain: &[u8], out: &mut [u8; MAX_DATAGRAM]) -> usize {
        let mut w = self.begin(now, out);
        w.end = MAX_DATAGRAM - TAG;
        let n = plain.len().min(w.room());
        w.put(&plain[..n]);
        let end = w.at;
        self.seal(now, out, end).expect("numbers left").1
    }
    pub fn remote_cid(&self) -> u32 {
        self.remote_cid
    }
    /// The number of the message that a channel is waiting for.
    pub fn expects(&self, channel: u8) -> u64 {
        let i = self.lookup[channel as usize] as usize;
        self.channels.get(i).map_or(0, Channel::expects)
    }
    /// Panics if the books do not add up or a bound does not hold.
    pub fn check(&self) {
        self.channels.iter().for_each(Channel::check);
        let retained: usize = self.channels.iter().map(Channel::retained).sum();
        assert!(
            retained <= self.tuning.session_queue_bytes,
            "session budget: {retained}"
        );
        self.recovery.check();
        self.shield.check();
        self.rebuild.check();
        assert!(self.small.len() <= MAX_COVERED && self.credit <= MAX_CREDIT);
    }
    /// Act on frames as if an authentic packet `pn` had brought them.
    pub fn pretend(&mut self, now: Instant, pn: u64, plain: &[u8]) -> Result<(), Fatal> {
        self.window.commit(pn);
        self.newest = pn;
        self.process(now, plain, |_, _| {})
    }
}

#[cfg(test)]
mod change_of_keys {
    use super::*;
    use crate::sim::net::*;

    #[test]
    fn a_session_goes_on_after_a_change_of_keys_that_was_refused() {
        let mut net = Net::new(&[ChannelConfig::reliable(1)], Link::clean(20 * MS), 1);
        net.run_for(Duration::from_secs(1));
        let mut sent = 0;
        let mut send = |net: &mut Net, change: bool| {
            if change {
                net.conn(0).sealer.wear_out();
            }
            assert!(net.send(0, 1, &numbered(sent, 4)));
            sent += 1;
        };
        // One more at once than is allowed, which no honest peer does.
        for _ in 0..65 {
            send(&mut net, true);
        }
        // It sends more under the last keys, the first of it too early as well.
        for _ in 0..10 {
            send(&mut net, false);
            net.run_for(5 * MS);
        }
        net.run_for(Duration::from_secs(2));
        assert!(net.conn(1).stats().forged > 0, "nothing was refused");
        let numbers: Vec<_> = net.inbox[1].iter().map(|m| m.number).collect();
        assert_eq!(numbers, (0..75).collect::<Vec<_>>());
        // And back.
        assert!(net.send(1, 1, &numbered(0, 4)));
        net.run_for(Duration::from_secs(1));
        assert_eq!(net.inbox[0].len(), 1);
    }

    #[test]
    fn a_report_does_not_search_what_the_window_has_forgotten() {
        let mut net = Net::new(&[ChannelConfig::reliable(1)], Link::clean(20 * MS), 1);
        net.run_for(Duration::from_secs(1));
        let now = net.now;
        let c = net.conn(0);
        let last = 1 << 50;
        for pn in [last, last - 500, last - 570] {
            c.window.commit(pn);
        }
        // To search all of it would take days.
        c.late = Some((0, last - 500));
        c.ack_by = now;
        let mut buf = [0; MAX_DATAGRAM];
        let mut w = Writer {
            buf: &mut buf,
            at: 0,
            end: MAX_DATAGRAM,
        };
        c.write_ack(now, &mut w);
        let len = w.at;
        let mut r = Reader(&buf[..len]);
        let Some(Frame::Ack(ack)) = read_frame(&mut r) else {
            panic!()
        };
        assert!(ack.covers(last - 500) && ack.covers(last - 570));
        assert!(c.late.is_none());
    }

    #[test]
    fn late_packets_with_a_wide_gap_between_them_are_reported_once() {
        let mut net = Net::new(&[ChannelConfig::reliable(1)], Link::clean(20 * MS), 1);
        net.run_for(Duration::from_secs(1));
        let now = net.now;
        let c = net.conn(0);
        let first = c.window.next();
        // Of 900 packets these arrived, the first two of them last.
        for pn in [first + 900, first + 10, first + 500] {
            c.window.commit(pn);
        }
        c.late = Some((first + 10, first + 500));
        c.ack_by = now;
        let (mut packets, mut reported) = (0, Vec::new());
        while c.ack_by != Instant::FAR {
            packets += 1;
            assert!(packets < 5, "acknowledgements without end");
            let mut buf = [0; MAX_DATAGRAM];
            let mut w = Writer {
                buf: &mut buf,
                at: 0,
                end: MAX_DATAGRAM,
            };
            c.write_ack(now, &mut w);
            let len = w.at;
            let mut r = Reader(&buf[..len]);
            while let Some(Frame::Ack(ack)) = read_frame(&mut r) {
                reported.extend((first..=first + 900).filter(|pn| ack.covers(*pn)));
            }
        }
        for pn in [first + 10, first + 500, first + 900] {
            assert!(reported.contains(&pn), "{} is missing", pn - first);
        }
    }

    #[test]
    fn overtaken_reports_count_again_soon_after_a_change_of_keys() {
        let mut net = Net::new(&[ChannelConfig::reliable(1)], Link::clean(20 * MS), 1);
        // Keys change every 120 s. From the second time on, all 16 bits name an older packet.
        for i in 0..250 {
            assert!(net.send(0, 1, &numbered(i, 4)));
            net.run_for(Duration::from_secs(1));
        }
        let c = net.conn(0);
        let acked = c.recovery.largest_acked().unwrap();
        assert!(acked >= 2 << 20, "{acked}");
        // One packet overtook this one.
        c.newest = c.window.next() - 2;
        assert!(!c.ambiguous(acked as u16));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sim::net::Rng;
    use std::collections::HashSet;

    #[test]
    fn acknowledgements_shrink_but_never_hide_a_packet() {
        let mut rng = Rng(3);
        let (mut window, mut reported) = (<Window>::default(), Reported::default());
        // What arrived, what the peer knows of it, and acknowledgements under way.
        let (mut got, mut known) = (HashSet::new(), HashSet::<u64>::new());
        let mut flying = vec![];
        let (mut small, mut short, mut full) = (0, 0, 0);
        for pn in 0..20_000u64 {
            let late = pn.saturating_sub(rng.next() % 40);
            for (n, chance) in [(pn, 80.0), (late, 3.0)] {
                if window.fresh(n) && rng.chance(chance) {
                    window.commit(n);
                    reported.received(n);
                    got.insert(n);
                }
            }
            let next = window.next();
            if next == 0 {
                continue;
            }
            let span = reported.span(pn, next);
            let (words, len) = window.ack(span.div_ceil(64).clamp(1, ACK_WORDS as u64) as usize);
            let mut buf = [0; MAX_DATAGRAM];
            let mut w = Writer {
                buf: &mut buf,
                at: 0,
                end: MAX_DATAGRAM,
            };
            let ack = Ack {
                largest: (next - 1) as u32,
                short: false,
                delay_us: 0,
                words,
                len,
            };
            ack.write(span, &mut w);
            let end = w.at;
            small += u64::from(end <= 6);
            let Some(Frame::Ack(ack)) = read_frame(&mut Reader(&buf[..end])) else {
                panic!("not an acknowledgement");
            };
            let (words, len) = (ack.words, ack.len);
            short += u64::from(len == 1);
            full += u64::from(len == ACK_WORDS);
            let told: Vec<u64> = (0..64 * len as u64)
                .filter(|i| words[*i as usize / 64] >> (i % 64) & 1 == 1)
                .map(|i| next - 1 - i)
                .collect();
            let reach = 64 * ACK_WORDS as u64;
            for n in got.iter().filter(|n| **n + reach >= next) {
                assert!(told.contains(n) || known.contains(n), "{n} at {next}");
            }
            flying.push((pn, told));
            // The peer hears of a third of our packets, some round trips later, and
            // of none for a while now and then.
            if pn % 2000 > 300 && rng.chance(33.0) {
                let (own, _) = flying[rng.next() as usize % flying.len()];
                let heard = flying
                    .iter()
                    .filter(|(n, _)| (own.saturating_sub(63)..=own).contains(n));
                known.extend(heard.flat_map(|(_, told)| told));
                reported.confirmed(&Ack {
                    largest: own as u32,
                    short: false,
                    delay_us: 0,
                    words: [u64::MAX, 0, 0, 0],
                    len: 1,
                });
                flying.retain(|(n, _)| n + 50 > pn);
            }
            got.retain(|n| n + 300 > next);
        }
        assert!(
            small > 500 && short > 5000 && full > 500,
            "{small} {short} {full}"
        );
    }

    #[test]
    fn queued_messages_share_datagrams_but_never_outgrow_their_sum() {
        let now = Instant::now();
        let keys = Keys {
            send: Default::default(),
            recv: Default::default(),
            transcript: vec![0; 32],
            remote_cid: 1,
        };
        let tuning = Tuning {
            padding: 0,
            idle: Duration::from_secs(10),
            keepalive: None,
            max_datagram: BASE_DATAGRAM,
            session_queue_bytes: usize::MAX,
        };
        let datagrams = |covered: bool| {
            let channels = [ChannelConfig::unordered(1)];
            let mut c = Connection::new(now, &keys, &channels, tuning.clone(), 1);
            if covered {
                c.channels[0].cover.prompts = 1;
            }
            let mut out = [0; MAX_DATAGRAM];
            for _ in 0..10 {
                let sent = c.send(now, 1, &[7; 100], true, &mut out, |_| {});
                assert_eq!(sent, Ok(Sent::Queued));
            }
            std::iter::from_fn(|| c.poll_transmit(now, &mut out)).count()
        };
        // Ten messages of 100 bytes fit one datagram, six of them one sum.
        assert_eq!(datagrams(false), 1);
        assert_eq!(datagrams(true), 2);
    }
}

#[cfg(test)]
mod replan {
    use super::*;
    use crate::sim::net::*;

    /// Plans change with what is learned about the path, and may move the next sum earlier.
    /// The endpoint has to wake for it.
    #[test]
    fn a_sum_planned_anew_is_not_slept_through() {
        let link = Link {
            loss: Loss::Random(30.0),
            ..Link::clean(20 * MS)
        };
        let channels = [ChannelConfig::unordered(1), ChannelConfig::unordered(2)];
        let mut net = Net::new(&channels, link, 2);
        for i in 0..4000 {
            if i % 20 == 0 {
                net.send(0, 1, &numbered(i, 40));
            }
            // Full packets leave no room for sums, so those stay owed.
            if i % 6 == 0 {
                net.send(0, 2, &numbered(i, MAX_FRAGMENT));
            }
            net.run_for(MS / 2);
            // The endpoint goes to sleep on a plan without spacing, and the next one, as an
            // acknowledgement brings it, has one.
            let c = net.conn(0);
            let remembered = c.due();
            c.shield.adapt(c.path.gap(), None);
            c.refresh_due();
            c.adapt();
            assert!(c.due() <= c.next_timeout(), "after {i} steps");
            c.sooner(remembered);
        }
    }
}
