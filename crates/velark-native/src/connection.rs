//! One established session: packet assembly, acknowledgements and timers.
use crate::time::{Duration, Instant};
use crate::{
    channel::{Channel, ChannelConfig, Mode},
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
/// What fits an Ethernet path. Every reliable segment fits a datagram of this size.
const ORDINARY: usize = 1452;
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

/// What happened to a message passed to `send`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Sent {
    /// A datagram of this length was written and should be transmitted now.
    Datagram(usize),
    /// Queued. Call `poll_transmit` until it returns `None`.
    Queued,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SendError {
    /// No such session, or its handshake is unfinished.
    NotConnected,
    UnknownChannel,
    TooLarge,
    /// The reliable queue is full. Retry after acknowledgements arrive.
    Full,
}
impl std::fmt::Display for SendError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::NotConnected => "session is not established",
            Self::UnknownChannel => "channel is not configured",
            Self::TooLarge => "message exceeds the channel limit",
            Self::Full => "reliable queue is full",
        })
    }
}
impl std::error::Error for SendError {}

/// Counters for one session.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct Stats {
    pub packets_sent: u64,
    pub packets_received: u64,
    /// Packets that failed authentication.
    pub forged: u64,
    /// Duplicates and packets older than the replay window.
    pub replayed: u64,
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
    pub smoothed_rtt: Option<std::time::Duration>,
    pub congestion_window: u64,
    pub bytes_in_flight: u64,
    /// Times the peer proved a new address.
    pub migrations: u64,
}

#[derive(Clone, Debug)]
pub(crate) struct Tuning {
    pub idle: Duration,
    pub keepalive: Option<Duration>,
    /// Largest datagram to try, once `Connection::allow_large` says so.
    pub max_datagram: usize,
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

pub(crate) struct Connection {
    remote_cid: u32,
    sealer: Sealer,
    opener: Opener,
    window: Window,
    pub recovery: Recovery,
    pub tuning: Tuning,

    /// Sorted by priority. `lookup` maps channel ids to indices.
    channels: Vec<Channel>,
    lookup: [u8; 256],
    /// Some channel may have a frame to send. Conservative, never falsely clear.
    backlog: bool,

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
        let mut lookup = [NO_CHANNEL; 256];
        for (i, c) in channels.iter().enumerate() {
            lookup[c.cfg.id as usize] = i as u8;
        }
        let mut this = Self {
            remote_cid: keys.remote_cid,
            sealer: Sealer::new(&keys.send, &keys.transcript, now),
            opener: Opener::new(&keys.recv, &keys.transcript),
            window: Window::default(),
            recovery: Recovery::new(now),
            tuning,
            channels,
            lookup,
            backlog: false,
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
            smoothed_rtt: self.recovery.rtt().map(Into::into),
            congestion_window: self.recovery.window(),
            bytes_in_flight: self.recovery.in_flight(),
            ..self.stats
        }
    }
    /// Queue a message that has not been sent yet. Its channel must exist.
    pub fn queue(&mut self, now: Instant, channel: u8, payload: &[u8]) {
        let i = self.lookup[channel as usize] as usize;
        if let Some(c) = self.channels.get_mut(i) {
            self.backlog |= c.enqueue(now, payload);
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

    /// Send with no queueing when nothing stands in the way, else queue.
    #[inline]
    pub fn send(
        &mut self,
        now: Instant,
        channel: u8,
        payload: &[u8],
        out: &mut [u8; MAX_DATAGRAM],
        emit: impl FnOnce(&[u8]),
    ) -> Result<Sent, SendError> {
        if self.closing() {
            return Err(SendError::NotConnected);
        }
        let i = self.lookup[channel as usize];
        let c = self
            .channels
            .get_mut(i as usize)
            .ok_or(SendError::UnknownChannel)?;
        if payload.len() > c.cfg.max_message {
            return Err(SendError::TooLarge);
        }
        let direct = !self.backlog
            && payload.len() <= MAX_FRAGMENT
            && c.idle()
            && self.recovery.can_send(now);
        if !direct {
            if !c.enqueue(now, payload) {
                return Err(SendError::Full);
            }
            self.backlog = true;
            return Ok(Sent::Queued);
        }
        let number = c.next_number(payload.len()).ok_or(SendError::Full)?;
        let tracked = c.cfg.repair || c.cfg.mode == Mode::Reliable;
        let frame = Data {
            mode: c.cfg.mode as u8,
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

    /// Primary traffic earns the right to send as many redundant bytes.
    fn credit(&mut self, primary: usize) {
        self.credit = (self.credit + primary + PACKET_CREDIT).min(MAX_CREDIT);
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

    #[inline(always)]
    fn write_ack(&mut self, now: Instant, w: &mut Writer<'_>) {
        if self.ack_by == Instant::FAR {
            return;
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
        self.ack_by = Instant::FAR;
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
        self.backlog
            | self.ping
            | (self.ack_by <= now)
            | self.recovery.can_probe()
            | self.closing.is_some()
            | self.path_challenge.is_some()
            | (self.shield.active() && self.shield.due() <= now)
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
        if self.backlog && (probe || self.recovery.can_send(now)) {
            // After silence, use the size that always works. It gets through if the size is
            // the reason, and what arrives tells the reason.
            let cautious = probe && self.fitted > BASE_DATAGRAM;
            if cautious {
                self.channels.iter_mut().for_each(|c| c.fit(BASE_DATAGRAM));
            }
            let mut large = PLAIN_END;
            let size = self.mtu.size();
            if !cautious
                && (size > BASE_DATAGRAM || self.recovery.window() >= LARGE_AFTER * ORDINARY as u64)
            {
                let share = (self.recovery.window() / LARGE_AFTER) as usize;
                large = size.min(share.max(ORDINARY)) - TAG;
                if !probe && let Some(size) = self.probe_size(now) {
                    return self.probe_path(now, size, out);
                }
            }
            self.write_ack(now, &mut w);
            let mut left = false;
            let mut redundant = 0;
            let capacity = self.recovery.capacity();
            self.shield.begin();
            lazy = true;
            'fill: for (i, c) in self.channels.iter_mut().enumerate() {
                // A reliable segment loses nothing by sharing its fate with others.
                w.end = match c.cfg.mode {
                    Mode::Reliable => large,
                    _ => PLAIN_END,
                };
                loop {
                    if segments.full() {
                        left = true;
                        break 'fill;
                    }
                    let before = w.at;
                    let allow_parity = self.credit >= redundant + MAX_FRAGMENT;
                    let mut small = false;
                    let result = c.next_frame(now, &capacity, allow_parity, |d| {
                        let fits = d.header_len(true) + d.payload.len() <= w.room();
                        if fits {
                            d.write(&mut w, true);
                            small = d.small();
                        }
                        fits
                    });
                    match result {
                        None => break,
                        Some(None) => {
                            left = true;
                            break;
                        }
                        Some(Some(frame)) => {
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
            self.backlog = left;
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
            }
        } else if ack_due {
            self.write_ack(now, &mut w);
        }
        if !eliciting && self.shield.due() <= now {
            if self.recovery.can_send(now) && self.write_sums(now, &mut w, MAX_ACK + 6, true) > 0 {
                self.write_ack(now, &mut w);
                w.put(&[F_LAZY]);
                (eliciting, lazy) = (true, true);
            } else {
                self.shield.postpone(now);
            }
        }
        if !eliciting && (probe || self.ping) {
            self.write_ack(now, &mut w);
            w.put(&[F_PING]);
            (eliciting, lazy) = (true, false);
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
        self.backlog |= self.channels.iter().any(|c| c.waiting_to_send());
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
            self.unacked += 1;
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
        if ack.short && self.outdated() {
            return Ok(());
        }
        if ack.short {
            let largest = self.sealer.sent(ack.largest as u16);
            ack.largest = largest.ok_or(crate::recovery::BogusAck)? as u32;
        }
        let ack = &ack;
        let next = self.sealer.next_pn();
        let channels = &mut self.channels;
        let mut ready = false;
        self.recovery.on_ack(now, next, ack, |s, fate| {
            let c = &mut channels[s.channel as usize];
            ready |= match fate {
                Fate::Acked => c.acked(s.number, s.unit),
                Fate::Lost => c.lost(s.number, s.unit),
            };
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
        // Either may have unblocked a reliable channel.
        self.backlog |= ready;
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
    }
    /// The peer rebuilt small frames of lost packets, so they need no retransmission.
    #[cold]
    fn on_rebuilt(&mut self, newest: u16, mask: u16) -> Option<()> {
        if self.outdated() {
            return Some(());
        }
        let newest = self.sealer.sent(newest)?;
        let channels = &mut self.channels;
        for i in (0..16).filter(|i| mask >> i & 1 == 1) {
            let pn = newest.checked_sub(i)?;
            self.recovery.rebuilt(pn, |s| {
                self.backlog |= channels[s.channel as usize].acked(s.number, s.unit);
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
        if self.backlog {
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
        let mut any = false;
        self.recovery.on_timeout(now, |s| {
            any |= channels[s.channel as usize].lost(s.number, s.unit);
        });
        self.backlog |= any;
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
    /// Act on frames as if an authentic packet `pn` had brought them.
    pub fn pretend(&mut self, now: Instant, pn: u64, plain: &[u8]) -> Result<(), Fatal> {
        self.window.commit(pn);
        self.newest = pn;
        self.process(now, plain, |_, _| {})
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
        let (mut window, mut reported) = (Window::default(), Reported::default());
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
}
