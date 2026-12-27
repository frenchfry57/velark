//! The engine's socket with its events in a queue. Handing them over one by one needs no
//! callback, which many languages only have at a price.
use crate::{Failure, Outcome, RawEvent, constants::*};
use std::{
    collections::VecDeque,
    io,
    net::SocketAddr,
    time::{Duration, Instant},
};
use velark_native::{CloseReason, Config, ConnId, Event, PublicKey, ResumeToken, SendError, net};

/// Datagrams without an event that one call without waiting takes at most, so that it ends
/// even under a flood.
const MOST_PER_CALL: usize = 256;
/// Buffers of handed over messages to use again, and the largest one worth keeping.
const SPARE: usize = 64;
const SPARE_BYTES: usize = 16 * 1024;

enum What {
    Connected(PublicKey),
    Message(u8, Vec<u8>),
    Closed(CloseReason),
}

#[derive(Default)]
struct Queue {
    waiting: VecDeque<(ConnId, What)>,
    spare: Vec<Vec<u8>>,
}
impl Queue {
    fn push(&mut self, event: Event<'_>) {
        self.waiting.push_back(match event {
            Event::Connected { conn, peer } => (conn, What::Connected(peer)),
            Event::Closed { conn, reason } => (conn, What::Closed(reason)),
            Event::Message {
                conn,
                channel,
                payload,
            } => {
                let mut data = self.spare.pop().unwrap_or_default();
                data.extend_from_slice(payload);
                (conn, What::Message(channel, data))
            }
        });
    }
    fn reuse(&mut self, mut data: Vec<u8>) {
        if self.spare.len() < SPARE && data.capacity() <= SPARE_BYTES {
            data.clear();
            self.spare.push(data);
        }
    }
}

/// `velark_socket`
pub struct Socket {
    inner: net::Socket,
    queue: Queue,
    /// What the caller may still be reading.
    lent: Vec<u8>,
}
impl Socket {
    fn new(inner: net::Socket) -> Self {
        Self {
            inner,
            queue: Queue::default(),
            lent: vec![],
        }
    }
    pub(crate) fn listen(local: SocketAddr, config: Config) -> Outcome<Self> {
        let inner = net::Socket::listen(local, config).map_err(|e| failure(&e))?;
        Ok(Self::new(inner))
    }
    pub(crate) fn dial(
        local: SocketAddr,
        remote: SocketAddr,
        key: PublicKey,
        config: Config,
    ) -> Outcome<(Self, u32)> {
        let dialed = net::Socket::dial(local, remote, key, config);
        let (inner, id) = dialed.map_err(|e| failure(&e))?;
        Ok((Self::new(inner), id.into()))
    }
    pub(crate) fn dial_early(
        local: SocketAddr,
        remote: SocketAddr,
        key: PublicKey,
        config: Config,
        token: Option<ResumeToken>,
        message: Option<(u8, &[u8])>,
    ) -> Outcome<(Self, u32)> {
        let dialed = net::Socket::dial_early(local, remote, key, config, token, message);
        let (inner, id) = dialed.map_err(|e| failure(&e))?;
        Ok((Self::new(inner), id.into()))
    }
    pub(crate) fn resume_token(&mut self, session: u32) -> Outcome<ResumeToken> {
        let token = self.inner.endpoint().resume_token(session.into());
        token.ok_or(VELARK_ERROR_NOT_CONNECTED)
    }

    /// The next event. Its data stays until the next call.
    pub(crate) fn next(&mut self, wait: Duration) -> Outcome<Option<RawEvent>> {
        let old = std::mem::take(&mut self.lent);
        self.queue.reuse(old);
        if self.queue.waiting.is_empty() {
            match wait.is_zero() {
                true => self.look()?,
                false => self.wait(wait)?,
            }
        }
        let next = self.queue.waiting.pop_front();
        Ok(next.map(|(conn, what)| self.show(conn, what)))
    }
    fn look(&mut self) -> Outcome {
        for _ in 0..MOST_PER_CALL {
            let queue = &mut self.queue;
            let more = self.inner.poll_ready(|e| queue.push(e));
            if !more.map_err(|e| failure(&e))? || !self.queue.waiting.is_empty() {
                break;
            }
        }
        Ok(())
    }
    fn wait(&mut self, wait: Duration) -> Outcome {
        let start = Instant::now();
        let mut left = wait;
        while self.queue.waiting.is_empty() && !left.is_zero() {
            let queue = &mut self.queue;
            let polled = self.inner.poll(left, |e| queue.push(e));
            polled.map_err(|e| failure(&e))?;
            left = wait.saturating_sub(start.elapsed());
        }
        Ok(())
    }
    fn show(&mut self, conn: ConnId, what: What) -> RawEvent {
        let mut event = RawEvent {
            kind: 0,
            session: conn.into(),
            channel: 0,
            reason: 0,
            code: 0,
            data: self.lent.as_ptr(),
            len: 0,
            key: [0; 32],
        };
        match what {
            What::Connected(peer) => {
                event.kind = VELARK_EVENT_CONNECTED;
                event.key = peer;
            }
            What::Message(channel, data) => {
                self.lent = data;
                event.kind = VELARK_EVENT_MESSAGE;
                event.channel = channel.into();
                event.data = self.lent.as_ptr();
                event.len = self.lent.len();
            }
            What::Closed(reason) => {
                event.kind = VELARK_EVENT_CLOSED;
                event.reason = match reason {
                    CloseReason::Local => VELARK_CLOSED_LOCAL,
                    CloseReason::Peer(code) => {
                        event.code = code.into();
                        VELARK_CLOSED_PEER
                    }
                    CloseReason::Idle => VELARK_CLOSED_IDLE,
                    CloseReason::HandshakeTimeout => VELARK_CLOSED_HANDSHAKE_TIMEOUT,
                    CloseReason::Protocol => VELARK_CLOSED_PROTOCOL,
                    CloseReason::Superseded => VELARK_CLOSED_SUPERSEDED,
                    // One that the header has no name for yet. It is over all the same.
                    _ => VELARK_CLOSED_PROTOCOL,
                };
            }
        }
        event
    }

    pub(crate) fn send(&mut self, session: u32, channel: u8, data: &[u8]) -> Outcome {
        let sent = self.inner.send(session.into(), channel, data);
        sent.map_err(|e| failure(&e))
    }
    pub(crate) fn close(&mut self, session: u32, code: u16) -> Outcome {
        let closed = self.inner.close(session.into(), code);
        closed.map_err(|e| failure(&e))
    }
    pub(crate) fn allow(&mut self, key: PublicKey) {
        self.inner.endpoint().allow(key);
    }
    pub(crate) fn revoke(&mut self, key: &PublicKey) {
        self.inner.endpoint().revoke(key);
    }
    pub(crate) fn rebind(&mut self, local: SocketAddr) -> Outcome {
        self.inner.rebind(local).map_err(|e| failure(&e))
    }
    pub(crate) fn local_address(&self) -> Outcome<SocketAddr> {
        self.inner.local_addr().map_err(|e| failure(&e))
    }
    pub(crate) fn peer_address(&mut self, session: u32) -> Outcome<SocketAddr> {
        let at = self.inner.endpoint().address(session.into());
        at.ok_or(VELARK_ERROR_NOT_CONNECTED)
    }
    pub(crate) fn stat(&mut self, session: u32, stat: u32) -> Outcome<u64> {
        let stats = self.inner.endpoint().stats(session.into());
        let s = stats.ok_or(VELARK_ERROR_NOT_CONNECTED)?;
        let micros = |d: Duration| u64::try_from(d.as_micros()).unwrap_or(u64::MAX);
        Ok(match stat {
            VELARK_STAT_RTT_US => s.smoothed_rtt.map_or(0, micros),
            VELARK_STAT_MIN_RTT_US => s.min_rtt.map_or(0, micros),
            VELARK_STAT_RTT_VARIATION_US => micros(s.rtt_variation),
            VELARK_STAT_LOSS_PPM => s.loss_ppm.into(),
            VELARK_STAT_SEND_RATE => s.send_rate,
            VELARK_STAT_QUEUED_BYTES => s.queued_bytes as u64,
            VELARK_STAT_PACKETS_SENT => s.packets_sent,
            VELARK_STAT_PACKETS_RECEIVED => s.packets_received,
            VELARK_STAT_PACKETS_LOST => s.packets_lost,
            VELARK_STAT_MESSAGES_DROPPED => s.messages_dropped,
            _ => return Err(VELARK_ERROR_ARGUMENT),
        })
    }
}

fn failure(e: &io::Error) -> Failure {
    let inner = e.get_ref();
    if let Some(e) = inner.and_then(|e| e.downcast_ref::<SendError>()) {
        return match e {
            SendError::NotConnected => VELARK_ERROR_NOT_CONNECTED,
            SendError::UnknownChannel => VELARK_ERROR_UNKNOWN_CHANNEL,
            SendError::TooLarge => VELARK_ERROR_TOO_LARGE,
            SendError::Full => VELARK_ERROR_FULL,
            _ => VELARK_ERROR_INTERNAL,
        };
    }
    match inner.is_some_and(|e| e.is::<velark_native::ConfigError>()) {
        true => VELARK_ERROR_CONFIG,
        false => VELARK_ERROR_SYSTEM,
    }
}
