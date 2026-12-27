//! Several datagrams per system call, where the kernel supports it and traffic
//! calls for it.
//!
//! A socket starts out with the plain calls, which are the quickest for one datagram
//! at a time. The first burst in either direction switches it over for good.
use crate::{Endpoint, MAX_DATAGRAM, time::Instant};
use std::{
    io::{self, ErrorKind},
    net::{IpAddr, Ipv4Addr, SocketAddr},
    time::{self, Duration},
};
use tokio::{io::Interest, net::UdpSocket};
use velark_sys::udp::{self, MOST_MESSAGES, Part, Received};

/// Datagrams handed to the kernel at once. More would delay the first of them.
const SEGMENTS: usize = 16;
/// The most bytes the kernel takes at once.
const SEND: usize = 65_000;
/// The most a single message holds after the kernel joined datagrams.
const RECEIVE: usize = 1 << 16;
const NO_PART: Part = Part {
    to: SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), 0),
    len: 0,
    size: 0,
};
/// Datagrams sent in a row that make a burst.
const BURST: usize = 4;
/// About how long to send before looking again at what has arrived. A server that sent all it
/// could to everybody kept each call waiting behind the downloads of all others, for 20 to 30 ms
/// with 16 of them. With three times this it still took that long on Linux.
const SHARE: Duration = Duration::from_micros(100);
/// Datagrams that whoever cannot wait sends at most. More of them go cheaper in a batch.
const FEW: usize = 32;
/// Look for a second datagram waiting behind the first when this many were there
/// without a wait. A look that finds none costs a system call.
const LOOK_AFTER: u8 = 64;

enum Mode {
    Plain,
    /// The kernel does what it can. It may join datagrams that arrive, so where there is a
    /// batched call to receive, only that one works now.
    Batched(udp::Batch),
}

pub(crate) struct Batch {
    mode: Mode,
    /// Plain receive calls that did not have to wait, since the last look.
    single: u8,
    /// The endpoint has yet to hear that datagrams are not fragmented.
    whole: bool,
    /// Not touched until traffic needs it.
    rx: Box<[u8]>,
    /// Messages to ask for next. Asking for one is quickest when only one comes.
    expected: usize,
    /// Room for a full batch and one datagram that did not fit into it.
    tx: Box<[u8]>,
    /// Position, length and destination of a datagram in `tx` that starts the next
    /// batch. Being cancelled while sending must not lose track of it.
    carried: Option<(usize, usize, SocketAddr)>,
    /// The last `flush` stopped, or was cancelled, before everything was sent.
    pub more: bool,
    /// `SHARE`, except in tests, which must not depend on how fast the machine is.
    pub share: Duration,
}
impl Batch {
    pub fn new() -> Self {
        Self {
            mode: Mode::Plain,
            single: 0,
            whole: false,
            rx: vec![0; MOST_MESSAGES * RECEIVE].into(),
            expected: 1,
            tx: vec![0; SEND + MAX_DATAGRAM].into(),
            carried: None,
            more: false,
            share: SHARE,
        }
    }
    /// The socket was replaced.
    pub fn restart(&mut self, socket: &UdpSocket) {
        let batched = matches!(self.mode, Mode::Batched(_));
        self.mode = Mode::Plain;
        self.single = 0;
        if batched {
            // The endpoint may still use large datagrams.
            self.enable(socket);
        }
    }
    #[cold]
    fn enable(&mut self, socket: &UdpSocket) {
        if let Mode::Plain = self.mode {
            let system = udp::Batch::new(socket);
            // The socket was also told not to fragment.
            self.whole = system.whole();
            self.mode = Mode::Batched(system);
        }
    }

    /// Send what `endpoint` has ready: `all` of it, or for about as long as a share. If
    /// something is left, `more` is true.
    pub async fn flush(
        &mut self,
        now: Instant,
        endpoint: &mut Endpoint,
        socket: &UdpSocket,
        connected: bool,
        all: bool,
    ) {
        let mut row = 0;
        let since = time::Instant::now();
        self.more = true;
        loop {
            if !all && row >= SEGMENTS && since.elapsed() >= self.share {
                self.more = self.carried.is_some() || endpoint.has_due();
                return;
            }
            if row >= BURST {
                self.enable(socket);
            }
            if std::mem::take(&mut self.whole) {
                endpoint.allow_large_datagrams();
            }
            // Datagrams in a message, messages in a call, and datagrams in all.
            let (cut, most, limit) = match &self.mode {
                Mode::Batched(system) => {
                    let cut = SEGMENTS.min(system.segments());
                    match system.sends_all() {
                        true => (cut, MOST_MESSAGES, SEGMENTS),
                        false => (cut, 1, cut),
                    }
                }
                Mode::Plain => (1, 1, 1),
            };
            let (mut len, mut count) = (0, 0);
            let (mut parts, mut used) = ([NO_PART; MOST_MESSAGES], 0);
            let mut carried = self.carried.take().map(|(at, n, to)| {
                self.tx.copy_within(at..at + n, 0);
                (n, to)
            });
            while count < limit {
                let next = carried.take().or_else(|| {
                    let out = self.tx[len..].first_chunk_mut()?;
                    endpoint.poll_transmit_at(now, out)
                });
                let Some((n, to)) = next else { break };
                // A message holds equal sizes for one destination. Only its last datagram
                // may be shorter.
                let room = |p: &&mut Part| {
                    p.to == to
                        && n <= p.size
                        && p.len.is_multiple_of(p.size)
                        && p.len / p.size < cut
                        && p.len + n <= SEND
                };
                let last = parts[..used].last_mut();
                // A row for one destination goes alone, for to split it costs more than a call.
                let joins = last
                    .as_ref()
                    .is_none_or(|p| used < most && (cut == 1 || (p.to != to && p.len == p.size)));
                match last.filter(room) {
                    Some(p) => {
                        p.len += n;
                        if n < p.size {
                            (len, count) = (len + n, count + 1);
                            break;
                        }
                    }
                    None if joins => {
                        parts[used] = Part {
                            to,
                            len: n,
                            size: n,
                        };
                        used += 1;
                    }
                    None => {
                        self.carried = Some((len, n, to));
                        break;
                    }
                }
                (len, count) = (len + n, count + 1);
            }
            row += count;
            // Whatever goes wrong counts as packet loss.
            match parts[..used] {
                [] => {
                    self.more = false;
                    return;
                }
                [p] if count == 1 => transmit(socket, &self.tx[..len], p.to, connected).await,
                ref parts => self.send_batch(socket, parts).await,
            }
        }
    }
    /// A datagram waits because the kernel had no room for it.
    pub fn holds_back(&self) -> bool {
        self.carried.is_some()
    }
    /// Send this one before all others. Only if none is held back yet.
    pub fn hold_back(&mut self, datagram: &[u8], to: SocketAddr) {
        self.tx[..datagram.len()].copy_from_slice(datagram);
        self.carried = Some((0, datagram.len(), to));
        self.more = true;
    }
    /// Send a few datagrams one by one, as far as the kernel takes them at once. False if
    /// there may be more, for `flush`.
    pub fn try_flush(
        &mut self,
        now: Instant,
        endpoint: &mut Endpoint,
        socket: &UdpSocket,
        connected: bool,
    ) -> bool {
        self.more = true;
        if self.holds_back() || self.whole {
            return false;
        }
        for _ in 0..FEW {
            let Some(out) = self.tx.first_chunk_mut() else {
                return false;
            };
            let Some((n, to)) = endpoint.poll_transmit_at(now, out) else {
                self.more = false;
                return true;
            };
            if !try_transmit(socket, &self.tx[..n], to, connected) {
                self.carried = Some((0, n, to));
                return false;
            }
        }
        false
    }

    async fn send_batch(&self, socket: &UdpSocket, mut parts: &[Part]) {
        let Mode::Batched(system) = &self.mode else {
            return;
        };
        let mut data = &self.tx[..];
        while let [first, rest @ ..] = parts {
            let sent = socket.async_io(Interest::WRITABLE, || match rest {
                [] => {
                    let data = &data[..first.len];
                    system.send(socket, data, first.size, first.to).map(|()| 1)
                }
                _ => system.send_all(socket, data, parts),
            });
            let done = sent.await.unwrap_or(1);
            data = &data[parts[..done].iter().map(|p| p.len).sum()..];
            parts = &parts[done..];
        }
    }

    /// Receive what has arrived, up to a limit, and pass each datagram to `each`.
    /// Fails with `WouldBlock` if there is nothing.
    pub fn receive(
        &mut self,
        socket: &UdpSocket,
        mut each: impl FnMut(SocketAddr, &mut [u8]),
    ) -> io::Result<()> {
        if let Mode::Batched(system) = &self.mode
            && system.receives()
        {
            let mut got = [Received::default(); MOST_MESSAGES];
            let want = self.expected;
            let count = socket.try_io(Interest::READABLE, || {
                system.receive(socket, &mut self.rx, RECEIVE, &mut got[..want])
            })?;
            self.expected = if count == want {
                (want * 2).min(MOST_MESSAGES)
            } else {
                count.max(1)
            };
            for (m, buffer) in got[..count].iter().zip(self.rx.chunks_mut(RECEIVE)) {
                for datagram in buffer[..m.len].chunks_mut(m.stride.max(1)) {
                    each(m.from, datagram);
                }
            }
            return Ok(());
        }
        // Longer than any valid datagram, so oversize input is noticed.
        let buffer = &mut self.rx[..MAX_DATAGRAM + 1];
        let (n, from) = socket
            .try_recv_from(buffer)
            .inspect_err(|_| self.single = 0)?;
        each(from, &mut buffer[..n]);
        self.single += 1;
        if self.single == LOOK_AFTER {
            self.single = 0;
            // An error here is not worth more than the datagram already delivered.
            if let Ok((n, from)) = socket.try_recv_from(buffer) {
                each(from, &mut buffer[..n]);
                self.enable(socket);
            }
        }
        Ok(())
    }
}

/// Send one datagram if there is room for it now, else return false. Whatever else
/// goes wrong counts as packet loss.
#[inline]
pub(crate) fn try_transmit(
    socket: &UdpSocket,
    data: &[u8],
    to: SocketAddr,
    connected: bool,
) -> bool {
    // Some systems refuse an address on a connected socket.
    let sent = match connected {
        true => socket.try_send(data),
        false => socket.try_send_to(data, to),
    };
    !sent.is_err_and(|e| e.kind() == ErrorKind::WouldBlock)
}
/// Send one datagram, waiting for room if need be.
pub(crate) async fn transmit(socket: &UdpSocket, data: &[u8], to: SocketAddr, connected: bool) {
    if !try_transmit(socket, data, to, connected) {
        let _ = match connected {
            true => socket.send(data).await,
            false => socket.send_to(data, to).await,
        };
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn pair() -> (UdpSocket, UdpSocket) {
        let local = SocketAddr::from(([127, 0, 0, 1], 0));
        let a = UdpSocket::bind(local).await.unwrap();
        let b = UdpSocket::bind(local).await.unwrap();
        a.connect(b.local_addr().unwrap()).await.unwrap();
        (a, b)
    }
    async fn take(batch: &mut Batch, socket: &UdpSocket) -> Vec<Vec<u8>> {
        let mut got = vec![];
        while got.is_empty() {
            socket.readable().await.unwrap();
            let _ = batch.receive(socket, |_, d| got.push(d.to_vec()));
        }
        got
    }

    #[tokio::test]
    async fn only_a_burst_switches_to_batched_calls() {
        let (a, b) = pair().await;
        let mut batch = Batch::new();
        for i in 0..200u8 {
            a.send(&[i; 300]).await.unwrap();
            assert_eq!(take(&mut batch, &b).await, [[i; 300]]);
        }
        assert!(matches!(batch.mode, Mode::Plain));

        // Lengths differ so that a boundary lost on the way would show.
        let mut sent = vec![];
        let mut got = vec![];
        for i in 0..200usize {
            sent.push(vec![i as u8; 1 + i * 6]);
            a.send(&sent[i]).await.unwrap();
            if i % 80 == 79 || i == 199 {
                while got.len() <= i {
                    got.extend(take(&mut batch, &b).await);
                }
            }
        }
        // Loopback reorders when the thread moves to another core.
        got.sort_by_key(|d| d[0]);
        assert_eq!(got, sent);
        assert!(!matches!(batch.mode, Mode::Plain));
    }
}
