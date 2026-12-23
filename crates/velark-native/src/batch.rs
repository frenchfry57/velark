//! Several datagrams per system call, where the kernel supports it and traffic
//! calls for it.
//!
//! A socket starts out with the plain calls, which are the quickest for one datagram
//! at a time. The first burst in either direction switches it over for good.
use crate::{Endpoint, MAX_DATAGRAM, time::Instant};
use quinn_udp::{RecvMeta, Transmit, UdpSocketState};
use std::{
    io::{self, ErrorKind, IoSliceMut},
    net::SocketAddr,
};
use tokio::{io::Interest, net::UdpSocket};

/// Datagrams handed to the kernel at once. More would delay the first of them.
const SEGMENTS: usize = 16;
/// The most bytes the kernel takes at once.
const SEND: usize = 65_000;
/// The most a single message holds after the kernel joined datagrams.
const RECEIVE: usize = 1 << 16;
/// Messages per receive call. Their memory is not touched until traffic needs it.
const MESSAGES: usize = 16;
/// Datagrams sent in a row that make a burst.
const BURST: usize = 4;
/// Look for a second datagram waiting behind the first when this many were there
/// without a wait. A look that finds none costs a system call.
const LOOK_AFTER: u8 = 64;

enum Mode {
    Plain,
    /// The kernel may join datagrams that arrive, so only batched calls work now.
    Batched(UdpSocketState),
    /// Batching could not be set up.
    Unsupported,
}

pub(crate) struct Batch {
    mode: Mode,
    /// Plain receive calls that did not have to wait, since the last look.
    single: u8,
    /// The endpoint has yet to hear that datagrams are not fragmented.
    whole: bool,
    rx: Box<[u8]>,
    /// Messages to ask for next. Asking for one is quickest when only one comes.
    expected: usize,
    /// Room for a full batch and one datagram that did not fit into it.
    tx: Box<[u8]>,
    /// Position, length and destination of a datagram in `tx` that starts the next
    /// batch. Being cancelled while sending must not lose track of it.
    carried: Option<(usize, usize, SocketAddr)>,
}
impl Batch {
    pub fn new() -> Self {
        Self {
            mode: Mode::Plain,
            single: 0,
            whole: false,
            rx: vec![0; MESSAGES * RECEIVE].into(),
            expected: 1,
            tx: vec![0; SEND + MAX_DATAGRAM].into(),
            carried: None,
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
            self.mode = match UdpSocketState::new(socket.into()) {
                Ok(state) => {
                    // The socket was also told not to fragment.
                    self.whole = !state.may_fragment();
                    Mode::Batched(state)
                }
                Err(_) => Mode::Unsupported,
            };
        }
    }

    /// Send everything `endpoint` has ready.
    pub async fn flush(
        &mut self,
        now: Instant,
        endpoint: &mut Endpoint,
        socket: &UdpSocket,
        connected: bool,
    ) {
        let mut row = 0;
        loop {
            if row == BURST {
                self.enable(socket);
            }
            if std::mem::take(&mut self.whole) {
                endpoint.allow_large_datagrams();
            }
            let limit = match &self.mode {
                Mode::Batched(state) => SEGMENTS.min(state.max_gso_segments()),
                _ => 1,
            };
            let (mut len, mut count) = (0, 0);
            let mut first = None;
            let mut carried = self.carried.take().map(|(at, n, to)| {
                self.tx.copy_within(at..at + n, 0);
                (n, to)
            });
            // One batch holds equal sizes for one destination. Only its last
            // datagram may be shorter.
            while count < limit {
                let next = carried.take().or_else(|| {
                    let out = self.tx[len..].first_chunk_mut()?;
                    endpoint.poll_transmit_at(now, out)
                });
                let Some((n, to)) = next else { break };
                let (size, addr) = *first.get_or_insert((n, to));
                if n > size || to != addr {
                    self.carried = Some((len, n, to));
                    break;
                }
                (len, count) = (len + n, count + 1);
                if n < size || len + size > SEND {
                    break;
                }
            }
            let Some((size, destination)) = first else {
                return;
            };
            row += count;
            // Whatever goes wrong counts as packet loss.
            if count > 1 {
                self.send_batch(socket, len, size, destination).await;
                continue;
            }
            transmit(socket, &self.tx[..len], destination, connected).await;
        }
    }
    async fn send_batch(
        &self,
        socket: &UdpSocket,
        len: usize,
        size: usize,
        destination: SocketAddr,
    ) {
        let Mode::Batched(state) = &self.mode else {
            return;
        };
        let batch = Transmit {
            destination,
            ecn: None,
            contents: &self.tx[..len],
            segment_size: Some(size),
            src_ip: None,
        };
        let _ = socket
            .async_io(Interest::WRITABLE, || state.send(socket.into(), &batch))
            .await;
    }

    /// Receive what has arrived, up to a limit, and pass each datagram to `each`.
    /// Fails with `WouldBlock` if there is nothing.
    pub fn receive(
        &mut self,
        socket: &UdpSocket,
        mut each: impl FnMut(SocketAddr, &mut [u8]),
    ) -> io::Result<()> {
        let Mode::Batched(state) = &self.mode else {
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
            return Ok(());
        };
        let want = self.expected;
        let mut meta = [RecvMeta::default(); MESSAGES];
        let count = socket.try_io(Interest::READABLE, || {
            let mut buffers = self.rx.chunks_mut(RECEIVE).map(IoSliceMut::new);
            let mut buffers = std::array::from_fn::<_, MESSAGES, _>(|_| {
                buffers.next().unwrap_or_else(|| IoSliceMut::new(&mut []))
            });
            state.recv(socket.into(), &mut buffers[..want], &mut meta[..want])
        })?;
        self.expected = if count == want {
            (want * 2).min(MESSAGES)
        } else {
            count.max(1)
        };
        for (m, buffer) in meta[..count].iter().zip(self.rx.chunks_mut(RECEIVE)) {
            for datagram in buffer[..m.len].chunks_mut(m.stride.max(1)) {
                each(m.addr, datagram);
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
