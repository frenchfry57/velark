//! A UDP relay on loopback that sits between one client and one server and
//! applies a [Pipe] to each direction. Datagrams are forwarded unchanged.
use crate::link::{Counts, Impairment, Pipe, derive};
use std::{
    io,
    net::SocketAddr,
    sync::{Arc, Mutex, MutexGuard},
    time::Duration,
};
use tokio::{net::UdpSocket, task::JoinHandle, time::Instant};

/// Each direction has its own decision sequence.
pub fn seeds(seed: u64) -> [u64; 2] {
    [derive(seed, 1), derive(seed, 2)]
}

struct Shared {
    epoch: Instant,
    /// Client-facing socket. The client connects to this address.
    front: UdpSocket,
    /// Server-facing socket. The server validates and answers this address.
    back: UdpSocket,
    /// Client to server, then server to client.
    pipes: [Mutex<Pipe>; 2],
    client: Mutex<Option<SocketAddr>>,
}
impl Shared {
    fn pipe(&self, direction: usize) -> MutexGuard<'_, Pipe> {
        self.pipes[direction].lock().expect("relay lock")
    }
    fn client(&self) -> Option<SocketAddr> {
        *self.client.lock().expect("relay lock")
    }
    /// The first sender on the front socket is the client. Others are ignored.
    fn is_client(&self, from: SocketAddr) -> bool {
        *self.client.lock().expect("relay lock").get_or_insert(from) == from
    }

    async fn forward(&self, direction: usize) {
        let up = direction == 0;
        let socket = if up { &self.front } else { &self.back };
        let mut buf = vec![0; 65535];
        loop {
            loop {
                let due = self.pipe(direction).pop_due(self.epoch.elapsed());
                let Some(data) = due else { break };
                // A send failure is indistinguishable from loss to the peers.
                if up {
                    let _ = self.back.send(&data).await;
                } else if let Some(client) = self.client() {
                    let _ = self.front.send_to(&data, client).await;
                }
            }
            let next = self.pipe(direction).next_due();
            let wake = self.epoch + next.unwrap_or_default();
            tokio::select! {
                received = socket.recv_from(&mut buf) => match received {
                    Ok((len, from)) => {
                        if !up || self.is_client(from) {
                            self.pipe(direction).offer(&buf[..len], self.epoch.elapsed());
                        }
                    }
                    // For example an ICMP report that a closed peer is unreachable.
                    Err(_) => tokio::time::sleep(Duration::from_millis(1)).await,
                },
                () = tokio::time::sleep_until(wake), if next.is_some() => {}
            }
        }
    }
}

pub struct Relay {
    addr: SocketAddr,
    shared: Arc<Shared>,
    tasks: [JoinHandle<()>; 2],
}
impl Relay {
    pub async fn start(
        server: SocketAddr,
        up: Impairment,
        down: Impairment,
        seed: u64,
    ) -> io::Result<Self> {
        let front = UdpSocket::bind("127.0.0.1:0").await?;
        let back = UdpSocket::bind("127.0.0.1:0").await?;
        back.connect(server).await?;
        let addr = front.local_addr()?;
        let [a, b] = seeds(seed);
        let shared = Arc::new(Shared {
            epoch: Instant::now(),
            front,
            back,
            pipes: [Mutex::new(Pipe::new(up, a)), Mutex::new(Pipe::new(down, b))],
            client: Mutex::new(None),
        });
        let tasks = [0, 1].map(|direction| {
            let shared = shared.clone();
            tokio::spawn(async move { shared.forward(direction).await })
        });
        Ok(Self {
            addr,
            shared,
            tasks,
        })
    }

    pub fn addr(&self) -> SocketAddr {
        self.addr
    }

    /// Replace both impairments and restart their decision sequences, so that a
    /// measurement does not depend on how many packets the handshake took.
    pub fn reset(&self, up: Impairment, down: Impairment, seed: u64) {
        let now = self.shared.epoch.elapsed();
        for (direction, (set, seed)) in [up, down].into_iter().zip(seeds(seed)).enumerate() {
            self.shared.pipe(direction).reset(set, seed, now);
        }
    }

    /// Counters for client to server, then server to client.
    pub fn counts(&self) -> [Counts; 2] {
        [0, 1].map(|direction| self.shared.pipe(direction).counts())
    }
}
impl Drop for Relay {
    fn drop(&mut self) {
        for task in &self.tasks {
            task.abort();
        }
    }
}
