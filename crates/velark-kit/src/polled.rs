//! A node that runs in the loop of the application.
use crate::{Error, Event, Node};
use std::{ops::Deref, time::Duration};
use tokio::{
    runtime::{Builder, Runtime},
    task::{JoinHandle, yield_now},
    time::timeout,
};

/// A node without a thread of its own, for programs with a loop of their own, such as games,
/// and for the lowest latency: whoever waits in [`Polled::poll`] is woken by the network
/// itself, and what it sends leaves on its own thread. Nothing of this needs an async runtime
/// around it, and it must not be used inside one.
///
/// ```no_run
/// use std::time::Duration;
/// use velark_kit::{Event, Identity, Limits, Node, Polled, PublicKey};
///
/// # fn draw() {}
/// # fn example(me: Identity, server: PublicKey) -> Result<(), Box<dyn std::error::Error>> {
/// let at = "192.0.2.1:7000".parse()?;
/// let mut game = Polled::new(Node::connect(at, server, me, Limits::default()))?;
/// let joining = game.join("lobby", b"");
/// let lobby = game.run(joining)?;
/// loop {
///     while let Some(event) = game.poll(Duration::ZERO)? {
///         if let Event::Message { body, .. } = event {
///             game.run(lobby.send(&body))?;
///         }
///     }
///     draw();
/// }
/// # }
/// ```
///
/// **Between the calls nothing happens**: no datagram is read, no loss repaired, no
/// acknowledgement sent. So call `poll` often. At 60 frames a second everything takes up to
/// 17 ms longer, and the connection looks that much slower to the other side. After
/// `Limits::idle_timeout` without a call the session is lost.
pub struct Polled {
    /// First, so that it goes while the runtime still runs.
    node: Node,
    runtime: Runtime,
}
impl Polled {
    /// Run what makes a node, such as [`Node::listen`] or [`Node::connect`], until it is there.
    pub fn new<E: From<Error>>(node: impl Future<Output = Result<Node, E>>) -> Result<Self, E> {
        let runtime = Builder::new_current_thread().enable_all().build();
        let runtime = runtime.map_err(Error::Io)?;
        let node = runtime.block_on(node)?;
        Ok(Self { node, runtime })
    }

    /// Send and receive what is due, and return the next event, for which this waits as long as
    /// `wait`. With zero it never waits. Call it again until there is none.
    ///
    /// Waits are rounded up to whole milliseconds. An event ends them at once.
    pub fn poll(&mut self, wait: Duration) -> Result<Option<Event>, Error> {
        let Self { node, runtime } = self;
        runtime.block_on(async {
            if wait.is_zero() {
                // The first lets the runtime look at the socket, the second the task of the node.
                for _ in 0..2 {
                    if let Some(event) = node.try_next()? {
                        return Ok(Some(event));
                    }
                    yield_now().await;
                }
                return node.try_next();
            }
            timeout(wait, node.next()).await.ok().transpose()
        })
    }

    /// Run something of this node to its end, such as [`Room::send`](crate::Room::send) or a
    /// join. The node goes on meanwhile, and its events wait for `poll`.
    ///
    /// Sending does not wait, unless much of what a client sent is still on its way. A join
    /// or a call takes a round trip at least: [`Polled::spawn`] is for loops that cannot stand
    /// still that long.
    pub fn run<T>(&self, work: impl Future<Output = T>) -> T {
        self.runtime.block_on(async {
            let done = work.await;
            // What was left to the task, such as a large message, does not wait for `poll`.
            yield_now().await;
            done
        })
    }
    /// Begin something that goes on during `poll` and `run`. Ask the handle whether it
    /// [is finished](JoinHandle::is_finished), or let `work` send its result through a channel.
    pub fn spawn<T: Send + 'static>(
        &self,
        work: impl Future<Output = T> + Send + 'static,
    ) -> JoinHandle<T> {
        self.runtime.spawn(work)
    }

    /// End all sessions and tell the peers, like [`Node::close`]. If this is only dropped,
    /// they find out by the silence.
    pub fn close(self) {
        self.runtime.block_on(self.node.close());
    }
}
/// For everything but `Node::next`, whose place `poll` takes.
impl Deref for Polled {
    type Target = Node;
    fn deref(&self) -> &Node {
        &self.node
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Identity, Limits, Reason, Room};
    use std::time::Instant;

    const SOON: Duration = Duration::from_secs(20);

    fn pair() -> (Polled, Polled) {
        let (s, c) = (Identity::generate().unwrap(), Identity::generate().unwrap());
        let (key, limits) = (s.public(), Limits::default());
        let local = "127.0.0.1:0".parse().unwrap();
        let mut server = Polled::new(Node::listen(local, s, [c.public()], limits)).unwrap();
        let addr = server.local_addr();
        // Dialing takes both, so one of them needs a thread of its own for that long.
        let dial = std::thread::spawn(move || Polled::new(Node::connect(addr, key, c, limits)));
        until(&mut server, |e| matches!(e, Event::Connected { .. }));
        while !dial.is_finished() {
            server.poll(Duration::from_millis(1)).unwrap();
        }
        (server, dial.join().unwrap().unwrap())
    }
    fn until(node: &mut Polled, wanted: impl Fn(&Event) -> bool) -> Event {
        let end = Instant::now() + SOON;
        while Instant::now() < end {
            if let Some(event) = node.poll(Duration::from_millis(5)).unwrap()
                && wanted(&event)
            {
                return event;
            }
        }
        panic!("it never came");
    }
    /// What a server does in this test. Never waits.
    fn serve(server: &mut Polled) {
        while let Some(event) = server.poll(Duration::ZERO).unwrap() {
            match event {
                Event::JoinRequest(ask) => drop(server.run(ask.accept()).unwrap()),
                Event::Message { room, body, .. } => server.run(room.send(&body)).unwrap(),
                Event::Call(call) => {
                    let body = call.body().to_vec();
                    server.run(call.answer(&body)).unwrap();
                }
                _ => {}
            }
        }
    }

    #[test]
    fn two_nodes_run_in_one_loop_of_one_thread() {
        let (mut server, mut client) = pair();
        let joining = client.spawn(client.join("a", b""));
        let mut calling = None;
        let (mut room, mut next, mut answered) = (None::<Room>, 0u32, false);
        let mut joining = Some(joining);
        let end = Instant::now() + SOON;
        while next < 300 || !answered {
            assert!(Instant::now() < end, "stuck at {next}");
            serve(&mut server);
            while let Some(event) = client.poll(Duration::ZERO).unwrap() {
                if let Event::Message { body, .. } = event {
                    assert_eq!(body, next.to_be_bytes());
                    next += 1;
                }
            }
            if let Some(joined) = joining.take_if(|j| j.is_finished()) {
                let joined = client.run(joined).unwrap().unwrap();
                for n in 0..300u32 {
                    client.run(joined.send(&n.to_be_bytes())).unwrap();
                }
                room = Some(joined);
                calling = Some(client.spawn(client.call(1, b"?", SOON)));
            }
            if let Some(call) = calling.take_if(|c| c.is_finished()) {
                assert_eq!(client.run(call).unwrap().unwrap(), b"?");
                answered = true;
            }
        }
        assert!(room.is_some());
        client.close();
        let left = until(&mut server, |e| matches!(e, Event::Disconnected { .. }));
        assert!(matches!(left, Event::Disconnected { reason, .. } if reason == Reason::Remote(0)));
        server.close();
    }

    #[test]
    fn a_wait_ends_with_the_time_or_an_event() {
        let (mut server, mut client) = pair();
        while client.poll(Duration::ZERO).unwrap().is_some() {}
        let (start, wait) = (Instant::now(), Duration::from_millis(50));
        while start.elapsed() < wait {
            // The connection is judged now and then, which is an event.
            let left = wait.saturating_sub(start.elapsed());
            client.poll(left.max(Duration::from_millis(1))).unwrap();
        }
        assert!(start.elapsed() >= wait);
        assert!(server.poll(Duration::ZERO).unwrap().is_none());
        let gone = std::thread::spawn(move || client.close());
        until(&mut server, |e| matches!(e, Event::Disconnected { .. }));
        gone.join().unwrap();
    }
}
