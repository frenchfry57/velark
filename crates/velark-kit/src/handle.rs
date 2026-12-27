//! How the application reaches the parts, which live in the task of the node.
use crate::{
    hub::{Hub, Parts},
    node::Error,
    part::{Out, RoomId},
};
use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Instant,
};
use tokio::sync::{mpsc, oneshot};

/// Requests of the application that may wait for the task.
pub(crate) const COMMANDS: usize = 256;

pub(crate) type Command = Box<dyn FnOnce(&mut Hub) + Send>;

/// Runs code in the task of the node. Cheap to clone.
#[derive(Clone, Debug)]
pub(crate) struct Handle {
    sender: mpsc::Sender<Command>,
    /// Which membership of a client, or which room of a server, a `Room` with this handle
    /// belongs to.
    era: u32,
    /// Set when the application takes the event that carries this handle.
    taken: Option<Arc<AtomicBool>>,
}
impl Handle {
    pub fn new() -> (Self, mpsc::Receiver<Command>) {
        let (sender, receiver) = mpsc::channel(COMMANDS);
        let taken = None;
        (
            Self {
                sender,
                era: 0,
                taken,
            },
            receiver,
        )
    }
    pub fn era(&self) -> u32 {
        self.era
    }
    pub fn at(&self, era: u32) -> Self {
        Self {
            sender: self.sender.clone(),
            era,
            taken: None,
        }
    }
    pub fn watched(&self, taken: Arc<AtomicBool>) -> Self {
        Self {
            taken: Some(taken),
            ..self.clone()
        }
    }
    pub fn take_notice(&self) {
        if let Some(taken) = &self.taken {
            taken.store(true, Ordering::Relaxed);
        }
    }
    /// Run `f` with the parts and return what it returns. It must not block.
    pub async fn with<T: Send + 'static>(
        &self,
        f: impl FnOnce(&mut Parts, Instant, &mut Out) -> T + Send + 'static,
    ) -> Result<T, Error> {
        self.ask(|hub| hub.with(Instant::now(), f)).await
    }
    /// Like `with`, but never waits. `Err(true)` if the node has stopped, `Err(false)` if it
    /// has too much to do.
    pub fn try_with(
        &self,
        f: impl FnOnce(&mut Parts, Instant, &mut Out) + Send + 'static,
    ) -> Result<(), bool> {
        let command: Command = Box::new(|hub| hub.with(Instant::now(), f));
        let sent = self.sender.try_send(command);
        sent.map_err(|e| matches!(e, mpsc::error::TrySendError::Closed(_)))
    }
    /// Like `try_with`, but waits until there is room for it. False if the node has stopped.
    pub async fn queue(
        &self,
        f: impl FnOnce(&mut Parts, Instant, &mut Out) + Send + 'static,
    ) -> bool {
        let command: Command = Box::new(|hub| hub.with(Instant::now(), f));
        self.sender.send(command).await.is_ok()
    }
    pub async fn ask<T: Send + 'static>(
        &self,
        f: impl FnOnce(&mut Hub) -> T + Send + 'static,
    ) -> Result<T, Error> {
        let (reply, mut answer) = oneshot::channel();
        let command: Command = Box::new(|hub| {
            // Nobody waits for the answer if the caller was cancelled.
            let _ = reply.send(f(hub));
        });
        let sent = self.sender.send(command).await;
        sent.map_err(|_| Error::Closed)?;
        let answer = tokio::select! {
            biased;
            answer = &mut answer => answer.ok(),
            // A request that is handed over just as the node stops stays in the queue for as
            // long as we hold on to it. Nobody would ever answer or drop it.
            () = self.sender.closed() => answer.try_recv().ok(),
        };
        answer.ok_or(Error::Closed)
    }
}

/// The way back to the node in something that the application answers later. Empty until
/// `Event::attach`, and of no interest when events are compared.
#[derive(Clone, Default)]
pub(crate) struct Back(pub Option<Handle>);
impl PartialEq for Back {
    fn eq(&self, _: &Self) -> bool {
        true
    }
}
impl Eq for Back {}
impl std::fmt::Debug for Back {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Back")
    }
}

/// A room of the server, or one that this client is in. Every part adds its own methods in
/// its own file. Cheap to clone, and it does not keep the room alive.
#[derive(Clone)]
pub struct Room {
    pub(crate) id: RoomId,
    pub(crate) handle: Handle,
}
impl Room {
    /// The id that the server gave this room. Another one may get it later, see `number`.
    pub fn id(&self) -> RoomId {
        self.id
    }
    /// For the way through another language, see `Node::room`. Unlike the id it is not used
    /// again soon: a server numbers four billion rooms before one comes back, and a client as
    /// many memberships.
    pub fn number(&self) -> u64 {
        number(self.id, self.handle.era())
    }
}
/// `Room::number` of the room with this id and generation.
pub(crate) fn number(id: RoomId, era: u32) -> u64 {
    u64::from(era) << 16 | u64::from(id.0)
}
impl std::fmt::Debug for Room {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("Room").field(&self.id.0).finish()
    }
}

#[cfg(test)]
impl Room {
    /// What compares equal to any room of this id.
    pub(crate) fn test(id: u16) -> Self {
        Self {
            id: RoomId(id),
            handle: Handle::new().0,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{sync::Barrier, time::Duration};

    #[test]
    fn a_request_ends_even_if_the_node_stops_while_it_is_handed_over() {
        const ROUNDS: usize = 100_000;
        let runtime = || {
            let mut runtime = tokio::runtime::Builder::new_current_thread();
            runtime.enable_time().build().unwrap()
        };
        let both = Barrier::new(2);
        let (give, take) = std::sync::mpsc::sync_channel(1);
        std::thread::scope(|s| {
            s.spawn(|| {
                // As a node does that stops with its session.
                for requests in take {
                    both.wait();
                    drop::<mpsc::Receiver<Command>>(requests);
                }
            });
            let give = give;
            runtime().block_on(async {
                for round in 0..ROUNDS {
                    let (handle, requests) = Handle::new();
                    give.send(requests).unwrap();
                    both.wait();
                    // So that the two meet at different points.
                    (0..round % 64).for_each(|_| std::hint::spin_loop());
                    let asked = handle.ask(|_| ());
                    let ended = tokio::time::timeout(Duration::from_secs(5), asked).await;
                    assert!(ended.is_ok(), "stuck in round {round}");
                    assert!(ended.unwrap().is_err(), "nobody ran it");
                }
            });
        });
    }
}
