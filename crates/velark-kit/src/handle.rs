//! How the application reaches the parts, which live behind a lock beside the task of the
//! node. Whoever finds them idle does what it wants right there, which saves waking the
//! task. Everybody else asks the task through a queue.
use crate::{
    hub::{Hub, Parts},
    node::{Core, Error, Inbox},
    part::{Out, RoomId},
};
use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};
use tokio::sync::{Mutex, MutexGuard, Notify, mpsc, oneshot};

/// Requests of the application that may wait for the task.
pub(crate) const COMMANDS: usize = 256;

/// How long a caller waits for a lock that the task is about to release. To ask the task
/// instead means two threads to wake.
const A_MOMENT: Duration = Duration::from_micros(20);

pub(crate) type Command = Box<dyn FnOnce(&mut Hub) + Send>;

/// What the task of a node shares with the handles.
#[derive(Default)]
pub(crate) struct Line {
    /// Empty before the task begins and once it winds up.
    pub core: Mutex<Option<Core>>,
    /// Tells the task to look at the queue, or at what a caller left to it.
    pub work: Notify,
    /// The task has the lock and will soon be done with it.
    pub leaving: AtomicBool,
    /// The task is gone.
    over: AtomicBool,
}
impl Line {
    /// Run `f` here and send what it leads to, if nobody else is at it. Else give it back.
    fn here<T, F: FnOnce(&mut Hub) -> T>(&self, f: F) -> Result<T, F> {
        let Some(mut guard) = self.lock_soon() else {
            return Err(f);
        };
        // Whoever asked before comes first.
        let Some(core) = guard.as_mut().filter(|core| core.idle()) else {
            return Err(f);
        };
        let result = f(core.hub());
        let done = core.finish_here();
        let news = core.news();
        drop(guard);
        if let Some(inbox) = news {
            inbox.changed.notify_one();
        }
        if !done {
            self.work.notify_one();
        }
        if self.over.load(Ordering::SeqCst) {
            // It ended just now and could not clear up.
            self.end();
        }
        Ok(result)
    }
    /// The lock if it is free, or will be in a moment. The answer to a call wakes the caller
    /// while the task still has it, and to sleep again for that takes far longer.
    fn lock_soon(&self) -> Option<MutexGuard<'_, Option<Core>>> {
        let mut since = None;
        loop {
            if let Ok(guard) = self.core.try_lock() {
                return Some(guard);
            }
            let since = *since.get_or_insert_with(Instant::now);
            if !self.leaving.load(Ordering::Acquire) || since.elapsed() > A_MOMENT {
                return None;
            }
            (0..16).for_each(|_| std::hint::spin_loop());
        }
    }
    /// The task is done for now. It wakes the application last, which may want the lock.
    pub fn release(&self, guard: MutexGuard<'_, Option<Core>>, news: Option<Arc<Inbox>>) {
        drop(guard);
        self.leaving.store(false, Ordering::Release);
        if let Some(inbox) = news {
            inbox.changed.notify_one();
        }
    }
    /// Let go of the socket and all that was asked for.
    pub fn end(&self) {
        self.over.store(true, Ordering::SeqCst);
        // If a caller is at it, it does this when it is done.
        let core = self.core.try_lock().ok().and_then(|mut core| core.take());
        drop(core);
    }
}
impl std::fmt::Debug for Line {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Line")
    }
}

/// Runs code with the hub of the node. Cheap to clone.
#[derive(Clone, Debug)]
pub(crate) struct Handle {
    sender: mpsc::Sender<Command>,
    line: Arc<Line>,
    /// Which membership of a client, or which room of a server, a `Room` with this handle
    /// belongs to.
    era: u32,
    /// Set when the application takes the event that carries this handle.
    taken: Option<Arc<AtomicBool>>,
}
impl Handle {
    pub fn new() -> (Self, mpsc::Receiver<Command>) {
        let (sender, receiver) = mpsc::channel(COMMANDS);
        let handle = Self {
            sender,
            line: Arc::default(),
            era: 0,
            taken: None,
        };
        (handle, receiver)
    }
    pub fn line(&self) -> Arc<Line> {
        self.line.clone()
    }
    pub fn era(&self) -> u32 {
        self.era
    }
    pub fn at(&self, era: u32) -> Self {
        Self {
            era,
            taken: None,
            ..self.clone()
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
        let Err(f) = self.line.here(|hub: &mut Hub| hub.with(Instant::now(), f)) else {
            return Ok(());
        };
        let sent = self.sender.try_send(Box::new(f));
        sent.map_err(|e| matches!(e, mpsc::error::TrySendError::Closed(_)))?;
        self.line.work.notify_one();
        Ok(())
    }
    /// Like `try_with`, but waits until there is room for it. False if the node has stopped.
    pub async fn queue(
        &self,
        f: impl FnOnce(&mut Parts, Instant, &mut Out) + Send + 'static,
    ) -> bool {
        match self.line.here(|hub: &mut Hub| hub.with(Instant::now(), f)) {
            Ok(()) => true,
            Err(f) => self.leave(Box::new(f)).await.is_ok(),
        }
    }
    pub async fn ask<T: Send + 'static>(
        &self,
        f: impl FnOnce(&mut Hub) -> T + Send + 'static,
    ) -> Result<T, Error> {
        let f = match self.line.here(f) {
            Ok(result) => return Ok(result),
            Err(f) => f,
        };
        let (reply, mut answer) = oneshot::channel();
        let command: Command = Box::new(|hub| {
            // Nobody waits for the answer if the caller was cancelled.
            let _ = reply.send(f(hub));
        });
        self.leave(command).await?;
        let answer = tokio::select! {
            biased;
            answer = &mut answer => answer.ok(),
            // A request that is handed over just as the node stops stays in the queue for as
            // long as we hold on to it. Nobody would ever answer or drop it.
            () = self.sender.closed() => answer.try_recv().ok(),
        };
        answer.ok_or(Error::Closed)
    }
    /// Leave it to the task, which does not notice by itself what is in the queue.
    async fn leave(&self, command: Command) -> Result<(), Error> {
        let sent = self.sender.send(command).await;
        sent.map_err(|_| Error::Closed)?;
        self.line.work.notify_one();
        Ok(())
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
