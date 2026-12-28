//! Values that every member of a room ends up with.
//!
//! The server is the only writer. Every change gets a version from one counter for all rooms,
//! so a version is never used again, not even by a later room with the same id.
//!
//! An update holds all changes after a base that the client acknowledged, and the version it
//! reaches. After applying up to `v`, a client has the newest value of every key that last
//! changed at or before `v`, whatever was lost before, so the next update starts at `v`.
//!
//! What is too much for that goes in pieces. For these the server keeps a list of the keys that
//! it owes the member, gives every piece a version of its own, and knows what each one held. A
//! key that changes again keeps its place in the list, so all get their turn, also on a line
//! that never catches up. The application may see a mix of old and new values until it has.
//!
//! A snapshot is the same idea over the keys. It holds the keys that have not changed since
//! the version at which it began, and names the others so that the client keeps what it has.
//! The changes since then follow as updates.
//!
//! A client asks for the state with a number that it never uses again, and ignores all that
//! does not carry it. So nothing from an earlier membership is taken for the present one.
//!
//! A key may be for some members only. To each of the others it is one that does not exist, so
//! a member that may see it no more gets a removal, and clients need not know of any of this.
//! For that the server remembers for each member which keys turned up or away, and when. The
//! version of a key is then the later one of its last change and that turn.
use crate::{
    event::Event,
    handle::{Handle, Room},
    hello::Limits,
    part::{MemberId, Membership, Out, Part, PeerId, Role, RoomId, Violation},
    rooms::Carry,
    wire::{Channel, MAX_ROOM_MESSAGE, Reader},
};
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    time::{Duration, Instant},
};

const UPDATE: u8 = 0x20;
const SNAPSHOT: u8 = 0x21;
const ACK: u8 = 0x22;

/// Largest value, which the design fixes.
const MAX_VALUE: usize = 1024;
/// In place of a length: the key was removed, or the client shall keep the value it has.
const REMOVED: u16 = u16::MAX;
const KEEP: u16 = u16::MAX - 1;
/// Flags of a part of a snapshot.
const FIRST: u8 = 1;
const LAST: u8 = 2;

/// How often a client asks for a state that it does not have yet.
const ASK: Duration = Duration::from_millis(200);
/// The most that the state channel carries in one message.
const MAX_UPDATE: usize = 16 * 1024;
/// The most and the least of updates that may be on the way to one member. The least is one
/// packet, which holds any value.
const MOST: usize = 3 * MAX_UPDATE;
const LEAST: usize = 1100;
/// Without an acknowledgement for this long, updates do not get through. Those that wait in the
/// sender are dropped earlier than that.
const PATIENCE: Duration = Duration::from_millis(300);
/// How long a piece may wait on the way before no more are sent at once than there are.
const QUEUE: Duration = Duration::from_millis(60);
/// Size of a part of a snapshot, and how many may be on the way to one peer. Together they
/// stay below the queue of the reliable channel, which would end the session if it were full.
const PART: usize = 32 * 1024;
const WINDOW: u32 = 4;
/// So many bytes at most, since a part is `PART` long with all in it.
pub(crate) const MOST_BULK: usize = PART * WINDOW as usize;
const _: () = assert!(PART <= MAX_ROOM_MESSAGE);

/// Why the state of a room could not be read or changed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum StateError {
    /// Only the server writes.
    NotServer,
    /// Nobody is in the room any more, and its state is gone.
    Gone,
    /// The value is longer than 1024 bytes.
    TooLarge,
    /// The room has as many keys as it may.
    TooManyKeys,
    /// The room would hold more bytes than it may.
    Full,
    /// The node has stopped.
    Closed,
}
impl std::fmt::Display for StateError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::NotServer => "only the server changes state",
            Self::Gone => "the room is gone",
            Self::TooLarge => "the value is too long",
            Self::TooManyKeys => "the room has too many keys",
            Self::Full => "the room has too much state",
            Self::Closed => "the node has stopped",
        })
    }
}
impl std::error::Error for StateError {}

impl Room {
    /// Give `key` a value that every member will end up with. Server only.
    pub async fn set(&self, key: u32, value: &[u8]) -> Result<(), StateError> {
        let value = value.to_vec();
        self.on_state(move |state, room| state.set(room, key, &value))
            .await
    }
    /// Give `key` a value that only these members get. Server only. To all others it is as if
    /// there were no such key, and those who had it see it removed.
    ///
    /// Every call says anew whom the key is for, and `set` makes it one for everybody. Somebody
    /// who joins later is not among them, whatever the list says, and nor is a member that
    /// lost its session and joined again: it has a new number.
    pub async fn set_for(
        &self,
        key: u32,
        value: &[u8],
        members: &[MemberId],
    ) -> Result<(), StateError> {
        let (value, members) = (value.to_vec(), members.to_vec());
        self.on_state(move |state, room| state.set_for(room, key, &value, &members))
            .await
    }
    /// Take `key` away from every member. Server only.
    pub async fn remove(&self, key: u32) -> Result<(), StateError> {
        self.on_state(move |state, room| state.remove(room, key))
            .await
    }
    /// The value of `key`, on a client as far as it has arrived.
    pub async fn get(&self, key: u32) -> Result<Option<Vec<u8>>, StateError> {
        self.on_state(move |state, room| Ok(state.get(room, key).map(<[u8]>::to_vec)))
            .await
    }
    /// `Gone` for a `Room` whose room or session has ended.
    async fn on_state<T: Send + 'static>(
        &self,
        f: impl FnOnce(&mut State, RoomId) -> Result<T, StateError> + Send + 'static,
    ) -> Result<T, StateError> {
        let (room, era) = (self.id, self.handle.era());
        let done = self.handle.with(move |parts, _, _| {
            if parts.rooms.stale(room, era) {
                return Err(StateError::Gone);
            }
            f(&mut parts.state, room)
        });
        done.await.map_err(|_| StateError::Closed)?
    }
}

#[derive(Clone, Copy)]
struct Caps {
    keys: usize,
    bytes: usize,
    removals: usize,
}

// ---- server ----

struct Slot {
    version: u64,
    /// `None` is a removal that is still remembered.
    value: Option<Vec<u8>>,
    audience: Audience,
}

/// The members that a key is for, in order, or `None` for all.
type Audience = Option<Vec<u32>>;

fn includes(audience: &Audience, member: u32) -> bool {
    (audience.as_ref()).is_none_or(|ids| ids.binary_search(&member).is_ok())
}

#[derive(Default)]
struct Table {
    slots: BTreeMap<u32, Slot>,
    /// The key that changed at a version, once per slot. An update reads only its end.
    log: BTreeMap<u64, u32>,
    /// Versions of the remembered removals, to forget the oldest.
    graves: BTreeSet<u64>,
    bytes: usize,
    /// Version of the latest change.
    head: u64,
    /// The same, of keys that are for all.
    common: u64,
    /// Removals up to this version are forgotten, so an older base is of no use.
    floor: u64,
    members: BTreeMap<PeerId, Member>,
    /// The numbers of those.
    ids: BTreeSet<u32>,
    /// There may be members that get pieces.
    slow: bool,
    /// A member waits for something. Only to be believed while `settled`.
    waits: bool,
    /// The room stays without members.
    kept: bool,
    /// Nothing has changed since `settle`. A busy server asks thousands of times a second.
    settled: bool,
}

#[derive(Default)]
struct Member {
    id: u32,
    /// The number the client asked with, or 0 while it has not asked.
    nonce: u32,
    /// The newest version it acknowledged, or 0 for nothing.
    acked: u64,
    /// The newest version it could acknowledge.
    sent: u64,
    snapshot: Option<Sending>,
    /// Version of the latest change to what only some see, and this member is or was one.
    own: u64,
    /// Nothing after `acked` and up to this version is of its concern.
    quiet: u64,
    turned: Turned,
    pace: Pace,
}

/// How updates go to a member.
///
/// What fits well is sent again with every tick until it is acknowledged, all changes in one,
/// so that a loss costs no more than a tick. More than that would crowd itself out: each update
/// would still wait for the line when the next one comes, and be dropped before it is complete.
/// So it goes in pieces that follow each other, like the segments of a TCP connection.
struct Pace {
    /// How many bytes of pieces may be on the way.
    window: usize,
    /// The last time that something was acknowledged, or `None` if there is nothing to be.
    since: Option<Instant>,
    /// How long an acknowledgement takes.
    trip: Duration,
    /// The shortest of those.
    quickest: Duration,
    /// Something was acknowledged since it was last too much.
    flows: bool,
    /// Set while it goes in pieces.
    owed: Option<Owed>,
}

/// Keys that a member needs, by who waits longest.
#[derive(Default)]
struct Owed {
    line: VecDeque<u32>,
    /// The same, to find them.
    keys: BTreeSet<u32>,
    /// On the way, each after the one before it.
    pieces: VecDeque<Piece>,
}
struct Piece {
    version: u64,
    bytes: usize,
    at: Instant,
    keys: Vec<u32>,
}
impl Owed {
    fn add(&mut self, key: u32) {
        if self.keys.insert(key) {
            self.line.push_back(key);
        }
    }
    /// Note a piece that is to be sent, and give it its version.
    fn piece(
        &mut self,
        at: Instant,
        version: u64,
        mut message: Vec<u8>,
        keys: Vec<u32>,
    ) -> Vec<u8> {
        reaches(&mut message, version);
        self.pieces.push_back(Piece {
            version,
            bytes: message.len(),
            at,
            keys,
        });
        message
    }
    /// What was on the way did not arrive, or nobody knows.
    fn back(&mut self) {
        while let Some(piece) = self.pieces.pop_back() {
            for key in piece.keys.into_iter().rev() {
                if self.keys.insert(key) {
                    self.line.push_front(key);
                }
            }
        }
    }
}
impl Default for Pace {
    fn default() -> Self {
        Self {
            window: MOST,
            since: None,
            trip: Duration::from_millis(100),
            quickest: Duration::MAX / 2,
            flows: false,
            owed: None,
        }
    }
}
impl Pace {
    /// The member has all pieces up to this one.
    fn acked(&mut self, now: Instant, upto: u64) {
        self.since = Some(now);
        let Some(owed) = &mut self.owed else {
            return;
        };
        while owed.pieces.front().is_some_and(|p| p.version <= upto)
            && let Some(piece) = owed.pieces.pop_front()
        {
            let took = now - piece.at;
            self.quickest = self.quickest.min(took);
            // Otherwise it waits in line already, and more would only wait longer.
            if took < self.quickest + QUEUE {
                self.window = (self.window + piece.bytes).min(MOST);
            }
            self.trip = (self.trip * 3 + took) / 4;
        }
        self.flows = true;
        if owed.pieces.is_empty() && owed.line.is_empty() {
            self.owed = None;
        }
    }
    /// Begin again after what is acknowledged, with less.
    fn back(&mut self, now: Instant) {
        let part = if self.flows { 2 } else { 4 };
        self.flows = false;
        self.window = (self.window / part).max(LEAST);
        self.since = Some(now);
        if let Some(owed) = &mut self.owed {
            owed.back();
        }
    }
}

/// When keys turned up for a member or away from it other than by a change of their value.
#[derive(Default)]
struct Turned {
    keys: BTreeMap<u32, u64>,
    log: BTreeMap<u64, u32>,
    /// Turns up to this version are forgotten.
    floor: u64,
}
impl Turned {
    fn put(&mut self, key: u32, version: u64, most: usize) {
        if let Some(old) = self.keys.insert(key, version) {
            self.log.remove(&old);
        }
        self.log.insert(version, key);
        while self.log.len() > most
            && let Some((version, key)) = self.log.pop_first()
        {
            self.keys.remove(&key);
            self.floor = version;
        }
    }
    /// The member has all up to this version.
    fn done(&mut self, upto: u64) {
        while let Some(first) = self.log.first_entry()
            && *first.key() <= upto
        {
            self.keys.remove(&first.remove());
        }
    }
}

struct Sending {
    /// The version at which it began.
    at: u64,
    /// The next key, or `None` once the last part is out.
    next: Option<u32>,
    begun: bool,
}

/// Parts of snapshots sent to a peer and received by it, since the session began.
#[derive(Clone, Copy, Default)]
struct Flight {
    sent: u32,
    got: u32,
}

impl Table {
    fn keys(&self) -> usize {
        self.slots.len() - self.graves.len()
    }
    /// Put a value or a removal in the place of what the key had.
    fn put(&mut self, key: u32, value: Option<Vec<u8>>, audience: Audience, version: u64) {
        match &audience {
            None => self.common = version,
            Some(ids) => (self.members.values_mut())
                .filter(|m| ids.binary_search(&m.id).is_ok())
                .for_each(|m| m.own = version),
        }
        if self.slow {
            let sees = |m: &&mut Member| includes(&audience, m.id);
            let owed = self.members.values_mut().filter(sees);
            owed.filter_map(|m| m.pace.owed.as_mut())
                .for_each(|owed| owed.add(key));
        }
        self.bytes += value.as_ref().map_or(0, Vec::len);
        if value.is_none() {
            self.graves.insert(version);
        }
        let slot = Slot {
            version,
            value,
            audience,
        };
        if let Some(old) = self.slots.insert(key, slot) {
            self.log.remove(&old.version);
            self.graves.remove(&old.version);
            self.bytes -= old.value.map_or(0, |v| v.len());
        }
        self.log.insert(version, key);
        self.head = version;
    }
    /// Tell the members apart that `key` is no longer for, or is now without a new value.
    fn turn(&mut self, key: u32, new: &Audience, changed: bool, version: u64, most: usize) {
        let Some(slot) = self.slots.get(&key) else {
            return;
        };
        for member in self.members.values_mut() {
            // Its snapshot has yet to begin, and will be right.
            if member.acked == 0 && member.snapshot.is_none() {
                continue;
            }
            let (before, after) = (
                includes(&slot.audience, member.id),
                includes(new, member.id),
            );
            let away = before && !after && (slot.value.is_some() || member.acked < slot.version);
            if away || (after && !before && !changed) {
                member.own = version;
                match &mut member.pace.owed {
                    Some(owed) => owed.add(key),
                    None => member.turned.put(key, version, most),
                }
            }
        }
    }
    fn forget(&mut self, most: usize) {
        while self.graves.len() > most {
            let Some(version) = self.graves.pop_first() else {
                return;
            };
            if let Some(key) = self.log.remove(&version) {
                self.slots.remove(&key);
            }
            self.floor = version;
        }
    }
    /// Note who has all that it may see, so that what it may not is never looked at again,
    /// and whether anybody waits.
    fn settle(&mut self) {
        if self.settled {
            debug_assert_eq!(self.waits, self.anybody_waits());
            return;
        }
        for member in self.members.values_mut() {
            if member.acked != 0
                && member.pace.owed.is_none()
                && member.acked >= self.common.max(member.own)
            {
                member.quiet = self.head;
                member.pace.since = None;
            }
        }
        self.waits = self.anybody_waits();
        self.settled = true;
    }
    fn anybody_waits(&self) -> bool {
        let mut members = self.members.values();
        members.any(|m| m.waiting(self.common, self.floor))
    }
}

impl Member {
    fn needs_snapshot(&self, floor: u64) -> bool {
        // Of the keys on its list, it needs none that is forgotten.
        self.acked == 0
            || self.pace.owed.is_none() && self.acked.max(self.quiet) < floor.max(self.turned.floor)
    }
    fn waiting(&self, common: u64, floor: u64) -> bool {
        self.nonce != 0
            && (self.snapshot.is_some()
                || self.needs_snapshot(floor)
                || self.pace.owed.is_some()
                || self.acked < common.max(self.own))
    }
    /// The version of a key and its value, as this member shall see them.
    fn sees<'a>(&self, key: u32, slot: Option<&'a Slot>) -> (u64, Option<&'a [u8]>) {
        let turned = self.turned.keys.get(&key).copied().unwrap_or(0);
        match slot.filter(|s| includes(&s.audience, self.id)) {
            Some(slot) => (slot.version.max(turned), slot.value.as_deref()),
            None => (turned, None),
        }
    }
}

fn header(kind: u8, room: RoomId, nonce: u32) -> Vec<u8> {
    let mut message = vec![kind];
    message.extend(room.0.to_be_bytes());
    message.extend(nonce.to_be_bytes());
    message
}

fn entry(message: &mut Vec<u8>, key: u32, length: u16, value: &[u8]) {
    message.extend(key.to_be_bytes());
    message.extend(length.to_be_bytes());
    message.extend(value);
}

/// The keys that changed for a member after what it acknowledged, in that order, as it shall see
/// them now.
fn changes<'a>(
    table: &'a Table,
    member: &'a Member,
) -> impl Iterator<Item = (u32, Option<&'a [u8]>)> {
    let after = |version: u64| version.saturating_add(1)..;
    let mut all = table.log.range(after(member.acked.max(member.quiet)));
    let mut own = member.turned.log.range(after(member.acked));
    let (mut next, mut turn) = (all.next(), own.next());
    let mut last = 0;
    std::iter::from_fn(move || {
        loop {
            let first = match (next, turn) {
                (Some(n), Some(t)) if n.0 <= t.0 => std::mem::replace(&mut next, all.next()),
                (Some(_), None) => std::mem::replace(&mut next, all.next()),
                _ => std::mem::replace(&mut turn, own.next()),
            };
            let (&version, &key) = first?;
            let (newest, value) = member.sees(key, table.slots.get(&key));
            // Where a key comes twice, the later one counts.
            if newest == version && version > last {
                last = version;
                return Some((key, value));
            }
        }
    })
}

fn put_entry(message: &mut Vec<u8>, key: u32, value: Option<&[u8]>) {
    match value {
        Some(v) => entry(message, key, v.len() as u16, v),
        None => entry(message, key, REMOVED, &[]),
    }
}

/// The start of an update, which then needs its version and entries.
fn onto(room: RoomId, member: &Member, base: u64) -> Vec<u8> {
    let mut message = header(UPDATE, room, member.nonce);
    message.extend(base.to_be_bytes());
    message.extend([0; 8]);
    message
}
fn reaches(message: &mut [u8], version: u64) {
    message[15..23].copy_from_slice(&version.to_be_bytes());
}

/// Send all that a member lacks, or as many pieces of it as there is room for. In one go, since
/// this is what most of the work of a server is.
fn begin(
    now: Instant,
    table: &Table,
    room: RoomId,
    peer: PeerId,
    member: &mut Member,
    version: &mut u64,
    out: &mut Out,
) {
    let window = member.pace.window;
    let most = (window / 2).clamp(LEAST, MAX_UPDATE);
    let mut owed = Owed::default();
    let mut message = onto(room, member, member.acked);
    let (mut keys, mut going, mut full) = (vec![], 0, false);
    for (key, value) in changes(table, member) {
        if !full && message.len() + 6 + value.map_or(0, <[u8]>::len) > most {
            *version += 1;
            going += message.len();
            let next = onto(room, member, *version);
            let piece = std::mem::replace(&mut message, next);
            let keys = std::mem::take(&mut keys);
            out.send(peer, Channel::State, owed.piece(now, *version, piece, keys));
            full = going + most > window;
        }
        if full {
            owed.add(key);
            continue;
        }
        put_entry(&mut message, key, value);
        keys.push(key);
    }
    if owed.pieces.is_empty() && message.len() <= (window / 3).max(LEAST) {
        reaches(&mut message, table.head);
        out.send(peer, Channel::State, message);
        member.sent = member.sent.max(table.head);
        return;
    }
    if !full {
        *version += 1;
        out.send(
            peer,
            Channel::State,
            owed.piece(now, *version, message, keys),
        );
    }
    member.sent = member.sent.max(*version);
    member.pace.owed = Some(owed);
}

/// Send pieces while there is room for them.
fn follow(
    now: Instant,
    table: &Table,
    room: RoomId,
    peer: PeerId,
    member: &mut Member,
    version: &mut u64,
    out: &mut Out,
) {
    let Some(mut owed) = member.pace.owed.take() else {
        return;
    };
    let mut base = owed.pieces.back().map_or(member.acked, |p| p.version);
    let mut going: usize = owed.pieces.iter().map(|p| p.bytes).sum();
    let most = (member.pace.window / 2).clamp(LEAST, MAX_UPDATE);
    while !owed.line.is_empty() && (going == 0 || going + most <= member.pace.window) {
        *version += 1;
        let mut message = onto(room, member, base);
        let mut keys = vec![];
        while let Some(&key) = owed.line.front() {
            let (_, value) = member.sees(key, table.slots.get(&key));
            if message.len() + 6 + value.map_or(0, <[u8]>::len) > most {
                break;
            }
            put_entry(&mut message, key, value);
            owed.line.pop_front();
            owed.keys.remove(&key);
            keys.push(key);
        }
        going += message.len();
        out.send(
            peer,
            Channel::State,
            owed.piece(now, *version, message, keys),
        );
        base = *version;
    }
    member.sent = member.sent.max(base);
    member.pace.owed = Some(owed);
}

/// An update without changes. It asks what the client has.
fn probe(room: RoomId, nonce: u32, at: u64) -> Vec<u8> {
    let mut message = header(UPDATE, room, nonce);
    message.extend(at.to_be_bytes());
    message.extend(at.to_be_bytes());
    message
}

/// Send parts of the snapshot while the window of the peer has room.
fn pump(
    table: &Table,
    room: RoomId,
    peer: PeerId,
    member: &mut Member,
    flight: &mut Flight,
    out: &mut Out,
) {
    let Some(mut sending) = member.snapshot.take() else {
        return;
    };
    while let Some(from) = sending.next
        && flight.sent.wrapping_sub(flight.got) < WINDOW
    {
        let mut message = header(SNAPSHOT, room, member.nonce);
        message.extend(sending.at.to_be_bytes());
        let flags = message.len();
        message.push(if sending.begun { 0 } else { FIRST });
        sending.next = None;
        for (&key, slot) in table.slots.range(from..) {
            let (version, Some(value)) = member.sees(key, Some(slot)) else {
                continue;
            };
            let old = version <= sending.at;
            if message.len() + 6 + if old { value.len() } else { 0 } > PART {
                sending.next = Some(key);
                break;
            }
            match old {
                true => entry(&mut message, key, value.len() as u16, value),
                false => entry(&mut message, key, KEEP, &[]),
            }
        }
        if sending.next.is_none() {
            message[flags] |= LAST;
        }
        sending.begun = true;
        flight.sent = flight.sent.wrapping_add(1);
        out.send(peer, Channel::Bulk, message);
    }
    member.snapshot = Some(sending);
}

struct Server {
    caps: Caps,
    /// Time between two ticks.
    interval: Duration,
    version: u64,
    rooms: BTreeMap<RoomId, Table>,
    flights: BTreeMap<PeerId, Flight>,
    next_tick: Option<Instant>,
}

impl Server {
    fn set(
        &mut self,
        room: RoomId,
        key: u32,
        value: &[u8],
        members: Option<&[MemberId]>,
    ) -> Result<(), StateError> {
        if value.len() > MAX_VALUE {
            return Err(StateError::TooLarge);
        }
        // Made by the first member or by `keep`. One made here could outlive the room for good.
        let table = self.rooms.get_mut(&room).ok_or(StateError::Gone)?;
        table.settled = false;
        // Only those who are here, so that no list is longer than the room.
        let audience = members.map(|members| {
            let mut ids: Vec<u32> = members.iter().map(|m| m.0).collect();
            ids.sort_unstable();
            ids.dedup();
            ids.retain(|id| table.ids.contains(id));
            ids
        });
        let slot = table.slots.get(&key);
        let old = slot.and_then(|s| s.value.as_deref());
        let changed = old != Some(value);
        let same = slot.is_none_or(|s| s.audience == audience);
        if !changed && same {
            return Ok(());
        }
        if old.is_none() && table.keys() >= self.caps.keys {
            return Err(StateError::TooManyKeys);
        }
        if table.bytes - old.map_or(0, <[u8]>::len) + value.len() > self.caps.bytes {
            return Err(StateError::Full);
        }
        self.version += 1;
        if !same {
            table.turn(key, &audience, changed, self.version, self.caps.removals);
        }
        if changed {
            table.put(key, Some(value.to_vec()), audience, self.version);
        } else if let Some(slot) = table.slots.get_mut(&key) {
            slot.audience = audience;
            table.head = self.version;
        }
        Ok(())
    }

    fn remove(&mut self, room: RoomId, key: u32) {
        let Some(table) = self.rooms.get_mut(&room) else {
            return;
        };
        table.settled = false;
        if let Some(slot) = table.slots.get(&key)
            && slot.value.is_some()
        {
            self.version += 1;
            // Those who saw it have to hear of this.
            let audience = slot.audience.clone();
            table.put(key, None, audience, self.version);
            table.forget(self.caps.removals);
        }
    }

    /// Drop the member, and the state with the last one, if the room has then ended.
    fn left(&mut self, room: RoomId, peer: PeerId) {
        if let Some(table) = self.rooms.get_mut(&room)
            && let Some(member) = table.members.remove(&peer)
        {
            table.settled = false;
            table.ids.remove(&member.id);
            if table.members.is_empty() && !table.kept {
                self.rooms.remove(&room);
            }
        }
    }

    fn moved(&mut self, m: Membership) {
        if !m.inside {
            let table = self.rooms.get(&m.room);
            let member = table.and_then(|t| t.members.get(&m.peer));
            if member.is_some_and(|x| x.id == m.member.0) {
                self.left(m.room, m.peer);
            }
            return;
        }
        let member = Member {
            id: m.member.0,
            ..Member::default()
        };
        let table = self.rooms.entry(m.room).or_default();
        table.settled = false;
        table.ids.insert(member.id);
        if let Some(old) = table.members.insert(m.peer, member)
            && old.id != m.member.0
        {
            table.ids.remove(&old.id);
        }
    }

    fn ack(
        &mut self,
        now: Instant,
        from: PeerId,
        body: &[u8],
        out: &mut Out,
    ) -> Result<(), Violation> {
        let mut r = Reader(body);
        let room = RoomId(r.u16().ok_or(Violation)?);
        let nonce = r.u32().ok_or(Violation)?;
        let version = r.u64().ok_or(Violation)?;
        let got = r.u32().ok_or(Violation)?;
        let flight = self.flights.entry(from).or_default();
        if !r.0.is_empty() || nonce == 0 || version > self.version || got > flight.sent {
            return Err(Violation);
        }
        flight.got = flight.got.max(got);
        // Not in that room, or not any more.
        let Some(table) = self.rooms.get_mut(&room) else {
            return Ok(());
        };
        table.settled = false;
        let Some(member) = table.members.get_mut(&from) else {
            return Ok(());
        };
        if nonce > member.nonce && version == 0 {
            *member = Member {
                id: member.id,
                nonce,
                ..Member::default()
            };
        }
        if nonce != member.nonce {
            return Ok(());
        }
        if version > member.acked && version <= member.sent {
            member.pace.acked(now, version);
        } else if let Some(owed) = &member.pace.owed
            && let Some(first) = owed.pieces.front()
            && now >= first.at + member.pace.trip
        {
            // It got a later piece than the one that it needs.
            member.pace.back(now);
        }
        if version <= member.sent {
            member.acked = member.acked.max(version);
            member.turned.done(member.acked);
        }
        if member
            .snapshot
            .as_ref()
            .is_some_and(|s| member.acked >= s.at)
        {
            member.snapshot = None;
        }
        // The window may have room again. Waiting for the tick would slow this down.
        let mut taken = std::mem::take(member);
        pump(table, room, from, &mut taken, flight, out);
        if taken.snapshot.is_none() {
            follow(now, table, room, from, &mut taken, &mut self.version, out);
        }
        table.members.insert(from, taken);
        Ok(())
    }

    fn tick(&mut self, now: Instant, out: &mut Out) -> Option<Instant> {
        // First, since removals that are forgotten by now may not have been of their concern.
        self.rooms.values_mut().for_each(Table::settle);
        if !self.rooms.values().any(|t| t.waits) {
            return None;
        }
        if let Some(at) = self.next_tick
            && at > now
        {
            return Some(at);
        }
        let version = self.version;
        for (&room, table) in self.rooms.iter_mut().filter(|(_, t)| t.waits) {
            table.settled = false;
            // Taken out so that the table can be read while its members change.
            let mut members = std::mem::take(&mut table.members);
            for (&peer, member) in &mut members {
                if !member.waiting(table.common, table.floor) {
                    continue;
                }
                if member.snapshot.is_none() && member.needs_snapshot(table.floor) {
                    member.snapshot = Some(Sending {
                        at: version,
                        next: Some(0),
                        begun: false,
                    });
                    member.sent = version;
                }
                if let Some(at) = member.snapshot.as_ref().map(|s| s.at) {
                    let flight = self.flights.entry(peer).or_default();
                    pump(table, room, peer, member, flight, out);
                    out.send(peer, Channel::State, probe(room, member.nonce, at));
                    continue;
                }
                // Pieces are timed, and one that is lost holds up those after it.
                let patience = match &member.pace.owed {
                    Some(_) => member.pace.trip * 2 + self.interval,
                    None => PATIENCE,
                };
                if now >= *member.pace.since.get_or_insert(now) + patience {
                    member.pace.back(now);
                }
                if member.pace.owed.is_none() {
                    begin(now, table, room, peer, member, &mut self.version, out);
                    continue;
                }
                let most = self.caps.keys.saturating_add(self.caps.removals);
                if (member.pace.owed.as_ref()).is_some_and(|o| o.line.len() > most) {
                    // More than a snapshot would be. It begins with the next tick.
                    self.version += 1;
                    member.turned.floor = self.version;
                    member.pace.owed = None;
                    continue;
                }
                follow(now, table, room, peer, member, &mut self.version, out);
            }
            table.slow = members.values().any(|m| m.pace.owed.is_some());
            table.members = members;
        }
        // From when it was due, so that a timer that fires late does not stretch every
        // tick. After longer than that from now, so that two ticks are never close.
        let from = match self.next_tick {
            Some(due) if now.duration_since(due) < self.interval / 4 => due,
            _ => now,
        };
        self.next_tick = Some(from + self.interval);
        self.next_tick
    }
}

// ---- client ----

#[derive(Default)]
struct Map {
    values: BTreeMap<u32, Vec<u8>>,
    bytes: usize,
    /// Reports of these values were thrown away before the application saw them.
    unheard: bool,
}
impl Map {
    /// Returns true if this changed something.
    fn put(&mut self, key: u32, value: Option<&[u8]>) -> bool {
        if self.values.get(&key).map(Vec::as_slice) == value {
            return false;
        }
        let old = match value {
            Some(v) => {
                self.bytes += v.len();
                self.values.insert(key, v.to_vec())
            }
            None => self.values.remove(&key),
        };
        self.bytes -= old.map_or(0, |v| v.len());
        true
    }
    fn over(&self, keys: usize, bytes: usize) -> bool {
        self.values.len() > keys || self.bytes > bytes
    }
}

/// A snapshot that is still arriving.
struct Incoming {
    at: u64,
    map: Map,
    /// Keys that changed while it was made, of which we keep what we have.
    kept: BTreeSet<u32>,
}

struct Replica {
    /// What events name the room by.
    room: Room,
    member: MemberId,
    peer: PeerId,
    nonce: u32,
    /// The version we are at, or 0 before the first snapshot.
    applied: u64,
    map: Map,
    incoming: Option<Incoming>,
    /// Joined again after a lost session, and `Resynced` is still to be said.
    resync: bool,
    /// While `resync`, after the first snapshot: keys whose value is still the one from
    /// before the loss although the server has another by now.
    stale: Option<BTreeSet<u32>>,
}

type Entry<'a> = (u32, u16, &'a [u8]);

/// The entries of an update or a part, of which `marker` is the one special length allowed.
fn entries(mut r: Reader<'_>, marker: u16) -> Result<Vec<Entry<'_>>, Violation> {
    let mut all = vec![];
    while !r.0.is_empty() {
        let key = r.u32().ok_or(Violation)?;
        let length = r.u16().ok_or(Violation)?;
        let value = match length {
            l if l == marker => &[][..],
            l if usize::from(l) <= MAX_VALUE => r.bytes(l.into()).ok_or(Violation)?,
            _ => return Err(Violation),
        };
        all.push((key, length, value));
    }
    Ok(all)
}

struct Client {
    caps: Caps,
    rooms: BTreeMap<RoomId, Replica>,
    /// The last number we asked with.
    nonce: u32,
    /// Parts of snapshots received in this session, wanted or not.
    got: u32,
    next_ask: Option<Instant>,
    /// Values of rooms of a lost session that are to be joined again, by the key that
    /// `rooms` gave them.
    parked: BTreeMap<u32, Map>,
    /// Fills events until `Event::attach` gives them the real one.
    unattached: Handle,
}

impl Client {
    fn ack(&self, room: RoomId, out: &mut Out) {
        let Some(replica) = self.rooms.get(&room) else {
            return;
        };
        let mut message = header(ACK, room, replica.nonce);
        message.extend(replica.applied.to_be_bytes());
        message.extend(self.got.to_be_bytes());
        out.send(replica.peer, Channel::State, message);
    }

    fn moved(&mut self, now: Instant, m: Membership, out: &mut Out) {
        if !m.inside {
            if self
                .rooms
                .get(&m.room)
                .is_some_and(|r| r.member == m.member)
            {
                self.rooms.remove(&m.room);
            }
            return;
        }
        self.nonce += 1;
        let replica = Replica {
            room: Room {
                id: m.room,
                handle: self.unattached.at(m.era),
            },
            member: m.member,
            peer: m.peer,
            nonce: self.nonce,
            applied: 0,
            map: Map::default(),
            incoming: None,
            resync: false,
            stale: None,
        };
        self.rooms.insert(m.room, replica);
        self.next_ask.get_or_insert(now + ASK);
        self.ack(m.room, out);
    }

    fn update(&mut self, body: &[u8], out: &mut Out) -> Result<(), Violation> {
        let mut r = Reader(body);
        let room = RoomId(r.u16().ok_or(Violation)?);
        let nonce = r.u32().ok_or(Violation)?;
        let base = r.u64().ok_or(Violation)?;
        let upto = r.u64().ok_or(Violation)?;
        if base > upto {
            return Err(Violation);
        }
        let changes = entries(r, REMOVED)?;
        let Some(replica) = self.rooms.get_mut(&room).filter(|x| x.nonce == nonce) else {
            return Ok(());
        };
        if replica.applied != 0 && base <= replica.applied && upto > replica.applied {
            for (key, length, value) in changes {
                if let Some(stale) = &mut replica.stale {
                    stale.remove(&key);
                }
                let value = (length != REMOVED).then_some(value);
                if replica.map.put(key, value) {
                    let value = value.map(<[u8]>::to_vec);
                    let room = replica.room.clone();
                    out.event(Event::State { room, key, value });
                }
                // Catching up in pieces can hold a little more than the room ever did.
                // Twice as much means that something is wrong, so start over.
                if replica.map.over(
                    self.caps.keys.saturating_mul(2),
                    self.caps.bytes.saturating_mul(2),
                ) {
                    self.nonce += 1;
                    replica.nonce = self.nonce;
                    replica.applied = 0;
                    replica.incoming = None;
                    self.next_ask = None;
                    return Ok(());
                }
            }
            replica.applied = upto;
            say_resynced(replica, out);
        }
        self.ack(room, out);
        Ok(())
    }

    fn snapshot(&mut self, body: &[u8], out: &mut Out) -> Result<(), Violation> {
        let mut r = Reader(body);
        let room = RoomId(r.u16().ok_or(Violation)?);
        let nonce = r.u32().ok_or(Violation)?;
        let at = r.u64().ok_or(Violation)?;
        let flags = r.u8().ok_or(Violation)?;
        if at == 0 || flags > FIRST | LAST {
            return Err(Violation);
        }
        let part = entries(r, KEEP)?;
        self.got = self.got.wrapping_add(1);
        let Some(replica) = self.rooms.get_mut(&room).filter(|x| x.nonce == nonce) else {
            return Ok(());
        };
        if flags & FIRST != 0 {
            replica.incoming = Some(Incoming {
                at,
                map: Map::default(),
                kept: BTreeSet::new(),
            });
        }
        // The channel is reliable and ordered, so no part can be missing.
        let incoming = replica.incoming.as_mut().filter(|i| i.at == at);
        let incoming = incoming.ok_or(Violation)?;
        for (key, length, value) in part {
            if length != KEEP {
                incoming.map.put(key, Some(value));
            } else if replica.map.values.contains_key(&key) {
                incoming.kept.insert(key);
            }
        }
        // All of it was in the room at one time, so it cannot be more than a room holds.
        if incoming.map.over(self.caps.keys, self.caps.bytes) {
            return Err(Violation);
        }
        if flags & LAST != 0
            && let Some(incoming) = replica.incoming.take()
            && incoming.at > replica.applied
        {
            install(self.caps, replica, incoming, out);
        }
        self.ack(room, out);
        Ok(())
    }

    fn tick(&mut self, now: Instant, out: &mut Out) -> Option<Instant> {
        let lacking: Vec<_> = self.rooms.iter().filter(|(_, r)| r.applied == 0).collect();
        if lacking.is_empty() {
            self.next_ask = None;
            return None;
        }
        if self.next_ask.is_none_or(|at| at <= now) {
            for (&room, _) in lacking {
                self.ack(room, out);
            }
            self.next_ask = Some(now + ASK);
        }
        self.next_ask
    }
}

/// Put a whole snapshot in the place of what we have, and tell what is different.
fn install(caps: Caps, replica: &mut Replica, incoming: Incoming, out: &mut Out) {
    let room = &replica.room;
    let mut new = incoming.map;
    if replica.resync {
        // A later snapshot keeps some of what an earlier one already replaced.
        let mut stale = incoming.kept.clone();
        if let Some(before) = &replica.stale {
            stale.retain(|key| before.contains(key));
        }
        replica.stale = Some(stale);
    }
    for key in incoming.kept {
        if let Some(value) = replica.map.values.get(&key)
            && new.values.len() < caps.keys
            && new.bytes + value.len() <= caps.bytes
        {
            new.put(key, Some(value));
        }
    }
    let old = &replica.map.values;
    for &key in old.keys().filter(|k| !new.values.contains_key(k)) {
        let (room, value) = (room.clone(), None);
        out.event(Event::State { room, key, value });
    }
    for (&key, value) in &new.values {
        if replica.map.unheard || old.get(&key) != Some(value) {
            let (room, value) = (room.clone(), Some(value.clone()));
            out.event(Event::State { room, key, value });
        }
    }
    replica.map = new;
    replica.applied = incoming.at;
    say_resynced(replica, out);
}

/// Once nothing from before the loss is in the way.
fn say_resynced(replica: &mut Replica, out: &mut Out) {
    if replica.resync && replica.stale.as_ref().is_some_and(BTreeSet::is_empty) {
        replica.resync = false;
        replica.stale = None;
        let room = replica.room.clone();
        out.event(Event::Resynced { room });
    }
}

// ---- the part ----

enum Side {
    Server(Server),
    Client(Client),
}

pub(crate) struct State(Side);

impl State {
    pub fn new(role: Role, limits: &Limits) -> Self {
        let caps = Caps {
            keys: limits.state_keys,
            bytes: limits.state_bytes,
            removals: limits.state_removals,
        };
        Self(match role {
            Role::Server => Side::Server(Server {
                caps,
                interval: Duration::from_secs(1) / limits.state_rate.clamp(1, 1000),
                version: 1,
                rooms: BTreeMap::new(),
                flights: BTreeMap::new(),
                next_tick: None,
            }),
            Role::Client => Side::Client(Client {
                caps,
                rooms: BTreeMap::new(),
                nonce: 0,
                got: 0,
                next_ask: None,
                parked: BTreeMap::new(),
                unattached: Handle::new().0,
            }),
        })
    }

    pub fn set(&mut self, room: RoomId, key: u32, value: &[u8]) -> Result<(), StateError> {
        match &mut self.0 {
            Side::Server(s) => s.set(room, key, value, None),
            Side::Client(_) => Err(StateError::NotServer),
        }
    }
    pub fn set_for(
        &mut self,
        room: RoomId,
        key: u32,
        value: &[u8],
        members: &[MemberId],
    ) -> Result<(), StateError> {
        match &mut self.0 {
            Side::Server(s) => s.set(room, key, value, Some(members)),
            Side::Client(_) => Err(StateError::NotServer),
        }
    }

    /// Whether the state stays when the room has no members. If not, and it has none, it goes.
    pub fn keep(&mut self, room: RoomId, yes: bool) {
        let Side::Server(s) = &mut self.0 else {
            return;
        };
        if yes {
            s.rooms.entry(room).or_default().kept = true;
        } else if let Some(table) = s.rooms.get_mut(&room) {
            table.kept = false;
            if table.members.is_empty() {
                s.rooms.remove(&room);
            }
        }
    }

    /// As if somebody were in the room already.
    #[cfg(test)]
    fn open(&mut self, room: RoomId) {
        if let Side::Server(s) = &mut self.0 {
            s.rooms.entry(room).or_default();
        }
    }

    pub fn remove(&mut self, room: RoomId, key: u32) -> Result<(), StateError> {
        match &mut self.0 {
            Side::Server(s) => {
                s.remove(room, key);
                Ok(())
            }
            Side::Client(_) => Err(StateError::NotServer),
        }
    }

    /// Keep the values of a room across the end of the session.
    pub fn park(&mut self, room: RoomId, key: u32) {
        if let Side::Client(c) = &mut self.0
            && let Some(replica) = c.rooms.get_mut(&room)
        {
            c.parked.insert(key, std::mem::take(&mut replica.map));
        }
    }

    /// The application is too slow, and values that it has not seen are thrown away. What
    /// is removed is still told. So the next snapshot reports every value, which is simpler
    /// than remembering which were lost, and no more than a join reports.
    pub fn lose_track(&mut self) {
        if let Side::Client(c) = &mut self.0 {
            let maps = c.rooms.values_mut().map(|r| &mut r.map);
            maps.chain(c.parked.values_mut())
                .for_each(|map| map.unheard = true);
        }
    }

    /// Called after the parts have heard of the new membership.
    pub fn carry(&mut self, carry: Carry) {
        let Side::Client(c) = &mut self.0 else {
            return;
        };
        match carry {
            Carry::Adopt { room, key } => {
                let map = c.parked.remove(&key).unwrap_or_default();
                if let Some(replica) = c.rooms.get_mut(&room) {
                    // The first snapshot is compared with these, so that only what
                    // differs is reported.
                    replica.map = map;
                    replica.resync = true;
                    replica.stale = None;
                }
            }
            Carry::Forget { key } => {
                c.parked.remove(&key);
            }
        }
    }

    pub fn forget_parked(&mut self) {
        if let Side::Client(c) = &mut self.0 {
            c.parked.clear();
        }
    }

    /// The rooms that it has something of.
    #[cfg(test)]
    pub fn rooms(&self) -> Vec<RoomId> {
        match &self.0 {
            Side::Server(s) => s.rooms.keys().copied().collect(),
            Side::Client(c) => c.rooms.keys().copied().collect(),
        }
    }

    /// Whether anybody still needs something.
    #[cfg(test)]
    fn busy(&self) -> bool {
        match &self.0 {
            Side::Server(s) => {
                (s.rooms.values()).any(|t| t.members.values().any(|m| m.waiting(t.common, t.floor)))
            }
            Side::Client(c) => c.rooms.values().any(|r| r.applied == 0),
        }
    }

    #[cfg(test)]
    pub fn parked(&self) -> usize {
        match &self.0 {
            Side::Server(_) => 0,
            Side::Client(c) => c.parked.len(),
        }
    }

    pub fn get(&self, room: RoomId, key: u32) -> Option<&[u8]> {
        match &self.0 {
            Side::Server(s) => s.rooms.get(&room)?.slots.get(&key)?.value.as_deref(),
            Side::Client(c) => c.rooms.get(&room)?.map.values.get(&key).map(Vec::as_slice),
        }
    }
}

impl Part for State {
    fn receive(
        &mut self,
        now: Instant,
        from: PeerId,
        kind: u8,
        body: &[u8],
        out: &mut Out,
    ) -> Result<(), Violation> {
        match (&mut self.0, kind) {
            (Side::Server(s), ACK) => s.ack(now, from, body, out),
            (Side::Client(c), UPDATE) => c.update(body, out),
            (Side::Client(c), SNAPSHOT) => c.snapshot(body, out),
            _ => Err(Violation),
        }
    }

    fn moved(&mut self, now: Instant, membership: Membership, out: &mut Out) {
        match &mut self.0 {
            Side::Server(s) => s.moved(membership),
            Side::Client(c) => c.moved(now, membership, out),
        }
    }

    fn tick(&mut self, now: Instant, out: &mut Out) -> Option<Instant> {
        match &mut self.0 {
            Side::Server(s) => s.tick(now, out),
            Side::Client(c) => c.tick(now, out),
        }
    }

    fn gone(&mut self, _now: Instant, peer: PeerId, _out: &mut Out) {
        match &mut self.0 {
            Side::Server(s) => {
                let rooms: Vec<_> = s.rooms.keys().copied().collect();
                for room in rooms {
                    s.left(room, peer);
                }
                s.flights.remove(&peer);
            }
            Side::Client(c) => {
                c.rooms.clear();
                c.got = 0;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        handle::Handle,
        hub::Hub,
        sim::{Link, World},
    };

    type Values = BTreeMap<u32, Vec<u8>>;
    const ROOM: RoomId = RoomId(7);
    const LONG: Duration = Duration::from_secs(60);

    // ---- over the simulated network ----

    struct Game {
        w: World,
        /// The server and client `i` know each other by these.
        clients: Vec<PeerId>,
        hosts: Vec<PeerId>,
        members: Vec<Option<MemberId>>,
        next_member: u32,
        /// What the application of each client made of its events.
        seen: Vec<Values>,
        dice: u64,
    }

    fn connected(events: &[Event]) -> Vec<PeerId> {
        let peer = |e: &Event| match e {
            Event::Connected { peer, .. } => Some(*peer),
            _ => None,
        };
        events.iter().filter_map(peer).collect()
    }

    impl Game {
        fn new(seed: u64, clients: usize, link: Link, limits: Limits) -> Self {
            let mut w = World::new(seed, clients, Link::good());
            for (i, node) in w.nodes.iter_mut().enumerate() {
                let role = if i == 0 { Role::Server } else { Role::Client };
                node.hub = Hub::new(role, &limits);
            }
            let (mut peers, mut hosts) = (vec![], vec![PeerId(0)]);
            for i in 1..=clients {
                w.dial(i);
                assert!(w.run(LONG, |w| {
                    connected(&w.nodes[0].events).len() == i && !w.nodes[i].events.is_empty()
                }));
                peers.push(connected(&w.nodes[0].events)[i - 1]);
                hosts.push(connected(&w.nodes[i].events)[0]);
            }
            peers.insert(0, PeerId(0));
            w.link = link;
            Self {
                w,
                clients: peers,
                hosts,
                members: vec![None; clients + 1],
                next_member: 1,
                seen: vec![Values::new(); clients + 1],
                dice: seed.wrapping_mul(0x2545_f491_4f6c_dd1d) | 1,
            }
        }
        fn roll(&mut self, below: u64) -> u64 {
            self.dice ^= self.dice << 13;
            self.dice ^= self.dice >> 7;
            self.dice ^= self.dice << 17;
            (self.dice >> 8) % below
        }
        fn moved(&mut self, node: usize, peer: PeerId, member: MemberId, inside: bool) {
            let membership = Membership {
                room: ROOM,
                peer,
                member,
                era: 0,
                inside,
            };
            let now = self.w.now;
            let hub = &mut self.w.nodes[node].hub;
            hub.with(now, |_, _, out| out.moved(membership));
        }
        fn join(&mut self, i: usize) {
            self.leave(i);
            let member = MemberId(self.next_member);
            self.next_member += 1;
            self.members[i] = Some(member);
            self.moved(0, self.clients[i], member, true);
            self.moved(i, self.hosts[i], member, true);
        }
        fn leave(&mut self, i: usize) {
            let Some(member) = self.members[i].take() else {
                return;
            };
            self.moved(0, self.clients[i], member, false);
            self.moved(i, self.hosts[i], member, false);
            self.read_events();
            self.seen[i].clear();
        }
        fn set(&mut self, key: u32, value: &[u8]) {
            let now = self.w.now;
            let hub = &mut self.w.nodes[0].hub;
            hub.with(now, |p, _, _| {
                p.state.open(ROOM);
                p.state.set(ROOM, key, value)
            })
            .unwrap();
        }
        fn keep(&mut self, yes: bool) {
            let now = self.w.now;
            let hub = &mut self.w.nodes[0].hub;
            hub.with(now, |p, _, _| p.state.keep(ROOM, yes));
        }
        fn remove(&mut self, key: u32) {
            let now = self.w.now;
            let hub = &mut self.w.nodes[0].hub;
            hub.with(now, |p, _, _| p.state.remove(ROOM, key)).unwrap();
        }
        fn read_events(&mut self) {
            for (node, seen) in self.w.nodes.iter_mut().zip(&mut self.seen).skip(1) {
                for event in node.events.drain(..) {
                    let Event::State { key, value, .. } = event else {
                        let known =
                            matches!(event, Event::Connected { .. } | Event::Quality { .. });
                        assert!(known, "{event:?}");
                        continue;
                    };
                    match value {
                        Some(v) => seen.insert(key, v),
                        None => seen.remove(&key),
                    };
                }
            }
        }
        fn truth(&mut self) -> Values {
            let now = self.w.now;
            self.w.nodes[0].hub.with(now, |p, _, _| {
                let Side::Server(s) = &p.state.0 else {
                    panic!("not the server");
                };
                let slots = s.rooms.get(&ROOM).into_iter().flat_map(|t| &t.slots);
                slots
                    .filter_map(|(k, slot)| Some((*k, slot.value.clone()?)))
                    .collect()
            })
        }
        fn held(w: &mut World, i: usize) -> Values {
            let now = w.now;
            w.nodes[i].hub.with(now, |p, _, _| {
                let Side::Client(c) = &p.state.0 else {
                    panic!("not a client");
                };
                c.rooms
                    .get(&ROOM)
                    .map_or_else(Values::new, |r| r.map.values.clone())
            })
        }
        /// Run until every member has what the server has.
        fn converge(&mut self) {
            let truth = self.truth();
            let inside: Vec<_> = (1..self.w.nodes.len())
                .filter(|&i| self.members[i].is_some())
                .collect();
            let done = self
                .w
                .run(LONG, |w| inside.iter().all(|&i| Self::held(w, i) == truth));
            assert!(done, "members did not converge");
            self.read_events();
            for i in inside {
                assert_eq!(self.seen[i], truth, "events of client {i}");
            }
        }
        /// Once all are up to date, no part has anything left to say.
        fn assert_idle(&mut self) {
            // How long the last acknowledgement takes depends on the line.
            let silent = self.w.run(LONG, |w| {
                let now = node_time(w.now);
                let mut nodes = w.nodes.iter_mut();
                nodes.all(|n| n.hub.with(now, |p, _, _| !p.state.busy()))
            });
            assert!(silent, "somebody never has all");
            self.w.run(Duration::from_millis(300), |_| false);
            for node in &mut self.w.nodes {
                let now = node_time(self.w.now);
                node.hub.with(now, |p, now, out| {
                    assert_eq!(p.state.tick(now, out), None);
                    assert!(out.sends.is_empty());
                });
            }
        }
    }
    /// Far enough ahead that no pacing hides what a part wants to send.
    fn node_time(now: Instant) -> Instant {
        now + Duration::from_secs(1)
    }

    fn big(key: u32, round: u8) -> Vec<u8> {
        let mut value = vec![round; MAX_VALUE];
        value[..4].copy_from_slice(&key.to_be_bytes());
        value
    }

    #[test]
    fn state_that_does_not_fit_in_one_message_reaches_everyone_despite_loss() {
        for seed in crate::sim::seeds(5) {
            let mut g = Game::new(seed, 3, Link::bad(20), Limits::default());
            for key in 0..200 {
                g.set(key, &big(key, 0));
            }
            // Two get it as a snapshot of several parts.
            g.join(1);
            g.join(2);
            g.converge();
            // Then as updates in several pieces, while the third joins.
            for key in 0..150 {
                g.set(key, &big(key, 1));
            }
            for key in 150..170 {
                g.remove(key);
            }
            g.join(3);
            g.converge();
            g.assert_idle();
        }
    }

    #[test]
    fn a_hundred_members_converge_at_20_percent_loss_while_keys_change() {
        let mut g = Game::new(3, 100, Link::bad(20), Limits::default());
        for key in 0..40 {
            g.set(key, &[0; 40]);
        }
        for i in 1..=100 {
            g.join(i);
        }
        for round in 1..=20u8 {
            for _ in 0..5 {
                let key = g.roll(60) as u32;
                g.set(key, &[round; 40]);
            }
            g.remove(g.dice as u32 % 60);
            g.w.run(Duration::from_millis(50), |_| false);
        }
        g.converge();
        g.assert_idle();
    }

    #[test]
    fn a_late_joiner_gets_a_snapshot_while_the_state_keeps_changing() {
        let mut g = Game::new(4, 2, Link::bad(20), Limits::default());
        g.join(1);
        for key in 0..300 {
            g.set(key, &big(key, 0));
        }
        g.converge();
        g.join(2);
        for round in 1..=40u8 {
            g.set(u32::from(round) * 7, &big(1, round));
            g.set(1000 + u32::from(round), &[round]);
            g.remove(u32::from(round) * 3);
            g.w.run(Duration::from_millis(20), |_| false);
        }
        g.converge();
        g.assert_idle();
    }

    #[test]
    fn a_member_behind_the_remembered_removals_gets_a_snapshot() {
        let limits = Limits {
            state_removals: 3,
            ..Limits::default()
        };
        let mut g = Game::new(5, 1, Link::good(), limits);
        g.join(1);
        for key in 0..50 {
            g.set(key, &[1]);
        }
        g.converge();
        // More removals than are remembered, before the client can hear of any.
        for key in 0..30 {
            g.remove(key);
        }
        let now = g.w.now;
        g.w.nodes[0].hub.with(now, |p, _, _| {
            let Side::Server(s) = &p.state.0 else {
                panic!("not the server");
            };
            let table = &s.rooms[&ROOM];
            assert_eq!(table.graves.len(), 3);
            assert_eq!(table.slots.len(), 23);
            assert_eq!(table.log.len(), 23);
            assert!(table.members.values().all(|m| m.acked < table.floor));
        });
        g.converge();
        g.assert_idle();
    }

    #[test]
    fn every_history_ends_with_the_same_state_on_both_sides() {
        for seed in crate::sim::seeds(24) {
            let limits = Limits {
                state_removals: 4,
                ..Limits::default()
            };
            let loss = [0, 10, 30][seed as usize % 3];
            let mut g = Game::new(seed, 3, Link::bad(loss), limits);
            let mut kept = false;
            for _ in 0..60 {
                let i = 1 + g.roll(3) as usize;
                match g.roll(20) {
                    0 => g.join(i),
                    1 => g.leave(i),
                    // The room ends, and another one takes its id. Or all are gone for a while.
                    2 if g.roll(3) == 0 => (1..=3).for_each(|i| g.leave(i)),
                    16 => {
                        kept = !kept;
                        g.keep(kept);
                    }
                    3..=6 => {
                        let key = g.roll(30) as u32;
                        g.remove(key);
                    }
                    7..=14 => {
                        let key = g.roll(30) as u32;
                        let length = [0, 1, 20, 1024][g.roll(4) as usize];
                        let byte = g.roll(3) as u8;
                        g.set(key, &vec![byte; length]);
                    }
                    15 => (0..30).for_each(|key| g.set(key, &big(key, 9))),
                    _ => {
                        let pause = Duration::from_millis(g.roll(120));
                        g.w.run(pause, |_| false);
                        g.read_events();
                    }
                }
            }
            g.converge();
            g.assert_idle();
        }
    }

    /// What the server was told, kept apart from how it does it.
    #[derive(Default)]
    struct Told {
        keys: BTreeMap<u32, (Vec<u8>, Audience)>,
        /// All that each client was ever allowed to see.
        allowed: Vec<BTreeSet<(u32, Vec<u8>)>>,
    }
    impl Told {
        fn sees(&self, key: u32, member: u32) -> bool {
            self.keys.get(&key).is_some_and(|k| includes(&k.1, member))
        }
        fn note(&mut self, g: &Game) {
            self.allowed.resize_with(g.members.len(), BTreeSet::new);
            for (i, member) in g.members.iter().enumerate() {
                let Some(member) = member else { continue };
                for (&key, (value, audience)) in &self.keys {
                    if includes(audience, member.0) {
                        self.allowed[i].insert((key, value.clone()));
                    }
                }
            }
        }
        fn check_events(&self, g: &mut Game) {
            for (i, node) in g.w.nodes.iter().enumerate().skip(1) {
                for event in &node.events {
                    if let Event::State { key, value, .. } = event {
                        // Not even that there is such a key.
                        let known = self.allowed[i].iter().any(|(k, _)| k == key);
                        assert!(known, "client {i} heard of {key}");
                        if let Some(value) = value {
                            let ok = self.allowed[i].contains(&(*key, value.clone()));
                            assert!(ok, "client {i} saw {key} = {value:?}");
                        }
                    }
                }
            }
            g.read_events();
        }
    }

    #[test]
    fn everybody_ends_with_what_they_may_see_and_never_saw_more() {
        for seed in crate::sim::seeds(60) {
            let limits = Limits {
                state_removals: [2, 8, 4096][seed as usize / 3 % 3],
                ..Limits::default()
            };
            let loss = [0, 10, 30][seed as usize % 3];
            let mut g = Game::new(seed, 3, Link::bad(loss), limits);
            if seed % 2 == 0 {
                // So slow that even little has to go in pieces.
                for i in 1..=3 {
                    let rate = [8_000, 20_000, 60_000][g.roll(3) as usize];
                    g.w.nodes[i].down = Some(crate::sim::Pipe::new(rate, rate / 4));
                }
                (100..130).for_each(|key| g.set(key, &big(key, 0)));
            }
            let keys = g.truth().into_iter().map(|(k, v)| (k, (v, None)));
            let mut told = Told {
                keys: keys.collect(),
                ..Told::default()
            };
            let mut kept = false;
            for _ in 0..80 {
                let i = 1 + g.roll(3) as usize;
                let mut key = g.roll(20) as u32;
                if g.roll(3) == 0 {
                    key += 100;
                }
                let alone = g.members[i].is_some() && g.members.iter().flatten().count() == 1;
                match g.roll(24) {
                    // The last one to leave takes the state along, also to come back, unless the
                    // room is kept.
                    what @ 0..=1 if alone && !kept => {
                        told.keys.clear();
                        g.leave(i);
                        if what == 0 {
                            g.join(i);
                        }
                    }
                    18 => {
                        kept = !kept;
                        g.keep(kept);
                        if !kept && g.members.iter().all(Option::is_none) {
                            told.keys.clear();
                        }
                    }
                    0 => g.join(i),
                    1 => g.leave(i),
                    2..=4 => {
                        g.remove(key);
                        told.keys.remove(&key);
                    }
                    5..=8 => {
                        let value = vec![g.roll(3) as u8; [1, 1000][g.roll(2) as usize]];
                        g.set(key, &value);
                        told.keys.insert(key, (value, None));
                    }
                    9..=17 if kept || g.members.iter().any(Option::is_some) => {
                        // Often the same value for others, as when somebody walks by.
                        let value = match told.keys.get(&key) {
                            Some((value, _)) if g.roll(3) > 0 => value.clone(),
                            _ => vec![g.roll(9) as u8; [2, 1000][g.roll(2) as usize]],
                        };
                        let who = g.roll(8);
                        let mut who: Vec<u32> = (g.members.iter().flatten())
                            .map(|m| m.0)
                            .filter(|m| who >> (m % 3) & 1 == 1)
                            .collect();
                        who.sort_unstable();
                        let ids: Vec<_> = who.iter().map(|&m| MemberId(m)).collect();
                        let now = g.w.now;
                        let hub = &mut g.w.nodes[0].hub;
                        hub.with(now, |p, _, _| p.state.set_for(ROOM, key, &value, &ids))
                            .unwrap();
                        told.keys.insert(key, (value, Some(who)));
                    }
                    _ => {
                        let pause = Duration::from_millis(g.roll(120));
                        g.w.run(pause, |_| false);
                    }
                }
                let all = told.keys.iter().map(|(k, v)| (*k, v.0.clone()));
                assert_eq!(g.truth(), all.collect());
                told.note(&g);
                told.check_events(&mut g);
            }
            for i in 1..=3 {
                let Some(member) = g.members[i] else { continue };
                let right: Values = (told.keys.iter())
                    .filter(|(k, _)| told.sees(**k, member.0))
                    .map(|(k, v)| (*k, v.0.clone()))
                    .collect();
                let done = g.w.run(LONG, |w| Game::held(w, i) == right);
                assert!(done, "client {i}: {:?} {right:?}", Game::held(&mut g.w, i));
                told.check_events(&mut g);
                assert_eq!(g.seen[i], right, "events of client {i}");
            }
            g.assert_idle();
        }
    }

    #[test]
    fn a_change_larger_than_a_slow_line_takes_at_once_still_arrives() {
        for (rate, keys, most) in [(25_000, 15, 3), (25_000, 60, 6), (50_000, 60, 3)] {
            let mut g = Game::new(1, 1, Link::good(), Limits::default());
            g.w.nodes[1].down = Some(crate::sim::Pipe::new(rate, rate / 4));
            g.join(1);
            g.set(1000, b"x");
            g.converge();
            (0..keys).for_each(|k| g.set(k, &big(k, 1)));
            let begun = g.w.now;
            g.converge();
            let took = g.w.now - begun;
            assert!(took < Duration::from_secs(most), "{keys} kB: {took:?}");
            g.assert_idle();
        }
    }

    /// The oldest value that a client had while the server changed 200 of them, 100 bytes
    /// each, 20 times a second, and the bytes that this took.
    fn oldest(rate: u64, loss: u64) -> (u32, u64) {
        let link = Link {
            loss,
            ..Link::good()
        };
        let mut g = Game::new(2, 1, link, Limits::default());
        g.w.nodes[1].down = Some(crate::sim::Pipe::new(rate, rate / 4));
        g.join(1);
        let (mut worst, before) = (0, g.w.posted);
        for round in 1..=600u32 {
            for key in 0..200 {
                let mut value = [0; 100];
                value[..4].copy_from_slice(&round.to_be_bytes());
                g.set(key, &value);
            }
            g.w.run(Duration::from_millis(50), |_| false);
            if round > 200 {
                let held = Game::held(&mut g.w, 1);
                let round_of = |v: &Vec<u8>| u32::from_be_bytes(v[..4].try_into().unwrap());
                let first = held.values().map(round_of).min().unwrap_or(0);
                worst = worst.max(round - first);
            }
        }
        (worst * 50, g.w.posted - before)
    }

    #[test]
    fn a_line_that_cannot_carry_every_change_still_gets_new_ones() {
        // Keys are new in every run, so with loss the ages differ. These leave room for that.
        // What did not fit used to stay at 30 s.
        for (rate, loss, most) in [
            (50_000, 0, 8000),
            (50_000, 5, 8000),
            (200_000, 0, 4000),
            (200_000, 5, 4000),
        ] {
            let (age, bytes) = oldest(rate, loss);
            println!(
                "{} kB/s, {loss} %: {age} ms, {} kB/s sent",
                rate / 1000,
                bytes / 30_000
            );
            assert!(age < most, "{age} ms");
        }
    }

    #[test]
    #[ignore = "prints a table"]
    fn report_slow() {
        let from = std::env::var("ONLY").unwrap_or_default();
        println!("| line | loss | changed | median | 95 % | longest | never | kB sent |");
        println!("| --: | --: | --: | --: | --: | --: | --: | --: |");
        let ways = [
            (1000, 0),
            (100, 0),
            (50, 0),
            (25, 0),
            (0, 5),
            (0, 10),
            (0, 20),
            (0, 30),
            (50, 5),
        ];
        for (rate, loss) in ways {
            for keys in [1u32, 5, 15, 60] {
                let (mut took, mut never, mut bytes) = (vec![], 0, 0);
                let count = if rate > 0 && loss == 0 { 5 } else { 200 };
                for seed in 1..=count {
                    let link = Link {
                        loss,
                        ..Link::good()
                    };
                    let mut g = Game::new(seed, 1, link, Limits::default());
                    if rate > 0 {
                        g.w.nodes[1].down = Some(crate::sim::Pipe::new(rate * 1000, rate * 250));
                    }
                    g.join(1);
                    g.set(1000, b"x");
                    g.converge();
                    g.w.run(Duration::from_secs(2), |_| false);
                    (0..keys).for_each(|k| g.set(k, &big(k, 1)));
                    let (truth, begun) = (g.truth(), g.w.now);
                    let before = g.w.posted;
                    match g.w.run(LONG / 4, |w| Game::held(w, 1) == truth) {
                        true => took.push((g.w.now - begun).as_millis()),
                        false => never += 1,
                    }
                    bytes += g.w.posted - before;
                }
                took.sort();
                let line = match rate {
                    0 => "free".into(),
                    _ => format!("{rate} kB/s"),
                };
                let at = |part: usize| match took.len() {
                    0 => "-".into(),
                    n => format!("{} ms", took[(n * part / 100).min(n - 1)]),
                };
                let (half, most, all) = (at(50), at(95), at(100));
                let never = never * 100 / count;
                let sent = bytes / count / 1000;
                println!(
                    "|{from} {line} | {loss} % | {keys} kB | {half} | {most} | {all} | {never} % | {sent} |"
                );
            }
        }
    }

    #[test]
    fn a_room_in_which_all_are_up_to_date_sends_nothing() {
        let mut g = Game::new(6, 3, Link::good(), Limits::default());
        (1..=3).for_each(|i| g.join(i));
        g.converge();
        g.assert_idle();
        g.set(1, b"a");
        g.converge();
        g.assert_idle();
        // Writing what is there already is not a change.
        g.set(1, b"a");
        g.remove(2);
        g.assert_idle();
    }

    // ---- one part at a time ----

    const SERVER: PeerId = PeerId(1);
    const CLIENT: PeerId = PeerId(2);

    fn membership(peer: PeerId, member: u32, inside: bool) -> Membership {
        Membership {
            room: ROOM,
            peer,
            member: MemberId(member),
            era: 0,
            inside,
        }
    }

    struct Pair {
        server: State,
        client: State,
        now: Instant,
    }
    type Sends = Vec<(PeerId, Channel, Vec<u8>)>;
    impl Pair {
        fn new(limits: Limits) -> Self {
            Self {
                server: State::new(Role::Server, &limits),
                client: State::new(Role::Client, &limits),
                now: Instant::now(),
            }
        }
        fn join(&mut self, member: u32) -> Sends {
            let mut out = Out::default();
            self.server
                .moved(self.now, membership(CLIENT, member, true), &mut out);
            self.client
                .moved(self.now, membership(SERVER, member, true), &mut out);
            out.sends
        }
        fn tick(&mut self) -> Sends {
            self.now += Duration::from_millis(250);
            let mut out = Out::default();
            self.server.tick(self.now, &mut out);
            self.client.tick(self.now, &mut out);
            out.sends
        }
        /// Deliver, and return what comes back.
        fn deliver(&mut self, sends: &[(PeerId, Channel, Vec<u8>)]) -> (Sends, Vec<Event>) {
            let mut out = Out::default();
            for (to, _, message) in sends {
                let (part, from) = match *to {
                    SERVER => (&mut self.server, CLIENT),
                    _ => (&mut self.client, SERVER),
                };
                part.receive(self.now, from, message[0], &message[1..], &mut out)
                    .unwrap_or_else(|_| panic!("refused {message:?}"));
            }
            (out.sends, out.events)
        }
        /// Talk until nothing is left to say. Returns all that was said and heard.
        fn settle(&mut self, mut sends: Sends) -> (Sends, Vec<Event>) {
            let (mut all, mut events) = (vec![], vec![]);
            for _ in 0..1000 {
                if sends.is_empty() {
                    sends = self.tick();
                }
                if sends.is_empty() {
                    return (all, events);
                }
                all.extend(sends.clone());
                let (back, mut heard) = self.deliver(&sends);
                events.append(&mut heard);
                sends = back;
            }
            panic!("the parts never fall silent");
        }
        fn set(&mut self, key: u32, value: &[u8]) {
            self.server.open(ROOM);
            self.server.set(ROOM, key, value).unwrap();
        }
    }

    fn event(key: u32, value: Option<&[u8]>) -> Event {
        let value = value.map(<[u8]>::to_vec);
        Event::State {
            room: Room::test(ROOM.0),
            key,
            value,
        }
    }

    #[test]
    fn nothing_of_an_earlier_membership_is_taken_for_the_present_one() {
        let mut p = Pair::new(Limits::default());
        p.set(1, b"old");
        let asked = p.join(1);
        p.deliver(&asked);
        // A snapshot, a question and then a probe that are all still on their way.
        let mut late = p.tick();
        assert!(late.iter().any(|s| s.1 == Channel::Bulk));
        late.extend(asked);
        // The room ends and its id is used again, with the same member number.
        let mut out = Out::default();
        p.server
            .moved(p.now, membership(CLIENT, 1, false), &mut out);
        p.client
            .moved(p.now, membership(SERVER, 1, false), &mut out);
        p.set(3, b"new");
        let asked = p.join(1);
        let (answers, heard) = p.deliver(&late);
        assert!(heard.is_empty(), "{heard:?}");
        let (_, heard) = p.settle([asked, answers].concat());
        assert_eq!(heard, [event(3, Some(b"new"))]);
        assert_eq!(p.client.get(ROOM, 1), None);
        // Updates of the earlier one, which come after all this.
        let late: Sends = late.into_iter().filter(|s| s.1 == Channel::State).collect();
        let (_, heard) = p.deliver(&late);
        assert!(heard.is_empty(), "{heard:?}");
    }

    #[test]
    fn nothing_on_the_network_tells_of_a_key_that_is_for_others() {
        let mut p = Pair::new(Limits::default());
        p.set(1, b"all");
        let (me, other) = (MemberId(1), MemberId(2));
        let mut out = Out::default();
        let second = membership(PeerId(3), other.0, true);
        p.server.moved(p.now, second, &mut out);
        let key = u32::from_be_bytes(*b"KEY!");
        let to = |p: &mut Pair, value: &[u8], who: &[MemberId]| {
            p.server.set_for(ROOM, key, value, who).unwrap();
        };
        let quiet = |sends: &Sends| {
            let said = |what: &[u8]| {
                (sends.iter()).any(|s| s.0 == CLIENT && s.2.windows(what.len()).any(|w| w == what))
            };
            !said(b"KEY!") && !said(b"secret")
        };
        // In the snapshot, also while it changes, and after it.
        to(&mut p, b"secret 1", &[other]);
        let asked = p.join(me.0);
        p.deliver(&asked);
        let first = p.tick();
        to(&mut p, b"secret 2", &[other]);
        let (all, heard) = p.settle(first);
        assert!(quiet(&all));
        assert_eq!(heard, [event(1, Some(b"all"))]);
        to(&mut p, b"secret 3", &[other]);
        // Not even a packet, or its timing would tell.
        let (all, _) = p.settle(vec![]);
        assert!(all.is_empty(), "{all:?}");
        p.server.remove(ROOM, key).unwrap();
        assert!(p.settle(vec![]).0.is_empty());

        // It turns up, goes on, and turns away, without a change of the value for the last.
        to(&mut p, b"secret 4", &[other]);
        to(&mut p, b"secret 4", &[me, other]);
        assert_eq!(p.settle(vec![]).1, [event(key, Some(b"secret 4"))]);
        to(&mut p, b"secret 4", &[me]);
        assert!(p.settle(vec![]).0.is_empty(), "nothing is new to this one");
        to(&mut p, b"secret 4", &[other]);
        let (all, heard) = p.settle(vec![]);
        assert_eq!(heard, [event(key, None)]);
        assert!(all.iter().all(|s| !s.2.windows(6).any(|w| w == b"secret")));
        // Who is not here is nobody, also when somebody gets that number later.
        to(&mut p, b"secret 5", &[MemberId(9)]);
        let mut out = Out::default();
        p.server
            .moved(p.now, membership(CLIENT, me.0, false), &mut out);
        p.client
            .moved(p.now, membership(SERVER, me.0, false), &mut out);
        let asked = p.join(9);
        assert!(quiet(&p.settle(asked).0));
        let Side::Server(s) = &p.server.0 else {
            panic!()
        };
        assert_eq!(s.rooms[&ROOM].ids, BTreeSet::from([2, 9]));
    }

    /// `cargo test -p velark-kit --release --lib report_state -- --ignored --nocapture`:
    /// things that walk about in a square world, each a key that all see or only who is near.
    #[test]
    #[ignore = "prints a table"]
    fn report_state() {
        println!(
            "| members | things | sees | kB/s each | kB/s of the server | CPU of the server |"
        );
        println!("| --: | --: | --: | --: | --: | --: |");
        for (members, things) in [(20u32, 20u32), (100, 100), (100, 1000), (300, 300)] {
            for near in [false, true] {
                let limits = Limits::default();
                let mut server = State::new(Role::Server, &limits);
                let now = Instant::now();
                let mut out = Out::default();
                for m in 1..=members {
                    server.moved(now, membership(PeerId(m.into()), m, true), &mut out);
                    let ask = [&ROOM.0.to_be_bytes()[..], &1u32.to_be_bytes(), &[0; 12]].concat();
                    let from = PeerId(m.into());
                    assert!(server.receive(now, from, ACK, &ask, &mut out).is_ok());
                }
                let mut dice = 7u64;
                let mut roll = || {
                    dice ^= dice << 13;
                    dice ^= dice >> 7;
                    dice ^= dice << 17;
                    (dice >> 11) as f32 / (1u64 << 53) as f32
                };
                let mut at: Vec<_> = (0..things).map(|_| (roll(), roll())).collect();
                let (mut bytes, mut sees) = (0, 0);
                let mut got = vec![0u32; members as usize + 1];
                let mut busy = Duration::ZERO;
                let ticks = 200u32;
                for tick in 0..ticks {
                    for (x, y) in &mut at {
                        *x = (*x + (roll() - 0.5) * 0.01).clamp(0.0, 1.0);
                        *y = (*y + (roll() - 0.5) * 0.01).clamp(0.0, 1.0);
                    }
                    let now = now + tick * Duration::from_millis(50);
                    let begun = Instant::now();
                    for (key, &(x, y)) in at.iter().enumerate() {
                        let mut value = [0; 20];
                        value[..4].copy_from_slice(&x.to_be_bytes());
                        value[4..8].copy_from_slice(&y.to_be_bytes());
                        let key = key as u32;
                        if !near {
                            sees += members;
                            server.set(ROOM, key, &value).unwrap();
                            continue;
                        }
                        // A member is where the thing with its number is.
                        let close: Vec<_> = (1..=members)
                            .filter(|&m| {
                                let (a, b) = at[m as usize - 1];
                                (a - x).powi(2) + (b - y).powi(2) < 0.18f32.powi(2)
                            })
                            .map(MemberId)
                            .collect();
                        sees += close.len() as u32;
                        server.set_for(ROOM, key, &value, &close).unwrap();
                    }
                    let mut out = Out::default();
                    server.tick(now, &mut out);
                    // Everything arrives at once.
                    let mut upto = BTreeMap::new();
                    for (to, channel, message) in out.sends {
                        // After the first ticks, which hold the snapshots.
                        bytes += if tick < 5 { 0 } else { message.len() };
                        got[to.0 as usize] += u32::from(channel == Channel::Bulk);
                        let end = if channel == Channel::Bulk { 7 } else { 15 };
                        let version = u64::from_be_bytes(message[end..end + 8].try_into().unwrap());
                        let known = upto.entry(to).or_insert(version);
                        *known = version.max(*known);
                    }
                    for (from, version) in upto {
                        let mut ack = ROOM.0.to_be_bytes().to_vec();
                        ack.extend(1u32.to_be_bytes());
                        ack.extend(version.to_be_bytes());
                        ack.extend(got[from.0 as usize].to_be_bytes());
                        let mut out = Out::default();
                        assert!(server.receive(now, from, ACK, &ack, &mut out).is_ok());
                    }
                    busy += begun.elapsed();
                }
                let seconds = f64::from(ticks - 5) / 20.0;
                let all = bytes as f64 / 1000.0 / seconds;
                println!(
                    "| {members} | {things} | {:.0} | {:.1} | {all:.0} | {:.1} % |",
                    f64::from(sees) / f64::from(ticks * members),
                    all / f64::from(members),
                    busy.as_secs_f64() / f64::from(ticks) * 20.0 * 100.0,
                );
            }
        }
    }

    #[test]
    fn removals_that_somebody_never_saw_do_not_cost_them_a_snapshot() {
        let mut p = Pair::new(Limits {
            state_removals: 3,
            ..Limits::default()
        });
        p.set(1, b"all");
        let asked = p.join(1);
        p.settle(asked);
        for key in 10..50 {
            p.server.set_for(ROOM, key, b"x", &[]).unwrap();
        }
        for key in 10..50 {
            p.server.remove(ROOM, key).unwrap();
        }
        assert!(p.settle(vec![]).0.is_empty());
        p.set(1, b"new");
        let (all, heard) = p.settle(vec![]);
        assert_eq!(heard, [event(1, Some(b"new"))]);
        assert!(all.iter().all(|s| s.1 == Channel::State), "{all:?}");
    }

    #[test]
    fn turns_that_nobody_asks_for_are_not_kept_for_good() {
        let mut p = Pair::new(Limits {
            state_removals: 10,
            ..Limits::default()
        });
        let asked = p.join(1);
        p.settle(asked);
        for key in 0..500 {
            p.server.set_for(ROOM, key, b"x", &[MemberId(1)]).unwrap();
            p.server.set_for(ROOM, key, b"x", &[]).unwrap();
            p.server.remove(ROOM, key).unwrap();
        }
        p.server.set_for(ROOM, 7, b"y", &[MemberId(1)]).unwrap();
        let Side::Server(s) = &p.server.0 else {
            panic!()
        };
        let table = &s.rooms[&ROOM];
        let turned = &table.members[&CLIENT].turned;
        assert!(turned.log.len() <= 10 && turned.keys.len() <= 10);
        assert!(table.slots.len() <= 11);
        assert_eq!(p.settle(vec![]).1, [event(7, Some(b"y"))]);
        let Side::Server(s) = &p.server.0 else {
            panic!()
        };
        let turned = &s.rooms[&ROOM].members[&CLIENT].turned;
        assert!(turned.log.is_empty() && turned.keys.is_empty());
    }

    #[test]
    fn a_key_that_turns_away_from_a_slow_member_goes_and_does_not_leak() {
        let mut p = Pair::new(Limits::default());
        let me = [MemberId(1)];
        let asked = p.join(1);
        p.settle(asked);
        let to = |p: &mut Pair, key: u32, value: &[u8], who: &[MemberId]| {
            p.server.set_for(ROOM, key, value, who).unwrap();
        };
        to(&mut p, 1, b"seen", &me);
        to(&mut p, 2, b"none", &[]);
        p.settle(vec![]);
        // Far more than goes at once, so the rest waits in line.
        (100..200).for_each(|k| p.set(k, &big(k, 0)));
        to(&mut p, 3, b"soon hidden", &me);
        let first = p.tick();
        to(&mut p, 1, b"seen", &[]);
        to(&mut p, 2, b"none", &me);
        to(&mut p, 3, b"soon hidden", &[]);
        let (all, _) = p.settle(first);
        assert_eq!(p.client.get(ROOM, 1), None);
        assert_eq!(p.client.get(ROOM, 2), Some(&b"none"[..]));
        assert_eq!(p.client.get(ROOM, 3), None);
        assert_eq!(p.client.get(ROOM, 199), Some(&big(199, 0)[..]));
        assert!(all.iter().all(|s| !s.2.windows(4).any(|w| w == b"soon")));
    }

    #[test]
    fn what_a_silent_member_is_owed_stays_within_limits() {
        let mut p = Pair::new(Limits {
            state_keys: 100,
            state_removals: 10,
            ..Limits::default()
        });
        let asked = p.join(1);
        p.settle(asked);
        let owed = |p: &Pair| {
            let Side::Server(s) = &p.server.0 else {
                panic!()
            };
            let member = &s.rooms[&ROOM].members[&CLIENT];
            member.pace.owed.as_ref().map_or(0, |o| o.keys.len())
        };
        (0..60).for_each(|k| p.set(k, &big(k, 0)));
        p.tick();
        assert!(owed(&p) > 0, "too much for one message");
        // What is reliable comes in the end, and nothing else.
        let mut late = vec![];
        for key in 100..5000 {
            p.set(key, b"x");
            p.server.remove(ROOM, key).unwrap();
            if key % 50 == 0 {
                late.extend(p.tick().into_iter().filter(|s| s.1 == Channel::Bulk));
                assert!(owed(&p) <= 110 + 50, "{}", owed(&p));
            }
        }
        p.set(7, b"last");
        p.settle(late);
        assert_eq!(p.client.get(ROOM, 7), Some(&b"last"[..]));
        assert_eq!(p.client.get(ROOM, 59), Some(&big(59, 0)[..]));
        assert_eq!(p.client.get(ROOM, 4999), None);
        assert_eq!(owed(&p), 0);
    }

    #[test]
    fn a_client_asks_again_until_the_state_is_there() {
        let mut p = Pair::new(Limits::default());
        p.set(1, b"a");
        // The server has not heard of the membership yet.
        let mut out = Out::default();
        p.client.moved(p.now, membership(SERVER, 1, true), &mut out);
        let (back, _) = p.deliver(&out.sends);
        assert!(back.is_empty());
        let again = p.tick();
        assert_eq!(again.len(), 1, "it repeats the question");
        p.server.moved(p.now, membership(CLIENT, 1, true), &mut out);
        let (_, heard) = p.settle(again);
        assert_eq!(heard, [event(1, Some(b"a"))]);
    }

    #[test]
    fn a_snapshot_is_not_sent_again_while_it_is_on_the_way() {
        let mut p = Pair::new(Limits::default());
        for key in 0..1000 {
            p.set(key, &big(key, 0));
        }
        let asked = p.join(1);
        p.deliver(&asked);
        let bulk = |sends: &Sends| sends.iter().filter(|s| s.1 == Channel::Bulk).count();
        assert_eq!(bulk(&p.tick()), WINDOW as usize);
        for _ in 0..20 {
            assert_eq!(bulk(&p.tick()), 0);
        }
    }

    #[test]
    fn a_snapshot_never_holds_more_than_the_room_may() {
        let mut p = Pair::new(Limits {
            state_bytes: 200 * MAX_VALUE,
            ..Limits::default()
        });
        (0..200).for_each(|k| p.set(k, &big(k, 0)));
        let asked = p.join(1);
        p.deliver(&asked);
        let first = p.tick();
        // While the first parts are on the way, what they hold moves to keys still to come.
        for k in 0..100 {
            p.server.remove(ROOM, k).unwrap();
            p.set(k + 200, &big(k, 1));
        }
        p.settle(first);
        assert_eq!(p.client.get(ROOM, 0), None);
        assert_eq!(p.client.get(ROOM, 299), Some(&big(99, 1)[..]));
    }

    #[test]
    fn an_update_holds_only_what_changed() {
        let mut p = Pair::new(Limits::default());
        for key in 0..4096 {
            p.set(key, b"value");
        }
        let asked = p.join(1);
        p.settle(asked);
        p.set(9, b"other");
        let sends = p.tick();
        assert_eq!(sends.len(), 1);
        assert_eq!(sends[0].2.len(), 23 + 6 + 5);
    }

    #[test]
    fn a_server_ticks_no_more_often_than_it_was_told_to() {
        let mut p = Pair::new(Limits {
            state_rate: 4,
            ..Limits::default()
        });
        p.join(1);
        let asked = p.join(2);
        p.deliver(&asked);
        let mut out = Out::default();
        let start = p.now;
        let next = p.server.tick(start, &mut out);
        assert_eq!(next, Some(start + Duration::from_millis(250)));
        out.sends.clear();
        let early = start + Duration::from_millis(249);
        assert_eq!(p.server.tick(early, &mut out), next);
        assert!(out.sends.is_empty());
        p.server.tick(start + Duration::from_millis(250), &mut out);
        assert!(!out.sends.is_empty());
    }

    #[test]
    fn a_late_timer_does_not_delay_the_ticks_after_it() {
        let mut p = Pair::new(Limits {
            state_rate: 4,
            ..Limits::default()
        });
        p.join(1);
        let asked = p.join(2);
        p.deliver(&asked);
        let mut out = Out::default();
        let start = p.now;
        let mut tick = |ms| p.server.tick(start + Duration::from_millis(ms), &mut out);
        let at = |ms| Some(start + Duration::from_millis(ms));
        assert_eq!(tick(0), at(250));
        assert_eq!(tick(253), at(500));
        // Much later, what was missed is not made up for.
        assert_eq!(tick(900), at(1150));
    }

    #[test]
    fn set_refuses_what_is_over_a_limit() {
        let limits = Limits {
            state_keys: 3,
            state_bytes: 2000,
            ..Limits::default()
        };
        let mut p = Pair::new(limits);
        let server = &mut p.server;
        server.open(ROOM);
        assert_eq!(server.set(ROOM, 0, &[0; 1025]), Err(StateError::TooLarge));
        server.set(ROOM, 0, &[0; 1024]).unwrap();
        server.set(ROOM, 1, &[0; 900]).unwrap();
        assert_eq!(server.set(ROOM, 2, &[0; 77]), Err(StateError::Full));
        server.set(ROOM, 2, &[0; 76]).unwrap();
        assert_eq!(server.set(ROOM, 3, &[]), Err(StateError::TooManyKeys));
        // Replacing and removing make room.
        server.set(ROOM, 0, &[1; 1000]).unwrap();
        server.remove(ROOM, 1).unwrap();
        server.set(ROOM, 3, &[0; 900]).unwrap();
        assert_eq!(p.client.set(ROOM, 0, b""), Err(StateError::NotServer));
        assert_eq!(p.client.remove(ROOM, 0), Err(StateError::NotServer));
    }

    fn part(at: u64, flags: u8, entries: &[(u32, u16)]) -> Vec<u8> {
        let mut message = header(SNAPSHOT, ROOM, 1);
        message.extend(at.to_be_bytes());
        message.push(flags);
        for &(key, length) in entries {
            let value = vec![0; if length == KEEP { 0 } else { length.into() }];
            entry(&mut message, key, length, &value);
        }
        message
    }
    fn refuses(state: &mut State, message: &[u8]) -> bool {
        let mut out = Out::default();
        state
            .receive(Instant::now(), CLIENT, message[0], &message[1..], &mut out)
            .is_err()
    }

    #[test]
    fn a_client_keeps_no_more_than_a_room_may_hold() {
        let limits = Limits {
            state_keys: 4,
            state_bytes: 100,
            ..Limits::default()
        };
        for hostile in [
            part(5, FIRST, &[(0, 0), (1, 0), (2, 0), (3, 0), (4, 0)]),
            part(5, FIRST, &[(0, 60), (1, 41)]),
        ] {
            let mut p = Pair::new(limits);
            p.join(1);
            assert!(refuses(&mut p.client, &hostile));
        }
        // Updates without end are not kept either. The client starts over instead.
        let mut p = Pair::new(limits);
        p.join(1);
        assert!(!refuses(&mut p.client, &part(5, FIRST | LAST, &[])));
        let mut flood = header(UPDATE, ROOM, 1);
        flood.extend(5u64.to_be_bytes());
        flood.extend(6u64.to_be_bytes());
        for key in 0..1000 {
            entry(&mut flood, key, 1, b"x");
        }
        assert!(!refuses(&mut p.client, &flood));
        let Side::Client(c) = &p.client.0 else {
            panic!("not a client");
        };
        assert!(c.rooms[&ROOM].map.values.len() <= 9);
        assert_eq!((c.rooms[&ROOM].applied, c.rooms[&ROOM].nonce), (0, 2));
    }

    #[test]
    fn an_honest_server_near_the_limit_is_not_refused() {
        let limits = Limits {
            state_keys: 4,
            ..Limits::default()
        };
        let mut p = Pair::new(limits);
        (0..4).for_each(|k| p.set(k, b"a"));
        let asked = p.join(1);
        p.settle(asked);
        // All keys are replaced by others.
        for k in 0..4 {
            p.server.remove(ROOM, k).unwrap();
            p.set(k + 10, b"b");
        }
        let sends = p.tick();
        p.settle(sends);
        assert_eq!(p.client.get(ROOM, 13), Some(&b"b"[..]));
        assert_eq!(p.client.get(ROOM, 0), None);
    }

    #[test]
    fn malformed_messages_and_wrong_directions_are_violations() {
        let mut p = Pair::new(Limits::default());
        let asked = p.join(1);
        let ack = asked[0].2.clone();
        assert!(!refuses(&mut p.server, &ack));
        for n in 1..ack.len() {
            assert!(refuses(&mut p.server, &ack[..n]), "ack of {n}");
        }
        assert!(refuses(&mut p.server, &[&ack[..], &[0]].concat()));
        // A version that was never given out, and parts that were never sent.
        for (at, byte) in [(14, 9), (18, 1)] {
            let mut lie = ack.clone();
            lie[at] = byte;
            assert!(refuses(&mut p.server, &lie), "byte {at}");
        }

        let good = part(5, FIRST, &[(1, 3), (2, KEEP)]);
        let mut update = header(UPDATE, ROOM, 1);
        update.extend(5u64.to_be_bytes());
        update.extend(9u64.to_be_bytes());
        let empty = update.len();
        entry(&mut update, 1, 3, b"abc");
        entry(&mut update, 2, REMOVED, b"");
        // Cuts between entries leave a message that is shorter but fine.
        for (message, fine) in [(&good, [16, 25, 31]), (&update, [empty, 32, 38])] {
            for n in 1..message.len() {
                p = Pair::new(Limits::default());
                p.join(1);
                let cut = &message[..n];
                assert_eq!(refuses(&mut p.client, cut), !fine.contains(&n), "{n}");
            }
        }

        let mut long = header(UPDATE, ROOM, 1);
        long.extend([0; 16]);
        entry(&mut long, 1, 1025, &[0; 1025]);
        let mut backwards = header(UPDATE, ROOM, 1);
        backwards.extend(2u64.to_be_bytes());
        backwards.extend(1u64.to_be_bytes());
        for bad in [
            long,
            backwards,
            part(0, FIRST, &[]),
            part(5, 4, &[]),
            part(5, LAST, &[]),
            part(5, FIRST, &[(1, REMOVED - 2)]),
            ack.clone(),
            vec![0x23, 0, 0],
        ] {
            p = Pair::new(Limits::default());
            p.join(1);
            assert!(refuses(&mut p.client, &bad), "{bad:?}");
        }
        // Only the server says what the state is.
        assert!(refuses(&mut p.server, &good));
        assert!(refuses(&mut p.server, &update));
    }

    #[test]
    fn a_member_that_vanished_is_forgotten_with_its_room() {
        let mut p = Pair::new(Limits::default());
        p.set(1, b"a");
        p.join(1);
        p.server.gone(p.now, CLIENT, &mut Out::default());
        let Side::Server(s) = &p.server.0 else {
            panic!("not the server");
        };
        assert!(s.rooms.is_empty() && s.flights.is_empty());
        // Nor can an old handle bring it back, for a later room with this id to find.
        assert_eq!(p.server.set(ROOM, 1, b"a"), Err(StateError::Gone));
        assert_eq!(p.server.get(ROOM, 1), None);
    }

    #[tokio::test]
    async fn a_room_reads_back_what_it_set() {
        let (handle, mut commands) = Handle::new();
        tokio::spawn(async move {
            let mut hub = Hub::new(Role::Server, &Limits::default());
            hub.with(Instant::now(), |p, _, _| {
                p.rooms.test_room(ROOM);
                p.state.open(ROOM);
            });
            while let Some(command) = commands.recv().await {
                command(&mut hub);
            }
        });
        let room = Room { id: ROOM, handle };
        room.set(1, b"a").await.unwrap();
        assert_eq!(room.get(1).await.unwrap(), Some(b"a".to_vec()));
        room.remove(1).await.unwrap();
        assert_eq!(room.get(1).await.unwrap(), None);
        assert_eq!(room.set(1, &[0; 2000]).await, Err(StateError::TooLarge));
        // To nobody at all, the server still has it.
        room.set_for(2, b"b", &[]).await.unwrap();
        assert_eq!(room.get(2).await.unwrap(), Some(b"b".to_vec()));
    }
}
