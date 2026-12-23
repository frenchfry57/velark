//! Delta-compressed state snapshots against an acknowledged baseline.
//!
//! The sender keeps the last `Config` window of snapshots and encodes each new
//! one against the newest the receiver has acknowledged. The receiver rebuilds
//! the full state and returns an acknowledgement. Payloads are ordinary
//! application bytes: send snapshots on a latest channel and acknowledgements
//! on a latest channel in the other direction. Use one `Encoder` and `Decoder`
//! pair per stream and replace both together. The byte format is in
//! `docs/snapshot.md`.
//!
//! ```
//! use velark::snapshot::{Ack, Config, Decoder, Encoder};
//!
//! let config = Config::new(32, 1000).unwrap();
//! let (mut tx, mut rx) = (Encoder::new(config), Decoder::new(config));
//! let mut state = vec![7u8; 900];
//!
//! let first = tx.encode(&state).unwrap();
//! let got = rx.decode(first.datagram(1100).unwrap()).unwrap();
//! assert_eq!(tx.acknowledge(&got.ack), Ack::Advanced);
//!
//! state[300] = 8;
//! let next = tx.encode(&state).unwrap();
//! assert_eq!(next.baseline(), Some(first.id()));
//! assert!(next.payload().len() < 24);
//! assert_eq!(rx.decode(next.payload()).unwrap().state, state);
//! ```
use crate::wire::MAX_PAYLOAD;
use bytes::Bytes;
use std::collections::VecDeque;

/// Largest configurable snapshot.
pub const MAX_SNAPSHOT: usize = 65535;
/// Largest configurable number of retained snapshots.
pub const MAX_WINDOW: usize = 1024;

const FULL: u8 = 0x10;
const DELTA: u8 = 0x11;
const ACK: u8 = 0x12;
const RESYNC: u8 = 0x13;
const FULL_HEADER: usize = 5;
/// Ending a literal costs two bytes, so shorter matches stay inside it.
const MIN_COPY: usize = 3;

/// Limits shared by both ends of one stream.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Config {
    window: usize,
    max_size: usize,
}
impl Config {
    /// `window` snapshots of at most `max_size` bytes are retained by each end.
    /// Both ends should use the same values. Choose a window that spans more
    /// than one round trip at the send rate.
    pub fn new(window: usize, max_size: usize) -> Option<Self> {
        ((1..=MAX_WINDOW).contains(&window) && (1..=MAX_SNAPSHOT).contains(&max_size))
            .then_some(Self { window, max_size })
    }
    /// Snapshots retained by each end.
    pub fn window(self) -> usize {
        self.window
    }
    /// Largest state either end accepts.
    pub fn max_size(self) -> usize {
        self.max_size
    }
}

/// A length above the limit that applies to it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Oversize {
    /// The refused length.
    pub len: usize,
    /// The most that was allowed.
    pub limit: usize,
}

/// One encoded snapshot, ready to send.
pub struct Encoded {
    id: u32,
    baseline: Option<u32>,
    payload: Vec<u8>,
}
impl Encoded {
    /// The id of this snapshot.
    pub fn id(&self) -> u32 {
        self.id
    }
    /// The snapshot this delta depends on, or None for a full snapshot.
    pub fn baseline(&self) -> Option<u32> {
        self.baseline
    }
    /// The complete encoding, which may exceed a datagram. A larger one can
    /// travel over a reliable control stream or another fragmenting path.
    pub fn payload(&self) -> &[u8] {
        &self.payload
    }
    /// The payload, if it fits one datagram. Pass the value of
    /// [crate::session::payload_limit]. Nothing is ever truncated.
    pub fn datagram(&self, limit: usize) -> Result<&[u8], Oversize> {
        let limit = limit.min(MAX_PAYLOAD);
        let len = self.payload.len();
        if len > limit {
            return Err(Oversize { len, limit });
        }
        Ok(&self.payload)
    }
}
impl std::fmt::Debug for Encoded {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Encoded")
            .field("id", &self.id)
            .field("baseline", &self.baseline)
            .field("bytes", &self.payload.len())
            .finish()
    }
}

/// What an incoming acknowledgement payload did to the encoder.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Ack {
    /// A newer baseline is now in use.
    Advanced,
    /// Not newer than the current baseline, or an outdated resync request.
    Stale,
    /// Never sent, already evicted, or the checksum does not match.
    Unknown,
    /// The receiver lacks the baseline. The next snapshot will be full.
    Resync,
    /// Not an acknowledgement or resync payload.
    Malformed,
}

struct Sent {
    checksum: u32,
    state: Bytes,
}

/// The sending half of a snapshot stream.
pub struct Encoder {
    config: Config,
    next: u32,
    /// Consecutive ids ending just before `next`.
    sent: VecDeque<Sent>,
    acked: Option<u32>,
}
impl Encoder {
    /// An empty history, numbering from zero.
    pub fn new(config: Config) -> Self {
        Self::with_first_id(config, 0)
    }
    /// Start numbering at `first`. Ids wrap after `u32::MAX`.
    pub fn with_first_id(config: Config, first: u32) -> Self {
        Self {
            config,
            next: first,
            sent: VecDeque::new(),
            acked: None,
        }
    }
    fn get(&self, id: u32) -> Option<&Sent> {
        let oldest = self.next.wrapping_sub(self.sent.len() as u32);
        self.sent.get(id.wrapping_sub(oldest) as usize)
    }
    /// The acknowledged snapshot the next encode can use.
    pub fn baseline(&self) -> Option<u32> {
        self.acked.filter(|&id| self.get(id).is_some())
    }
    /// Snapshots in the history.
    pub fn retained(&self) -> usize {
        self.sent.len()
    }
    /// State bytes in the history.
    pub fn retained_bytes(&self) -> usize {
        self.sent.iter().map(|s| s.state.len()).sum()
    }
    /// Record and encode the next snapshot. A delta is used only when it is
    /// smaller than the full encoding. A state above the configured maximum is
    /// refused and consumes no id.
    pub fn encode(&mut self, state: &[u8]) -> Result<Encoded, Oversize> {
        if state.len() > self.config.max_size {
            return Err(Oversize {
                len: state.len(),
                limit: self.config.max_size,
            });
        }
        let id = self.next;
        let checksum = checksum(state);
        let delta = self.baseline().and_then(|base| {
            let mut out = Vec::new();
            out.push(DELTA);
            out.extend(id.to_be_bytes());
            out.extend((id.wrapping_sub(base) as u16).to_be_bytes());
            out.extend((state.len() as u16).to_be_bytes());
            out.extend(checksum.to_be_bytes());
            diff(&self.get(base)?.state, state, &mut out);
            (out.len() < FULL_HEADER + state.len()).then_some((base, out))
        });
        let (baseline, payload) = match delta {
            Some((base, out)) => (Some(base), out),
            None => {
                let mut out = Vec::with_capacity(FULL_HEADER + state.len());
                out.push(FULL);
                out.extend(id.to_be_bytes());
                out.extend_from_slice(state);
                (None, out)
            }
        };
        if self.sent.len() == self.config.window {
            self.sent.pop_front();
        }
        self.sent.push_back(Sent {
            checksum,
            state: Bytes::copy_from_slice(state),
        });
        self.next = id.wrapping_add(1);
        // Forget an evicted baseline so that its id cannot match again later.
        self.acked = self.baseline();
        Ok(Encoded {
            id,
            baseline,
            payload,
        })
    }
    /// Apply an acknowledgement or resync payload from the peer.
    pub fn acknowledge(&mut self, payload: &[u8]) -> Ack {
        match *payload {
            [ACK, a, b, c, d, e, f, g, h] => {
                let id = u32::from_be_bytes([a, b, c, d]);
                let sum = u32::from_be_bytes([e, f, g, h]);
                if self.get(id).is_none_or(|s| s.checksum != sum) {
                    Ack::Unknown
                } else if self.baseline().is_some_and(|base| !newer(id, base)) {
                    Ack::Stale
                } else {
                    self.acked = Some(id);
                    Ack::Advanced
                }
            }
            [RESYNC, a, b, c, d] => {
                if self.acked == Some(u32::from_be_bytes([a, b, c, d])) {
                    self.acked = None;
                    Ack::Resync
                } else {
                    Ack::Stale
                }
            }
            _ => Ack::Malformed,
        }
    }
}
impl std::fmt::Debug for Encoder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Encoder")
            .field("next", &self.next)
            .field("baseline", &self.baseline())
            .field("retained", &self.sent.len())
            .finish_non_exhaustive()
    }
}

/// An accepted snapshot.
pub struct Update {
    /// The sender's id for this snapshot.
    pub id: u32,
    /// The complete rebuilt state.
    pub state: Bytes,
    /// Send this back to the encoder.
    pub ack: [u8; 9],
}
impl std::fmt::Debug for Update {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Update")
            .field("id", &self.id)
            .field("bytes", &self.state.len())
            .finish_non_exhaustive()
    }
}

/// Why a payload produced no state. The decoder is unchanged in every case.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Rejected {
    /// Not a valid snapshot payload.
    Malformed,
    /// The declared length is above the configured maximum.
    TooLarge,
    /// A duplicate, or older than the newest accepted snapshot.
    Stale,
    /// The delta names a snapshot this decoder does not hold.
    MissingBaseline(u32),
    /// The rebuilt state differs from the sender's. Carries the baseline id.
    Checksum(u32),
}
impl Rejected {
    /// A resync request to send back, when a full snapshot would repair this.
    pub fn reply(self) -> Option<[u8; 5]> {
        match self {
            Self::MissingBaseline(id) | Self::Checksum(id) => {
                let [a, b, c, d] = id.to_be_bytes();
                Some([RESYNC, a, b, c, d])
            }
            _ => None,
        }
    }
}

/// The receiving half of a snapshot stream.
pub struct Decoder {
    config: Config,
    /// Accepted snapshots, oldest first, all within `window` ids of the newest.
    held: VecDeque<(u32, Bytes)>,
}
impl Decoder {
    /// An empty history, which accepts any first id.
    pub fn new(config: Config) -> Self {
        Self {
            config,
            held: VecDeque::new(),
        }
    }
    /// Snapshots held as baselines.
    pub fn retained(&self) -> usize {
        self.held.len()
    }
    /// State bytes held as baselines.
    pub fn retained_bytes(&self) -> usize {
        self.held.iter().map(|(_, s)| s.len()).sum()
    }
    fn fresh(&self, id: u32) -> Result<(), Rejected> {
        match self.held.back() {
            Some(&(newest, _)) if !newer(id, newest) => Err(Rejected::Stale),
            _ => Ok(()),
        }
    }
    /// Rebuild the state in a full or delta payload. Only snapshots newer than
    /// the last accepted one are returned.
    pub fn decode(&mut self, payload: &[u8]) -> Result<Update, Rejected> {
        let mut input = payload;
        let [tag] = take(&mut input)?;
        let (id, state, sum) = match tag {
            FULL => {
                let id = u32::from_be_bytes(take(&mut input)?);
                self.fresh(id)?;
                if input.len() > self.config.max_size {
                    return Err(Rejected::TooLarge);
                }
                (id, Bytes::copy_from_slice(input), checksum(input))
            }
            DELTA => {
                let id = u32::from_be_bytes(take(&mut input)?);
                let distance = u16::from_be_bytes(take(&mut input)?);
                let len = usize::from(u16::from_be_bytes(take(&mut input)?));
                let sum = u32::from_be_bytes(take(&mut input)?);
                if !(1..=MAX_WINDOW).contains(&usize::from(distance)) {
                    return Err(Rejected::Malformed);
                }
                self.fresh(id)?;
                if len > self.config.max_size {
                    return Err(Rejected::TooLarge);
                }
                let base = id.wrapping_sub(u32::from(distance));
                let (_, old) = self
                    .held
                    .iter()
                    .rev()
                    .find(|(held, _)| *held == base)
                    .ok_or(Rejected::MissingBaseline(base))?;
                let state = patch(old, input, len).ok_or(Rejected::Malformed)?;
                if checksum(&state) != sum {
                    return Err(Rejected::Checksum(base));
                }
                (id, state.into(), sum)
            }
            _ => return Err(Rejected::Malformed),
        };
        let window = self.config.window as u32;
        while self
            .held
            .front()
            .is_some_and(|&(old, _)| id.wrapping_sub(old) >= window)
        {
            self.held.pop_front();
        }
        self.held.push_back((id, Bytes::clone(&state)));
        let mut ack = [ACK; 9];
        ack[1..5].copy_from_slice(&id.to_be_bytes());
        ack[5..].copy_from_slice(&sum.to_be_bytes());
        Ok(Update { id, state, ack })
    }
}
impl std::fmt::Debug for Decoder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Decoder")
            .field("newest", &self.held.back().map(|h| h.0))
            .field("retained", &self.held.len())
            .finish_non_exhaustive()
    }
}

/// Serial order for ids less than half the counter range apart.
fn newer(id: u32, than: u32) -> bool {
    (1..1 << 31).contains(&id.wrapping_sub(than))
}

/// 32-bit FNV-1a. It catches mismatched baselines and coding bugs, not attacks.
fn checksum(data: &[u8]) -> u32 {
    data.iter().fold(0x811c_9dc5, |hash, &byte| {
        (hash ^ u32::from(byte)).wrapping_mul(0x0100_0193)
    })
}

fn take<const N: usize>(input: &mut &[u8]) -> Result<[u8; N], Rejected> {
    let (head, rest) = input.split_first_chunk().ok_or(Rejected::Malformed)?;
    *input = rest;
    Ok(*head)
}

fn put_varint(mut value: usize, out: &mut Vec<u8>) {
    while value >= 0x80 {
        out.push(value as u8 | 0x80);
        value >>= 7;
    }
    out.push(value as u8);
}

/// Minimal unsigned LEB128 of at most three bytes.
fn varint(input: &mut &[u8]) -> Option<usize> {
    let mut value = 0;
    for shift in [0, 7, 14] {
        let (&byte, rest) = input.split_first()?;
        *input = rest;
        value |= usize::from(byte & 0x7f) << shift;
        if byte < 0x80 {
            return (shift == 0 || byte != 0).then_some(value);
        }
    }
    None
}

/// Append alternating copy and literal runs that turn `base` into `new`.
fn diff(base: &[u8], new: &[u8], out: &mut Vec<u8>) {
    let same = |i: usize| base.get(i) == Some(&new[i]);
    let mut pos = 0;
    while pos < new.len() {
        let start = pos;
        while pos < new.len() && same(pos) {
            pos += 1;
        }
        put_varint(pos - start, out);
        if pos == new.len() {
            break;
        }
        let mut end = pos + 1;
        let mut i = end;
        while i < new.len() && i - end < MIN_COPY {
            if !same(i) {
                end = i + 1;
            }
            i += 1;
        }
        put_varint(end - pos, out);
        out.extend_from_slice(&new[pos..end]);
        pos = end;
    }
}

/// Strict inverse of [diff]. `len` must already be within the configured limit.
fn patch(base: &[u8], mut ops: &[u8], len: usize) -> Option<Vec<u8>> {
    let mut out = Vec::with_capacity(len);
    while out.len() < len {
        let copy = varint(&mut ops)?;
        // Only the first copy may be empty, else two literals could be merged.
        if (copy == 0 && !out.is_empty()) || copy > len - out.len() {
            return None;
        }
        out.extend_from_slice(base.get(out.len()..out.len() + copy)?);
        if out.len() == len {
            break;
        }
        let literal = varint(&mut ops)?;
        if literal == 0 || literal > len - out.len() {
            return None;
        }
        let (bytes, rest) = ops.split_at_checked(literal)?;
        out.extend_from_slice(bytes);
        ops = rest;
    }
    ops.is_empty().then_some(out)
}
