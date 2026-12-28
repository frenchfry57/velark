//! Packet and frame layout. Every decoder is total: hostile input yields `None`.

/// Datagrams start at this size, which every IPv6 path carries. Handshakes keep it.
pub(crate) const BASE_DATAGRAM: usize = 1200;
/// What fits an Ethernet path. Every reliable segment fits a datagram of this size.
pub(crate) const ORDINARY: usize = 1452;
/// Largest UDP payload ever sent or accepted, for paths with jumbo frames.
pub const MAX_DATAGRAM: usize = 8952;
/// Application bytes in one fragment of an unreliable message, and in a reliable
/// segment while datagrams have their first size. Larger messages are split.
pub const MAX_FRAGMENT: usize = 1120;
/// Longest reliable segment. It fills a datagram on an ordinary Ethernet path.
pub(crate) const MAX_SEGMENT: usize = 1400;

/// Longest header of a data packet: type, session id, packet number.
pub(crate) const HEADER: usize = 9;
/// The same with only the low 16 bits of the packet number.
pub(crate) const SHORT_HEADER: usize = 7;
pub(crate) const TAG: usize = 16;
/// End of the plaintext area of a datagram that any path carries.
pub(crate) const PLAIN_END: usize = BASE_DATAGRAM - TAG;

pub(crate) const PKT_INIT: u8 = 1;
pub(crate) const PKT_COOKIE: u8 = 2;
pub(crate) const PKT_RESPONSE: u8 = 3;
pub(crate) const PKT_DATA: u8 = 0x40;
pub(crate) const PKT_DATA_SHORT: u8 = 0x41;

pub(crate) const F_PING: u8 = 1;
pub(crate) const F_CLOSE: u8 = 2;
pub(crate) const F_ACK: u8 = 3;
/// Prove that the peer receives at a new address. Both carry the same token.
pub(crate) const F_PATH_CHALLENGE: u8 = 4;
pub(crate) const F_PATH_RESPONSE: u8 = 5;
/// The sender expects the next packet to reveal a loss of this one, so that an acknowledgement
/// can wait longer.
pub(crate) const F_LAZY: u8 = 6;
/// A sum of small frames from earlier packets, see `shield`.
pub(crate) const F_REPAIR: u8 = 7;
/// Packets that got lost but whose small frames were rebuilt.
pub(crate) const F_REBUILT: u8 = 8;
/// An acknowledgement of recent packets. The low two bits give the size of its bitmap.
pub(crate) const F_SHORT_ACK: u8 = 0x40;
pub(crate) type PathToken = [u8; 8];
/// Data frame types are `mode << 4 | flags`. A reliable channel that delivers in any order
/// tells the segments that start a message from those that continue one.
pub(crate) const LOOSE_START: u8 = 5;
pub(crate) const LOOSE_REST: u8 = 6;
pub(crate) const HAS_LEN: u8 = 1;
/// Unreliable: a fragment header follows. Reliable: more segments of this message follow.
pub(crate) const FRAG: u8 = 2;
/// Unreliable: a parity header follows and the payload is redundancy.
/// Reliable: a header follows and the payload is one half of a segment.
pub(crate) const PARITY: u8 = 4;

/// The sequence number has only its low 16 bits.
pub(crate) const SHORT_SEQ: u8 = 8;
/// Longer payloads need two bytes for their length.
const ONE_BYTE: usize = 0x80;
/// Microseconds per unit of delay in a short acknowledgement.
const DELAY_UNIT: u32 = 4;

const HALF_MORE: u8 = PARITY | FRAG;

pub(crate) const ACK_WORDS: usize = 4;
pub(crate) const MIN_ACK: usize = 18;
pub(crate) const MAX_ACK: usize = 10 + 8 * ACK_WORDS;
/// Messages up to this size are protected by sums over several packets, see `shield`.
pub(crate) const MAX_SMALL: usize = 300;
/// Most bytes of small frames in one packet that such a sum covers, and the longest sum.
pub(crate) const MAX_COVERED: usize = 640;
pub(crate) const MAX_SUM: usize = 2 + MAX_COVERED;
/// Largest data frame header: type, channel, sequence, row, count, last length, length.
pub(crate) const MAX_DATA_HEADER: usize = 13;

const _: () = assert!(HEADER + MAX_ACK + MAX_DATA_HEADER + MAX_FRAGMENT <= PLAIN_END);

/// Recover a full counter from its low 32 bits, choosing the value closest to `near`.
pub(crate) fn expand(low: u32, near: u64) -> Option<u64> {
    let diff = low.wrapping_sub(near as u32) as i32;
    near.checked_add_signed(diff.into())
}

/// The same from the low 16 bits.
pub(crate) fn expand_short(low: u16, near: u64) -> Option<u64> {
    let diff = low.wrapping_sub(near as u16) as i16;
    near.checked_add_signed(diff.into())
}
/// Whether the low 16 bits name `number` to a peer that expects something from `known` up
/// to what was sent last. Late packets are at most 960 behind, with up to 12 frames each,
/// so half of the possible 32768 is left for them.
pub(crate) fn short_enough(number: u32, known: u32) -> bool {
    (number.wrapping_sub(known) as i32).unsigned_abs() < 1 << 14
}

pub(crate) struct Reader<'a>(pub &'a [u8]);
impl<'a> Reader<'a> {
    pub fn bytes(&mut self, n: usize) -> Option<&'a [u8]> {
        let (head, tail) = self.0.split_at_checked(n)?;
        self.0 = tail;
        Some(head)
    }
    pub fn array<const N: usize>(&mut self) -> Option<[u8; N]> {
        self.bytes(N)?.try_into().ok()
    }
    pub fn u8(&mut self) -> Option<u8> {
        self.array::<1>().map(|b| b[0])
    }
    pub fn u16(&mut self) -> Option<u16> {
        self.array().map(u16::from_be_bytes)
    }
    /// A length: one byte below 128, else two with the highest bit set.
    pub fn len(&mut self) -> Option<usize> {
        let first = self.u8()? as usize;
        if first < ONE_BYTE {
            return Some(first);
        }
        Some((first & 0x7f) << 8 | self.u8()? as usize)
    }
    pub fn u64(&mut self) -> Option<u64> {
        self.array().map(u64::from_be_bytes)
    }
}

/// Appends to a caller-sized datagram buffer. Callers check `room` first.
pub(crate) struct Writer<'a> {
    pub buf: &'a mut [u8],
    pub at: usize,
    /// Where the plaintext must end.
    pub end: usize,
}
impl Writer<'_> {
    pub fn room(&self) -> usize {
        self.end.saturating_sub(self.at)
    }
    /// At most 32767.
    pub fn put_len(&mut self, n: usize) {
        if n < ONE_BYTE {
            self.put(&[n as u8]);
        } else {
            self.put(&[0x80 | (n >> 8) as u8, n as u8]);
        }
    }
    pub fn put(&mut self, b: &[u8]) {
        self.buf[self.at..self.at + b.len()].copy_from_slice(b);
        self.at += b.len();
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Shard {
    /// Fragment `index` of `count`.
    Data { index: u16, count: u16 },
    /// Parity over all `count` fragments, the last of which has `last_len` bytes.
    Parity { row: u8, count: u16, last_len: u16 },
    /// One half of a reliable segment of `total` bytes that is too long for the path.
    Half { second: bool, total: u16 },
}
impl Shard {
    pub fn count(self) -> u16 {
        match self {
            Self::Data { count, .. } | Self::Parity { count, .. } => count,
            Self::Half { .. } => 2,
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Data<'a> {
    pub mode: u8,
    pub channel: u8,
    pub seq: u32,
    /// Only the low 16 bits of `seq` travel, and count.
    pub short: bool,
    /// Which part of a fragmented unreliable message this is.
    pub shard: Option<Shard>,
    /// Reliable message continues in the next segment.
    pub more: bool,
    pub payload: &'a [u8],
}
impl Data<'_> {
    pub fn header_len(&self, with_len: bool) -> usize {
        let shard = match self.shard {
            None => 0,
            Some(Shard::Data { .. }) => 4,
            Some(Shard::Parity { .. }) => 5,
            Some(Shard::Half { .. }) => 3,
        };
        let len = match with_len {
            false => 0,
            true => 1 + usize::from(self.payload.len() >= ONE_BYTE),
        };
        2 + if self.short { 2 } else { 4 } + shard + len
    }
    /// The full sequence number, if `near` is close to it.
    #[inline(always)]
    pub fn number(&self, near: u64) -> Option<u64> {
        match self.short {
            true => expand_short(self.seq as u16, near),
            false => expand(self.seq, near),
        }
    }
    /// Small and whole, so that `shield` protects it.
    pub fn small(&self) -> bool {
        self.shard.is_none() && self.payload.len() <= MAX_SMALL
    }
    /// Write an unfragmented message as the last frame of its packet, where the
    /// length is implied.
    #[inline]
    pub fn write_last(&self, w: &mut Writer<'_>) {
        self.head(w, 0);
        w.put(self.payload);
    }
    #[inline(always)]
    fn head(&self, w: &mut Writer<'_>, flags: u8) {
        let [a, b, c, d] = self.seq.to_be_bytes();
        let kind = self.mode << 4 | flags;
        match self.short {
            true => w.put(&[kind | SHORT_SEQ, self.channel, c, d]),
            false => w.put(&[kind, self.channel, a, b, c, d]),
        }
    }
    pub fn write(&self, w: &mut Writer<'_>, with_len: bool) {
        let flag = match self.shard {
            Some(Shard::Data { .. }) => FRAG,
            Some(Shard::Parity { .. }) => PARITY,
            Some(Shard::Half { .. }) if self.more => PARITY | FRAG,
            Some(Shard::Half { .. }) => PARITY,
            None if self.more => FRAG,
            None => 0,
        };
        self.head(w, flag | u8::from(with_len));
        match self.shard {
            None => {}
            Some(Shard::Data { index, count }) => {
                w.put(&index.to_be_bytes());
                w.put(&count.to_be_bytes());
            }
            Some(Shard::Parity {
                row,
                count,
                last_len,
            }) => {
                w.put(&[row]);
                w.put(&count.to_be_bytes());
                w.put(&last_len.to_be_bytes());
            }
            Some(Shard::Half { second, total }) => {
                w.put(&[u8::from(second)]);
                w.put(&total.to_be_bytes());
            }
        }
        if with_len {
            w.put_len(self.payload.len());
        }
        w.put(self.payload);
    }
}

/// A sum of small frames, see `shield`.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Repair<'a> {
    /// Selects the factors of the sum.
    pub row: u8,
    /// The newest packet in the sum is this far behind the one that carries it.
    pub back: u8,
    /// Bit `i` stands for the packet `i` before the newest. Bit 0 is always set.
    pub mask: u64,
    pub sum: &'a [u8],
}
impl Repair<'_> {
    /// Everything but the sum itself.
    pub fn head_len(mask: u64, len: usize) -> usize {
        let mask = if mask < 1 << 16 { 2 } else { 8 };
        4 + mask + usize::from(len >= ONE_BYTE)
    }
    /// Write all but the sum of `len` bytes. The highest bit of the row marks a long mask.
    pub fn write_head(row: u8, back: u8, mask: u64, len: usize, w: &mut Writer<'_>) {
        let bytes = mask.to_be_bytes();
        if mask < 1 << 16 {
            w.put(&[F_REPAIR, row, back, bytes[6], bytes[7]]);
        } else {
            w.put(&[F_REPAIR, row | 0x80, back]);
            w.put(&bytes);
        }
        w.put_len(len);
    }
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Ack {
    pub largest: u32,
    /// Only the low 16 bits of `largest` are known.
    pub short: bool,
    pub delay_us: u32,
    pub words: [u64; ACK_WORDS],
    pub len: usize,
}
impl Ack {
    /// Whether it reports our packet `pn`, which must have been sent.
    pub fn covers(&self, pn: u64) -> bool {
        let back = self.largest.wrapping_sub(pn as u32) as usize;
        back < 64 * ACK_WORDS && self.words[back / 64] >> (back % 64) & 1 == 1
    }
    /// Write an acknowledgement in as few bytes as it needs. `span` is the number of
    /// packets it has to report.
    #[inline(always)]
    pub fn write(&self, span: u64, w: &mut Writer<'_>) {
        let largest = self.largest.to_be_bytes();
        if self.len > 1 {
            let mut head = [F_ACK; 10];
            head[1..5].copy_from_slice(&largest);
            head[5..9].copy_from_slice(&self.delay_us.to_be_bytes());
            head[9] = self.len as u8;
            w.put(&head);
            for word in &self.words[..self.len] {
                w.put(&word.to_be_bytes());
            }
            return;
        }
        let size = match span {
            0..=8 => 0,
            9..=16 => 1,
            17..=32 => 2,
            _ => 3,
        };
        let delay = u16::try_from(self.delay_us / DELAY_UNIT).unwrap_or(u16::MAX);
        let [a, b] = delay.to_be_bytes();
        w.put(&[F_SHORT_ACK | size, largest[2], largest[3], a, b]);
        w.put(&self.words[0].to_le_bytes()[..1 << size]);
    }
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Frame<'a> {
    Ping,
    Close(u16),
    Ack(Ack),
    PathChallenge(PathToken),
    PathResponse(PathToken),
    Lazy,
    Repair(Repair<'a>),
    /// Low bits of the newest rebuilt packet, and a bitmap of it and those before.
    Rebuilt(u16, u16),
    Data(Data<'a>),
}

#[inline(always)]
pub(crate) fn read_frame<'a>(r: &mut Reader<'a>) -> Option<Frame<'a>> {
    let kind = r.u8()?;
    Some(match kind {
        F_PING => Frame::Ping,
        F_CLOSE => Frame::Close(r.u16()?),
        F_PATH_CHALLENGE => Frame::PathChallenge(r.array()?),
        F_PATH_RESPONSE => Frame::PathResponse(r.array()?),
        F_LAZY => Frame::Lazy,
        F_REPAIR => {
            let (row, back) = (r.u8()?, r.u8()?);
            let mask = match row & 0x80 {
                0 => r.u16()?.into(),
                _ => r.u64()?,
            };
            let n = r.len()?;
            if back == 0 || mask & 1 == 0 || !(2..=MAX_SUM).contains(&n) {
                return None;
            }
            Frame::Repair(Repair {
                row: row & 0x7f,
                back,
                mask,
                sum: r.bytes(n)?,
            })
        }
        F_REBUILT => Frame::Rebuilt(r.u16()?, r.u16()?),
        F_ACK => {
            let [a, b, c, d, e, f, g, h, len] = r.array()?;
            let len = len as usize;
            let mut words = [0; ACK_WORDS];
            if len == 0 || len > ACK_WORDS {
                return None;
            }
            words[0] = r.u64()?;
            for w in &mut words[1..len] {
                *w = r.u64()?;
            }
            Frame::Ack(Ack {
                largest: u32::from_be_bytes([a, b, c, d]),
                short: false,
                delay_us: u32::from_be_bytes([e, f, g, h]),
                words,
                len,
            })
        }
        0x40..=0x43 => {
            let (largest, delay) = (r.u16()?, r.u16()?);
            let mut word = [0; 8];
            let bits = r.bytes(1 << (kind & 3))?;
            word[..bits.len()].copy_from_slice(bits);
            Frame::Ack(Ack {
                largest: largest.into(),
                short: true,
                delay_us: u32::from(delay) * DELAY_UNIT,
                words: [u64::from_le_bytes(word), 0, 0, 0],
                len: 1,
            })
        }
        0x10..=0x3f | 0x50..=0x6f => {
            let mode = kind >> 4;
            let reliable = mode >= 3;
            let channel = r.u8()?;
            let short = kind & SHORT_SEQ != 0;
            let seq = match short {
                true => r.u16()?.into(),
                false => u32::from_be_bytes(r.array()?),
            };
            let shard = match kind & (FRAG | PARITY) {
                FRAG if !reliable => Some(Shard::Data {
                    index: r.u16()?,
                    count: r.u16()?,
                }),
                PARITY if !reliable => Some(Shard::Parity {
                    row: r.u8()?,
                    count: r.u16()?,
                    last_len: r.u16()?,
                }),
                PARITY | HALF_MORE if reliable => Some(Shard::Half {
                    second: match r.u8()? {
                        0 => false,
                        1 => true,
                        _ => return None,
                    },
                    total: r.u16()?,
                }),
                0 | FRAG => None,
                _ => return None,
            };
            let n = if kind & HAS_LEN != 0 {
                r.len()?
            } else {
                r.0.len()
            };
            if n > if reliable { MAX_SEGMENT } else { MAX_FRAGMENT } {
                return None;
            }
            Frame::Data(Data {
                mode,
                channel,
                seq,
                short,
                shard,
                more: kind & FRAG != 0 && reliable,
                payload: r.bytes(n)?,
            })
        }
        _ => return None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn expands_across_wraps() {
        assert_eq!(expand(5, 0), Some(5));
        assert_eq!(expand(u32::MAX, 0), None);
        assert_eq!(expand(2, u64::from(u32::MAX)), Some((1 << 32) + 2));
        assert_eq!(expand(u32::MAX, 1 << 32), Some(u64::from(u32::MAX)));
        assert_eq!(expand(0, u64::MAX), None);
    }

    #[test]
    fn data_round_trips_in_every_shape() {
        for (mode, shard, more) in [
            (1, None, false),
            (2, Some(Shard::Data { index: 1, count: 3 }), false),
            (
                1,
                Some(Shard::Parity {
                    row: 1,
                    count: 3,
                    last_len: 5,
                }),
                false,
            ),
            (3, None, true),
            (
                3,
                Some(Shard::Half {
                    second: true,
                    total: 1300,
                }),
                true,
            ),
            (
                3,
                Some(Shard::Half {
                    second: false,
                    total: 1300,
                }),
                false,
            ),
            (3, None, false),
            (LOOSE_START, None, true),
            (LOOSE_REST, None, false),
        ] {
            for (with_len, short, len) in [
                (false, false, 5),
                (true, false, 127),
                (true, true, 128),
                (false, true, 700),
                (true, true, 1120),
            ] {
                let d = Data {
                    mode,
                    channel: 9,
                    seq: if short { 0x0304 } else { 0x0102_0304 },
                    short,
                    shard,
                    more,
                    payload: &vec![7; len],
                };
                let mut buf = [0; MAX_DATAGRAM];
                let mut w = Writer {
                    buf: &mut buf,
                    at: 0,
                    end: MAX_DATAGRAM,
                };
                d.write(&mut w, with_len);
                let n = w.at;
                assert_eq!(n, d.header_len(with_len) + len);
                let mut r = Reader(&buf[..n]);
                assert_eq!(read_frame(&mut r), Some(Frame::Data(d)));
                assert!(r.0.is_empty());
            }
        }
    }

    #[test]
    fn rejects_malformed_frames() {
        for bad in [
            &[][..],
            &[0],
            &[2, 0],
            &[4, 0, 0, 0, 0, 0, 0, 0],
            &[5],
            &[3, 0, 0, 0, 0, 0, 0, 0, 0, 0],
            &[3, 0, 0, 0, 0, 0, 0, 0, 0, 5],
            &[0x18, 0, 0],
            &[0x16, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0],
            &[0x14, 0, 0, 0, 0, 0, 0, 0, 2, 0],
            &[0x34, 0, 0, 0, 0, 0, 2, 5, 0, 1],
            &[0x34, 0, 0, 0, 0, 0, 1, 5],
            &[0x11, 0, 0, 0, 0, 0, 9, 1],
            &[0x11, 0, 0, 0, 0, 0, 0x80],
            &[0x19, 0, 0, 0, 9, 1],
            &[0x12, 0, 0, 0, 0, 0, 0],
            &[0x40, 0, 0, 0, 0],
            &[0x43, 0, 0, 0, 0, 1, 2, 3, 4],
            &[0x44, 0, 0, 0, 0, 0],
            &[0x54, 0, 0, 0, 0, 0, 2, 5, 0, 1],
            &[0x70, 0, 0, 0, 0, 0, 1],
            &[7, 0, 0, 0, 1, 2, 0, 0],
            &[7, 0, 1, 0, 2, 2, 0, 0],
            &[7, 0, 1, 0, 1, 1, 0],
            &[7, 0, 1, 0, 1, 3, 0, 0],
            &[8, 0, 0, 0],
        ] {
            assert_eq!(read_frame(&mut Reader(bad)), None, "{bad:?}");
        }
        let mut big = vec![0x10; 6];
        big.resize(6 + MAX_FRAGMENT + 1, 0);
        assert_eq!(read_frame(&mut Reader(&big)), None);
    }
}
