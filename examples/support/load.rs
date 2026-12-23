//! The mixed workload offered to every transport, and the single scoreboard
//! that judges what each of them delivered.
use std::time::Duration;
use velark::profile::Profile;

/// Prefix identifying a fragment: stream, sample, index and count.
pub const PREFIX: usize = 8;
/// Largest datagram payload the workload produces.
pub const FRAGMENT: usize = 1000;

pub struct Stream {
    pub name: &'static str,
    pub channel: u8,
    /// Delivery mode, priority and local queue lifetime used by Velark.
    pub profile: Profile,
    /// End-to-end budget a sample must meet to be useful on any transport.
    pub deadline: Duration,
    pub period: Duration,
    size: usize,
    /// Every `keyframe`th sample is `keyframe_size` bytes.
    keyframe: u32,
    keyframe_size: usize,
}
impl Stream {
    pub fn size(&self, id: u32) -> usize {
        if self.keyframe > 0 && id.is_multiple_of(self.keyframe) {
            self.keyframe_size
        } else {
            self.size
        }
    }
    /// A replaceable stream: a sample older than one already delivered is useless.
    pub fn replaceable(&self) -> bool {
        self.profile.mode == velark::wire::Mode::Latest
    }
}

const fn stream(
    name: &'static str,
    channel: u8,
    profile: Profile,
    deadline_ms: u64,
    period_us: u64,
    size: usize,
) -> Stream {
    Stream {
        name,
        channel,
        profile,
        deadline: Duration::from_millis(deadline_ms),
        period: Duration::from_micros(period_us),
        size,
        keyframe: 0,
        keyframe_size: 0,
    }
}

pub const STREAMS: [Stream; 4] = [
    stream("state", 1, Profile::GAME_STATE, 100, 16_667, 128),
    stream("cursor", 2, Profile::CURSOR, 100, 8_000, 16),
    stream("voice", 3, Profile::VOICE, 150, 20_000, 160),
    Stream {
        keyframe: 30,
        keyframe_size: 12_000,
        ..stream("video", 4, Profile::VIDEO, 200, 33_333, 3600)
    },
];

/// One sample the application produces `at` this long after the run starts.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Sample {
    pub at: Duration,
    pub stream: usize,
    pub id: u32,
}

pub fn schedule(length: Duration) -> Vec<Sample> {
    let mut samples = Vec::new();
    for (stream, s) in STREAMS.iter().enumerate() {
        let mut id = 0;
        while s.period * id < length {
            samples.push(Sample {
                at: s.period * id,
                stream,
                id,
            });
            id += 1;
        }
    }
    samples.sort_by_key(|s| (s.at, s.stream));
    samples
}

/// The datagram payloads for one sample, identical for every transport.
pub fn fragments(stream: usize, id: u32) -> Vec<Vec<u8>> {
    let size = STREAMS[stream].size(id);
    let count = size.div_ceil(FRAGMENT);
    (0..count)
        .map(|index| {
            let mut out = vec![0x5a; (size - index * FRAGMENT).clamp(PREFIX, FRAGMENT)];
            out[0] = stream as u8;
            out[1] = 0;
            out[2..6].copy_from_slice(&id.to_be_bytes());
            out[6] = index as u8;
            out[7] = count as u8;
            out
        })
        .collect()
}

#[derive(Clone, Default)]
struct Record {
    sent: Option<Duration>,
    parts: u64,
    delay: Option<Duration>,
    superseded: bool,
}

/// Nearest-rank percentiles. `None` means the rank falls on a miss.
pub type Ranks = [Option<Duration>; 3];

#[derive(Debug, Default, PartialEq, Eq)]
pub struct Row {
    pub offered: usize,
    /// Every fragment reached the receiving application.
    pub delivered: usize,
    /// Delivered, not superseded and within the deadline.
    pub useful: usize,
    /// Delivered after a newer sample of a replaceable stream.
    pub superseded: usize,
    /// Over all offered samples; undelivered and superseded ones rank last.
    pub all: Ranks,
    /// Over delivered, current samples only.
    pub got: Ranks,
}

fn ranks(sorted: &[Duration], population: usize) -> Ranks {
    [50, 95, 99].map(|p| {
        let rank = (population * p).div_ceil(100);
        rank.checked_sub(1).and_then(|i| sorted.get(i).copied())
    })
}

/// Judges deliveries against the schedule. Times are durations since the run began.
pub struct Score {
    records: [Vec<Record>; 4],
    newest: [Option<u32>; 4],
}
impl Score {
    pub fn new(schedule: &[Sample]) -> Self {
        let mut records: [Vec<Record>; 4] = Default::default();
        for s in schedule {
            records[s.stream].push(Record::default());
        }
        Self {
            records,
            newest: [None; 4],
        }
    }
    /// The application produced this sample and handed it to the transport.
    pub fn sent(&mut self, s: Sample, now: Duration) {
        self.records[s.stream][s.id as usize].sent = Some(now);
    }
    /// Accept one received payload. Anything unrecognised is ignored.
    pub fn arrive(&mut self, payload: &[u8], now: Duration) {
        let Some(&[stream, 0, a, b, c, d, index, count]) = payload.first_chunk::<PREFIX>() else {
            return;
        };
        let (stream, id) = (usize::from(stream), u32::from_be_bytes([a, b, c, d]));
        let Some(spec) = STREAMS.get(stream) else {
            return;
        };
        if usize::from(count) != spec.size(id).div_ceil(FRAGMENT) || index >= count {
            return;
        }
        let Some(record) = self.records[stream].get_mut(id as usize) else {
            return;
        };
        let Some(sent) = record.sent else {
            return;
        };
        record.parts |= 1 << (index % 64);
        if record.delay.is_some() || record.parts.count_ones() != u32::from(count) {
            return;
        }
        record.delay = Some(now.saturating_sub(sent));
        if spec.replaceable() {
            record.superseded = self.newest[stream].is_some_and(|n| n > id);
            self.newest[stream] = self.newest[stream].max(Some(id));
        }
    }
    pub fn row(&self, stream: usize) -> Row {
        let records = &self.records[stream];
        let mut current: Vec<_> = records
            .iter()
            .filter(|r| !r.superseded)
            .filter_map(|r| r.delay)
            .collect();
        current.sort_unstable();
        Row {
            offered: records.len(),
            delivered: records.iter().filter(|r| r.delay.is_some()).count(),
            useful: current
                .iter()
                .filter(|&&d| d <= STREAMS[stream].deadline)
                .count(),
            superseded: records.iter().filter(|r| r.superseded).count(),
            all: ranks(&current, records.len()),
            got: ranks(&current, current.len()),
        }
    }
}
