//! How good the connection to a peer is, from the counters of the engine.
use crate::{
    event::Event,
    hello::Agreed,
    node::Node,
    part::{Out, Part, PeerId, Violation},
};
use std::{
    collections::{BTreeMap, VecDeque},
    time::{Duration, Instant},
};
use velark_native::Stats;

/// A simple verdict for a user interface. It does not change at once, so that it does not
/// flicker.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
pub enum Grade {
    /// Better than the other two.
    #[default]
    Good,
    /// From a round trip of 200 ms, a variation of 30 ms, 3 % loss or 8 drops on.
    Fair,
    /// From a round trip of 500 ms, a variation of 100 ms, 10 % loss or 40 drops on.
    Poor,
}

/// The connection to one peer.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct Quality {
    /// Zero until the first answer came back.
    pub round_trip: Duration,
    /// How much the round trip changes from one moment to the next.
    pub variation: Duration,
    /// Of the packets that this side sent in the last five seconds, and that the peer has to
    /// acknowledge, how many in a thousand were lost. A side that sends little learns little
    /// from this.
    pub loss: u16,
    /// Messages that this side gave up in the last five seconds, because the way did not
    /// take them in time.
    pub dropped: u32,
    /// The verdict on all of this.
    pub grade: Grade,
}

/// How often the counters are looked at.
pub(crate) const EVERY: Duration = Duration::from_millis(250);
/// Samples that make up five seconds.
const WINDOW: usize = 20;
/// Samples in a row before the grade gets worse, and before it gets better.
const WORSE: u32 = 4;
const BETTER: u32 = 20;
/// Packets before a share of lost ones says something.
const ENOUGH: u64 = 20;

/// Round trip, variation and loss in a thousand, and drops, from which on it is this grade.
const FAIR: (u64, u64, u16, u32) = (200, 30, 30, 8);
const POOR: (u64, u64, u16, u32) = (500, 100, 100, 40);

fn judge(q: &Quality, percent: u64) -> Grade {
    let over = |(rtt, var, loss, dropped): (u64, u64, u16, u32)| {
        let share = |limit: u64| limit * percent / 100;
        q.round_trip.as_millis() as u64 >= share(rtt)
            || q.variation.as_millis() as u64 >= share(var)
            || u64::from(q.loss) >= share(loss.into())
            || u64::from(q.dropped) >= share(dropped.into())
    };
    if over(POOR) {
        Grade::Poor
    } else if over(FAIR) {
        Grade::Fair
    } else {
        Grade::Good
    }
}

#[derive(Default)]
pub(crate) struct Meter {
    /// Packets that can be found lost, those that were, and messages dropped, at each of the
    /// last samples.
    history: VecDeque<(u64, u64, u64)>,
    now: Quality,
    /// Samples in a row that disagree with the grade, and the least bad of them.
    against: u32,
    toward: Grade,
    stats: Stats,
}
impl Meter {
    /// Returns the quality when the grade has changed.
    pub fn sample(&mut self, stats: &Stats) -> Option<Quality> {
        self.stats = *stats;
        if let Some(rtt) = stats.smoothed_rtt {
            if !self.now.round_trip.is_zero() {
                // One odd round trip must not count as a shaky link.
                let step = rtt
                    .abs_diff(self.now.round_trip)
                    .min(Duration::from_millis(200));
                self.now.variation = (self.now.variation * 15 + step) / 16;
            }
            self.now.round_trip = rtt;
        }
        self.history.push_back((
            stats.packets_tracked,
            stats.packets_lost,
            stats.messages_dropped,
        ));
        if self.history.len() > WINDOW + 1 {
            self.history.pop_front();
        }
        let &(sent, lost, dropped) = self.history.front()?;
        let sent = stats.packets_tracked.saturating_sub(sent);
        let lost = stats.packets_lost.saturating_sub(lost);
        self.now.loss = match sent {
            ENOUGH.. => (lost.saturating_mul(1000) / sent).min(1000) as u16,
            _ => 0,
        };
        let dropped = stats.messages_dropped.saturating_sub(dropped);
        self.now.dropped = u32::try_from(dropped).unwrap_or(u32::MAX);
        self.settle().then_some(self.now)
    }

    fn settle(&mut self) -> bool {
        let grade = self.now.grade;
        let mut seen = judge(&self.now, 100);
        // Getting better needs some room below the limit, or it would go back and forth.
        if seen < grade {
            seen = judge(&self.now, 70);
        }
        if seen == grade {
            self.against = 0;
            return false;
        }
        let worse = seen > grade;
        if self.against == 0 || worse != (self.toward > grade) {
            (self.against, self.toward) = (0, seen);
        }
        // What all of the samples in a row agree on.
        self.toward = if worse {
            self.toward.min(seen)
        } else {
            self.toward.max(seen)
        };
        self.against += 1;
        if self.against < if worse { WORSE } else { BETTER } {
            return false;
        }
        self.now.grade = self.toward;
        self.against = 0;
        true
    }

    pub fn quality(&self) -> Quality {
        self.now
    }
}

/// A meter for every session.
#[derive(Default)]
pub(crate) struct Meters(BTreeMap<PeerId, Meter>);
impl Meters {
    pub fn sample(&mut self, peer: PeerId, stats: &Stats, out: &mut Out) {
        let meter = self.0.entry(peer).or_default();
        if let Some(quality) = meter.sample(stats) {
            out.event(Event::Quality { peer, quality });
        }
    }
    pub fn of(&self, peer: PeerId) -> Option<Quality> {
        self.0.get(&peer).map(Meter::quality)
    }
    /// The only one of a client.
    pub fn only(&self) -> Option<Quality> {
        self.0.values().next().map(Meter::quality)
    }
    pub fn stats_of(&self, peer: PeerId) -> Option<Stats> {
        self.0.get(&peer).map(|meter| meter.stats)
    }
    pub fn only_stats(&self) -> Option<Stats> {
        self.0.values().next().map(|meter| meter.stats)
    }
}
impl Part for Meters {
    fn came(&mut self, _now: Instant, peer: PeerId, _agreed: &Agreed, _out: &mut Out) {
        self.0.insert(peer, Meter::default());
    }
    fn receive(
        &mut self,
        _now: Instant,
        _from: PeerId,
        _kind: u8,
        _body: &[u8],
        _out: &mut Out,
    ) -> Result<(), Violation> {
        // No message is about this.
        Err(Violation)
    }
    fn gone(&mut self, _now: Instant, peer: PeerId, _out: &mut Out) {
        self.0.remove(&peer);
    }
}

impl Node {
    /// How good the connection to a peer is. `None` if there is no such session.
    /// `Event::Quality` tells when the grade changes.
    pub fn quality(
        &self,
        peer: PeerId,
    ) -> impl Future<Output = Option<Quality>> + Send + 'static + use<> {
        let handle = self.handle();
        async move {
            let asked = handle.with(move |parts, _, _| parts.meters.of(peer));
            asked.await.ok().flatten()
        }
    }
    /// The same for a client, about its server.
    pub fn server_quality(&self) -> impl Future<Output = Option<Quality>> + Send + 'static + use<> {
        let handle = self.handle();
        async move {
            let asked = handle.with(|parts, _, _| parts.meters.only());
            asked.await.ok().flatten()
        }
    }
    /// The counters of the engine behind `quality`, for who wants to look closer. They are
    /// up to a quarter of a second old.
    pub fn stats(
        &self,
        peer: PeerId,
    ) -> impl Future<Output = Option<Stats>> + Send + 'static + use<> {
        let handle = self.handle();
        async move {
            let asked = handle.with(move |parts, _, _| parts.meters.stats_of(peer));
            asked.await.ok().flatten()
        }
    }
    /// The same for a client, about its server.
    pub fn server_stats(&self) -> impl Future<Output = Option<Stats>> + Send + 'static + use<> {
        let handle = self.handle();
        async move {
            let asked = handle.with(|parts, _, _| parts.meters.only_stats());
            asked.await.ok().flatten()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct Link {
        meter: Meter,
        stats: Stats,
    }
    impl Link {
        fn new() -> Self {
            Self {
                meter: Meter::default(),
                stats: Stats::default(),
            }
        }
        /// So many samples at this round trip and loss in a hundred. Returns the grades
        /// that were reported.
        fn run(&mut self, samples: u32, rtt: u64, loss: u64) -> Vec<Grade> {
            let mut said = vec![];
            for _ in 0..samples {
                self.stats.smoothed_rtt = Some(Duration::from_millis(rtt));
                self.stats.packets_tracked += 100;
                self.stats.packets_lost += loss;
                said.extend(self.meter.sample(&self.stats).map(|q| q.grade));
            }
            said
        }
    }

    #[test]
    fn a_bad_spell_is_told_after_a_second_and_the_recovery_only_once_it_holds() {
        let mut link = Link::new();
        assert_eq!(link.run(40, 50, 0), []);
        assert_eq!(link.run(2, 700, 0), [], "one spike is not told");
        assert_eq!(link.run(40, 50, 0), []);
        assert_eq!(link.run(60, 250, 0), [Grade::Fair]);
        assert_eq!(link.run(60, 50, 0), [Grade::Good]);
    }

    #[test]
    fn a_value_at_the_limit_does_not_flicker() {
        let mut link = Link::new();
        let mut said = link.run(20, 210, 0);
        for i in 0..200 {
            said.extend(link.run(3, if i % 2 == 0 { 190 } else { 210 }, 0));
        }
        assert_eq!(said, [Grade::Fair]);
    }

    #[test]
    fn loss_over_the_last_seconds_counts_and_then_is_forgotten() {
        let mut link = Link::new();
        assert_eq!(link.run(60, 50, 20), [Grade::Poor]);
        assert_eq!(link.meter.quality().loss, 200);
        link.run(60, 50, 0);
        assert_eq!(link.meter.quality().loss, 0);
        assert_eq!(link.meter.quality().grade, Grade::Good);
    }
}
