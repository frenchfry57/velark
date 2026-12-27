//! How much protection a message needs, from the loss seen on the path.
use crate::time::Duration;

/// Tolerated chance of losing a message for good.
const TARGET: f64 = 2e-4;
/// Below this much loss, retransmission alone is used.
const NEGLIGIBLE: f64 = 5e-4;
/// Loss from which a lone message gets sums that leave on their own, the most of them, and the
/// share of messages that may still have
/// to wait for a retransmission.
const PROMPT_FROM: f64 = 1e-3;
const MAX_PROMPTS: u8 = 3;
const PROMPT_TARGET: f64 = 8e-3;
/// Loss from which the slowest percent of messages are lost ones.
const FELT: f64 = 0.015;
/// Allowance for scheduling when judging whether a repair is in time.
const MARGIN: Duration = Duration::from_millis(5);
/// Allowance for noticing a loss, on top of the round trip.
const NOTICE: Duration = Duration::from_millis(8);
/// How long a message without `max_age` stays worth repairing.
const DEFAULT_LIFETIME: Duration = Duration::from_millis(500);

/// How fast the path takes data at present.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Capacity {
    /// Bytes that may leave at once.
    pub now: usize,
    pub per_second: f64,
}
impl Capacity {
    /// Time until the last of `bytes` leaves.
    pub fn time_for(&self, bytes: usize) -> Duration {
        let rest = bytes.saturating_sub(self.now) as f64;
        Duration::from_secs_f64(rest / self.per_second)
    }
}

/// What the sender knows about the path.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub(crate) struct Path {
    pub rtt: Duration,
    /// The part of it spent in queues, assumed to be on the way out.
    pub queue: Duration,
    /// Extra time to wait before a late packet counts as lost.
    pub reorder: Duration,
    /// Chance that a packet is lost.
    pub loss: f64,
    /// Chance that a packet is lost right after another lost one.
    pub again: f64,
    /// Typical time from the first to the last packet of a loss burst.
    pub burst: Duration,
    /// Losses are the sender's own doing. Redundancy would add to them.
    pub congested: bool,
}
impl Path {
    /// Hardly anything gets lost.
    pub fn is_clean(&self) -> bool {
        self.loss < PROMPT_FROM
    }
    pub fn one_way(&self) -> Duration {
        (self.rtt + self.queue) / 2
    }
    /// Retransmissions that can still arrive within `lifetime`.
    fn retries(&self, lifetime: Duration) -> i32 {
        let round = self.rtt + self.reorder + NOTICE;
        let spare = lifetime.saturating_sub(self.one_way() + self.reorder);
        (spare.as_secs_f64() / round.as_secs_f64()).min(8.0) as i32
    }
    pub fn lifetime(max_age: Option<Duration>) -> Duration {
        max_age.unwrap_or(DEFAULT_LIFETIME)
    }

    /// Whether small messages need more than retransmission to arrive in time.
    fn residual(&self, lifetime: Duration) -> Option<f64> {
        if self.loss < NEGLIGIBLE {
            return None;
        }
        // Nothing helps against a burst that outlasts the message. Sums beyond what matters
        // next to that would be wasted if retries can do the rest.
        let retries = self.retries(lifetime);
        let mean = self.burst.as_secs_f64() / 2.0;
        let lasting = match retries {
            0 => 0.0,
            _ => (-self.horizon(lifetime).as_secs_f64() / mean.max(1e-6)).exp(),
        };
        // One percent of the losses may remain, since heavy loss would cost too much otherwise.
        // What sums cannot repair has to survive the remaining retries, each of which
        // comes a round trip later, when a typical burst is over.
        let target = TARGET.max(self.loss * lasting.max(0.01));
        let tolerated = target / self.retry_fails().powi(retries);
        (self.loss > tolerated).then_some(tolerated)
    }
    /// Whether [`Path::rate`] is above zero, which is much quicker to tell.
    pub fn needs_sums(&self, lifetime: Duration) -> bool {
        self.residual(lifetime).is_some()
    }
    /// Chance that a retransmission does not help either.
    fn retry_fails(&self) -> f64 {
        let same_burst = (self.burst.as_secs_f64() / self.rtt.as_secs_f64().max(1e-6)).min(1.0);
        (2.0 * self.loss + self.again * same_burst * 0.5).min(1.0)
    }
    /// Whether to notice a loss without waiting for a later packet to reveal it, so that a
    /// retransmission comes soon. It pays if losses are common enough to be felt and one can
    /// still be in time.
    pub fn hurries(&self, lifetime: Duration) -> bool {
        self.loss >= FELT && self.retries(lifetime) > 0
    }
    /// Time after sending during which a sum can still repair a message.
    pub fn horizon(&self, lifetime: Duration) -> Duration {
        let left = lifetime.saturating_sub(self.one_way());
        // Packets are not always late, so some of the time may be used in any case.
        left.saturating_sub(self.reorder + MARGIN).max(left / 2)
    }
    /// Pause before a sum that leaves on its own.
    pub fn gap(&self) -> Duration {
        (self.rtt / 16).clamp(Duration::from_millis(1), Duration::from_millis(6))
    }
    /// Sums to send within a moment of a lone message, so that hardly any waits for a
    /// retransmission.
    pub fn prompts(&self) -> u8 {
        if self.loss < PROMPT_FROM {
            return 0;
        }
        let most = if self.congested { 1 } else { MAX_PROMPTS };
        let again = self.again.max(self.loss);
        (1..most)
            .find(|n| self.loss * again.powi((*n).into()) <= PROMPT_TARGET)
            .unwrap_or(most)
    }
    /// The same path as seen by every `stride`-th packet only. Bursts of loss look shorter.
    pub fn thinned(&self, stride: f64) -> Self {
        let enter = self.loss * (1.0 - self.again) / (1.0 - self.loss).max(1e-3);
        let correlation = (self.again - enter).clamp(0.0, 1.0).powf(stride.max(1.0));
        Self {
            again: self.loss + (1.0 - self.loss) * correlation,
            ..*self
        }
    }
    /// Sums per packet that let messages arrive within `lifetime`, if a packet leaves every
    /// `interval`.
    pub fn rate(&self, lifetime: Duration, interval: Duration) -> f32 {
        let Some(tolerated) = self.residual(lifetime) else {
            return 0.0;
        };
        let interval = interval.max(Duration::from_micros(500));
        let packets = self.horizon(lifetime).as_secs_f64() / interval.as_secs_f64();
        let packets = (packets as usize).clamp(1, crate::shield::COVERED);
        let most = if self.congested { 0.5 } else { 3.0 };
        // If all that is allowed cannot reach the goal, take the least that does nearly as well.
        let enough = tolerated.max(self.unrepaired(most, packets, f64::MAX) * 1.2);
        [0.2, 0.25, 1.0 / 3.0, 0.5, 2.0 / 3.0, 1.0, 1.5, 2.0]
            .into_iter()
            .find(|r| *r >= most || self.unrepaired(*r, packets, enough) <= enough)
            .unwrap_or(most) as f32
    }
    /// Chance that a message is lost and that the sums in the next `packets` packets, `rate`
    /// in each, do not make up for it. A sum that arrives makes up for one of the packets lost
    /// before it, but any of them is back only once all are. Stops once it is above `limit`.
    fn unrepaired(&self, rate: f64, packets: usize, limit: f64) -> f64 {
        /// More losses than this at once count as this many.
        const MOST: usize = 24;
        const BEFORE: usize = 16;
        let enter = (self.loss * (1.0 - self.again) / (1.0 - self.loss)).clamp(0.0, 1.0);
        let again = self.again;
        // How far the message is from the next sum matters if not every packet has one.
        let phases = (1.0 / rate).ceil().clamp(1.0, 5.0);
        let mut total = 0.0;
        for phase in 0..phases as usize {
            // Chance of each number of losses not made up for, if the last packet arrived and
            // if it was lost.
            let (mut arrived, mut lost) = ([0.0; MOST + 1], [0.0; MOST + 1]);
            arrived[0] = 1.0 - self.loss;
            lost[1] = self.loss;
            let mut owed = 0.0;
            let mine = BEFORE + phase;
            for step in 0..=mine + packets {
                owed += rate;
                let sums = owed as usize;
                owed -= sums as f64;
                // What the next packet makes of it. Kept plain, so that it runs on vectors.
                let (mut arrives, mut fails) = ([0.0; MOST + 1], [0.0; MOST + 1]);
                for n in 0..=MOST {
                    arrives[n] = arrived[n] * (1.0 - enter) + lost[n] * (1.0 - again);
                    fails[n] = arrived[n] * enter + lost[n] * again;
                }
                // One more is missing.
                lost[0] = 0.0;
                lost[1..].copy_from_slice(&fails[..MOST]);
                lost[MOST] += fails[MOST];
                // Or some are made up for.
                arrived = [0.0; MOST + 1];
                // The message itself has to be lost to need repair.
                if step != mine {
                    let (made_up, rest) = arrives.split_at(sums.min(MOST));
                    arrived[..rest.len()].copy_from_slice(rest);
                    arrived[0] += made_up.iter().sum::<f64>();
                }
                if step > mine {
                    // All losses are made up for, and so is this message.
                    arrived[0] = 0.0;
                }
            }
            total += arrived.iter().chain(&lost).sum::<f64>();
            if total > limit * phases {
                break;
            }
        }
        total / phases
    }

    /// Parity shards for a message of `k` data shards.
    pub fn parity(&self, k: usize, lifetime: Duration) -> usize {
        if self.loss < NEGLIGIBLE || self.congested {
            return 0;
        }
        let tolerated = TARGET / self.retry_fails().powi(self.retries(lifetime));
        if tolerated >= 1.0 {
            return 0;
        }
        let most = k.min(crate::fec::MAX_PARITY);
        // Two-state loss model. `arrive[i]` and `vanish[i]` are the chances that
        // `i` packets were lost so far and that the next one arrives or is lost.
        let enter = (self.loss * (1.0 - self.again) / (1.0 - self.loss)).clamp(0.0, 1.0);
        let mut arrive = vec![0.0; most + 1];
        let mut vanish = vec![0.0; most + 1];
        arrive[0] = 1.0 - self.loss;
        vanish[0] = self.loss;
        for sent in 1..k + most {
            let mut fewer = 0.0;
            for (a, v) in arrive.iter_mut().zip(&mut vanish) {
                let (was_a, was_v) = (*a, *v);
                *a = was_a * (1.0 - enter) + fewer * (1.0 - self.again);
                *v = was_a * enter + fewer * self.again;
                fewer = was_v;
            }
            if let Some(r) = sent.checked_sub(k) {
                let repaired: f64 = arrive[..=r].iter().chain(&vanish[..=r]).sum();
                if 1.0 - repaired <= tolerated {
                    return r;
                }
            }
        }
        most
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MS: Duration = Duration::from_millis(1);

    fn path(rtt: u32, loss: f64) -> Path {
        Path {
            rtt: rtt * MS,
            loss,
            again: loss,
            ..Path::default()
        }
    }

    #[test]
    fn a_clean_or_congested_path_gets_little_redundancy() {
        let voice = |p: &Path| p.rate(150 * MS, 15 * MS);
        let clean = path(200, 0.0);
        assert_eq!((voice(&clean), clean.prompts()), (0.0, 0));
        assert_eq!(path(200, 0.0).parity(11, 150 * MS), 0);
        let congested = Path {
            congested: true,
            ..path(200, 0.2)
        };
        assert!(voice(&congested) <= 0.5 && congested.prompts() == 1);
        assert_eq!(congested.parity(11, 150 * MS), 0);
    }

    #[test]
    fn redundancy_replaces_retries_that_come_too_late() {
        let voice = |rtt, loss| path(rtt, loss).rate(150 * MS, 15 * MS);
        assert_eq!(voice(20, 0.05), 0.0);
        // Less than the two copies that would take, and more the worse the path is.
        let (some, more) = (voice(100, 0.05), voice(100, 0.2));
        assert!((0.4..1.5).contains(&some) && some < more, "{some} {more}");
        let counts = [0.0, 0.002, 0.02, 0.1, 0.4].map(|loss| path(20, loss).prompts());
        assert_eq!(counts, [0, 1, 1, 2, 3]);
        assert_eq!(path(20, 0.05).parity(11, 200 * MS), 0);
        let near = path(80, 0.05).parity(11, 200 * MS);
        let far = path(200, 0.05).parity(11, 200 * MS);
        assert!(0 < near && near < far && far <= 6, "{near} {far}");
        let bursty = Path {
            again: 0.7,
            ..path(200, 0.05)
        };
        assert!(bursty.parity(11, 200 * MS) > far);
        assert_eq!(
            path(200, 0.5).parity(11, 200 * MS),
            11,
            "never beyond double"
        );
    }

    /// The planned chance of failure must match a real decoder on random losses.
    #[test]
    fn planned_sums_match_a_real_decoder() {
        crate::shield::tests::compare_with(|loss, again, rate, packets| {
            let p = Path {
                again,
                ..path(100, loss)
            };
            p.unrepaired(rate, packets, f64::MAX)
        });
    }

    /// The planned parity must deliver the promised residual loss.
    #[test]
    fn planned_parity_meets_its_target() {
        for loss in [0.01, 0.05, 0.1, 0.2] {
            let p = path(400, loss);
            let (k, r) = (12, p.parity(12, 200 * MS));
            // Exact binomial tail: more than r losses out of k + r.
            let n = k + r;
            let mut term = (1.0 - loss).powi(n as i32);
            let mut kept = term;
            for i in 0..r {
                term *= (n - i) as f64 / (i + 1) as f64 * loss / (1.0 - loss);
                kept += term;
            }
            assert!(r == k || 1.0 - kept <= TARGET * 1.0001, "{loss}: {r}");
        }
    }
}
