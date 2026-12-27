//! Smooth movement out of positions that arrive unevenly, or not at all.
use crate::arena::Spot;
use std::{collections::VecDeque, time::Duration};

/// Others are shown as they were this long ago. Then the next position is usually here
/// already, even if one was lost, and there is something to move towards.
pub const BEHIND: Duration = Duration::from_millis(100);
/// How long the fastest position counts, once or twice this.
const WHILE: Duration = Duration::from_secs(2);
/// About a second of positions, in case nobody looks.
const MOST: usize = 32;

/// The way of one other player. All times are of one clock of ours, from any start.
#[derive(Clone, Debug, Default)]
pub struct Track {
    /// By the clock of the sender, in microseconds, oldest first.
    spots: VecDeque<(i64, Spot)>,
    newest: Option<u32>,
    /// Our clock minus theirs, plus the time that the fastest position took: of all since
    /// the moment in the middle, and of those in the `WHILE` before it.
    offset: Option<(i64, i64, i64)>,
    pub arrived: u64,
    /// Positions that never came, or not yet.
    pub missing: u64,
}
impl Track {
    /// Returns how much longer this one took than the fastest.
    pub fn add(&mut self, now: Duration, number: u32, sent: Duration, spot: Spot) -> Duration {
        let (now, sent) = (micros(now), micros(sent));
        // Lines change and two clocks never run alike, so the fastest is forgotten after a while.
        let took = now - sent;
        let (recent, since, before) = match self.offset {
            Some((recent, since, _)) if now - since > micros(WHILE) => (took, now, recent),
            Some((recent, since, before)) => (recent.min(took), since, before),
            None => (took, now, took),
        };
        self.offset = Some((recent, since, before));
        self.arrived += 1;
        let ahead = self.newest.map_or(1, |n| number.wrapping_sub(n) as i32);
        if ahead > 0 {
            self.newest = Some(number);
            self.missing += ahead as u64 - 1;
            self.spots.push_back((sent, spot));
            if self.spots.len() > MOST {
                self.spots.pop_front();
            }
        } else {
            // A newer one is here already, so this one is of no use.
            self.missing = self.missing.saturating_sub(1);
        }
        Duration::from_micros((took - recent.min(before)).max(0) as u64)
    }
    /// Where to show the player.
    pub fn at(&mut self, now: Duration) -> Option<Spot> {
        let (recent, _, before) = self.offset?;
        let then = micros(now) - recent.min(before) - micros(BEHIND);
        while self.spots.get(1).is_some_and(|next| next.0 <= then) {
            self.spots.pop_front();
        }
        let &(from, a) = self.spots.front()?;
        let Some(&(to, b)) = self.spots.get(1) else {
            return Some(a);
        };
        let part = ((then - from) as f32 / (to - from).max(1) as f32).clamp(0.0, 1.0);
        Some(Spot {
            x: a.x + (b.x - a.x) * part,
            y: a.y + (b.y - a.y) * part,
        })
    }
    /// The newest position that is known.
    pub fn last(&self) -> Option<Spot> {
        self.spots.back().map(|s| s.1)
    }
}
fn micros(time: Duration) -> i64 {
    time.as_micros().try_into().unwrap_or(i64::MAX)
}

#[cfg(test)]
mod tests {
    use super::*;

    const MS: Duration = Duration::from_millis(1);
    /// Somebody who walks one step in 10 ms and tells it every 30 ms, by a clock of their own.
    fn walk(track: &mut Track, number: u32, travel: u32) -> Duration {
        let sent = MS * 30 * number;
        let x = number as f32 * 3.0;
        track.add(
            sent + MS * (5000 + travel),
            number,
            sent,
            Spot { x, y: 1.0 },
        )
    }

    #[test]
    fn movement_is_even_although_positions_are_late_or_lost() {
        let mut track = Track::default();
        let mut shown = vec![];
        for n in 0..60u32 {
            // Every fifth is lost, and the others take 20 to 35 ms.
            if n % 5 != 3 {
                walk(&mut track, n, 20 + n * 7 % 16);
            }
            if n > 10 {
                // Looked at just before the next one is sent.
                shown.push(track.at(MS * (30 * n + 5050)).unwrap().x);
            }
        }
        for pair in shown.windows(2) {
            let step = pair[1] - pair[0];
            assert!((2.8..3.2).contains(&step), "{step} in {shown:?}");
        }
        assert_eq!((track.arrived, track.missing), (48, 12));
    }

    #[test]
    fn an_older_position_changes_nothing() {
        let mut track = Track::default();
        assert_eq!(walk(&mut track, 1, 20), Duration::ZERO);
        assert_eq!(walk(&mut track, 3, 20), Duration::ZERO);
        assert_eq!(track.missing, 1);
        let late = walk(&mut track, 2, 70);
        assert!(late > MS * 49 && late <= MS * 50, "{late:?}");
        assert_eq!((track.last().unwrap().x, track.missing), (9.0, 0));
        // Nothing more comes: it stays where it was last.
        assert_eq!(track.at(MS * 90_000).unwrap().x, 9.0);
    }
}
