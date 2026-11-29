//! How long a download still has, as a range.
//!
//! A single figure, what's left over the speed just now, is wrong in a way everyone has learnt
//! to read around: it swings with every burst, and says nothing of how far to trust it. The
//! range here is measured from the download itself. What's asked of a speed is to stand for
//! the stretch still to come, so the question is how well a speed has done that so far: how
//! far the average over one stretch of the download was from the average over the stretch
//! before it. That's looked at for stretches about as long as what remains (a download with
//! an hour to go isn't judged by how it jitters second to second, nor one with ten seconds by
//! how it drifted over minutes), and the range is the last such stretch's speed, give or take
//! what that has been off by, about four times in five.
//!
//! Nothing is assumed about how speeds are distributed or how one moment's depends on the
//! last's, which for a swarm, where peers come and go, is nothing simple. What it can't see
//! is change slower than the history it keeps: with more left than that, the range is that
//! of the longest stretch it can judge, and no narrower.

use serde::Serialize;
use std::collections::VecDeque;
use std::time::Instant;

/// The shortest stretch looked at, and how far apart the history's points are at least.
const STEP: f64 = 5.0;
/// How far back the history goes.
const SPAN: f64 = 600.0;
/// Stretches a length needs in the history to be judged by: three differences between
/// neighbours is little, and `margin` allows for that, but two would be nothing to go on.
const STRETCHES: usize = 4;
/// Later than this many times the likely figure isn't a time worth naming: "or more".
const OPEN_PAST: f64 = 10.0;

/// When a download would be done, in seconds from now.
#[derive(Debug, Clone, Copy, PartialEq, Serialize)]
pub struct TimeLeft {
    /// at the speed of the latest stretch
    pub likely: f64,
    /// the range's ends, which the finish falls between about four times in five. Both are
    /// `likely` while there's too little history for a range; `latest` is null when the
    /// download has been slow or stopped often enough that no end can be named.
    pub soonest: f64,
    pub latest: Option<f64>,
}

/// A download's recent history: how much was left, when.
pub struct Pace {
    started: Instant,
    /// (seconds since `started`, bytes left), oldest first, `STEP` apart or more
    points: VecDeque<(f64, u64)>,
}

impl Default for Pace {
    fn default() -> Self {
        Self::new()
    }
}

impl Pace {
    pub fn new() -> Self {
        Self {
            started: Instant::now(),
            points: VecDeque::new(),
        }
    }

    /// Notes that `left` bytes remain now. Called as often as anyone looks, which may be many
    /// times a second or not for minutes: the points carry their times, and a gap is one long
    /// stretch at whatever its average was.
    pub fn record(&mut self, left: u64) {
        self.record_at(self.started.elapsed().as_secs_f64(), left);
    }

    fn record_at(&mut self, at: f64, left: u64) {
        match self.points.back() {
            // more to get than there was (files were selected): another download, as far as
            // its past goes
            Some(&(_, was)) if left > was => self.points.clear(),
            Some(&(last, _)) if at - last < STEP => return,
            _ => {}
        }
        self.points.push_back((at, left));
        while self.points.front().is_some_and(|&(t, _)| t < at - SPAN) {
            self.points.pop_front();
        }
    }

    /// The speeds, in bytes a second, of the history cut into stretches of `len` seconds
    /// (longer where the points are further apart), newest first.
    fn stretches(&self, len: f64) -> Vec<f64> {
        let mut speeds = Vec::new();
        let mut points = self.points.iter().rev();
        let Some(&(mut end, mut left_at_end)) = points.next() else {
            return speeds;
        };
        for &(at, left) in points {
            // a hair's tolerance: points land a little after their `STEP`, never before
            if end - at >= len - 1e-6 {
                speeds.push(left.saturating_sub(left_at_end) as f64 / (end - at));
                (end, left_at_end) = (at, left);
            }
        }
        speeds
    }

    /// When `left` bytes would be done. `speed_now` is what a caller with no history to
    /// offer would divide by, and what's used until there's enough here for better.
    /// None when nothing is arriving.
    pub fn time_left(&self, left: u64, speed_now: f64) -> Option<TimeLeft> {
        if left == 0 {
            return None;
        }
        let left = left as f64;
        let unranged = || {
            (speed_now > 0.0).then(|| TimeLeft {
                likely: left / speed_now,
                soonest: left / speed_now,
                latest: Some(left / speed_now),
            })
        };
        let (Some(&(first, most)), Some(&(last, least))) = (self.points.front(), self.points.back()) else {
            return unranged();
        };
        if last - first < STEP * STRETCHES as f64 {
            return unranged();
        }
        let overall = most.saturating_sub(least) as f64 / (last - first);
        if overall <= 0.0 {
            return None;
        }
        // the longest stretch there's enough of that's no longer than what remains
        let remaining = left / overall;
        let mut speeds = self.stretches(STEP);
        let mut len = STEP * 2.0;
        while len <= remaining {
            let longer = self.stretches(len);
            if longer.len() < STRETCHES {
                break;
            }
            speeds = longer;
            len *= 2.0;
        }
        if speeds.len() < STRETCHES {
            return unranged();
        }
        // a latest stretch with nothing in it, of a download that has been moving, is a stall:
        // the speed to go by is the one it has managed stalls and all, and no latest is named
        let stalled = speeds[0] <= 0.0;
        let latest_speed = if stalled { overall } else { speeds[0] };
        let off_by =
            (speeds.windows(2).map(|pair| (pair[0] - pair[1]).powi(2)).sum::<f64>() / (speeds.len() - 1) as f64).sqrt();
        let reach = margin(speeds.len() - 1) * off_by;
        let likely = left / latest_speed;
        let slowest = latest_speed - reach;
        Some(TimeLeft {
            likely,
            soonest: left / (latest_speed + reach),
            latest: (!stalled && slowest > 0.0 && left / slowest <= likely * OPEN_PAST).then(|| left / slowest),
        })
    }
}

/// How many typical misses either side cover four in five, judging from `differences` of
/// them: 1.28 with plenty, and more with few, since a typical miss worked out from three is
/// itself likely an underestimate (Student's t, near enough).
fn margin(differences: usize) -> f64 {
    1.28 * (1.0 + 0.85 / differences as f64)
}

#[cfg(test)]
mod test {
    use super::*;
    use rand::{RngExt, SeedableRng, rngs::StdRng};

    /// Plays a download of `total` bytes whose speed in second `t` is `speed(t)`, and at
    /// `ask_at` seconds takes the forecast. Returns it with when the download really ended,
    /// in seconds after the asking.
    fn play(total: u64, ask_at: usize, speed: impl FnMut(usize) -> f64) -> (Option<TimeLeft>, f64) {
        try_play(total, ask_at, speed).expect("over before the asking")
    }

    /// `play`, or None for a download that was over before the asking.
    fn try_play(total: u64, ask_at: usize, mut speed: impl FnMut(usize) -> f64) -> Option<(Option<TimeLeft>, f64)> {
        let mut pace = Pace::new();
        let mut left = total as f64;
        let mut forecast = None;
        for t in 0.. {
            if t == ask_at {
                forecast = Some(pace.time_left(left as u64, speed(t).max(1.0)));
            }
            pace.record_at(t as f64, left as u64);
            let now = speed(t);
            if now >= left {
                return forecast.map(|forecast| (forecast, (t - ask_at) as f64 + left / now));
            }
            left -= now;
        }
        unreachable!()
    }

    fn holds(range: &TimeLeft, finish: f64) -> bool {
        range.soonest <= finish && range.latest.is_none_or(|latest| finish <= latest)
    }

    /// Bursts: most seconds a trickle, some a flood, around a steady average.
    fn bursty(rng: &mut StdRng) -> impl FnMut(usize) -> f64 + '_ {
        move |_| match rng.random_range(0..4) {
            0 => rng.random_range(2_000_000.0..6_000_000.0),
            _ => rng.random_range(0.0..400_000.0),
        }
    }

    #[test]
    fn theres_no_range_until_theres_history_and_none_at_all_when_nothing_arrives() {
        let (early, _) = play(1 << 30, 10, |_| 1_000_000.0);
        let early = early.unwrap();
        assert_eq!((early.soonest, early.latest), (early.likely, Some(early.likely)));

        let mut stalled = Pace::new();
        for t in 0..120 {
            stalled.record_at(t as f64, 1 << 30);
        }
        assert_eq!(stalled.time_left(1 << 30, 0.0), None);
        assert_eq!(Pace::new().time_left(0, 1_000_000.0), None, "nothing left is no wait");
    }

    #[test]
    fn a_steady_download_gets_a_narrow_range_around_when_it_ends() {
        let (range, finish) = play(600_000_000, 120, |_| 1_000_000.0);
        let range = range.unwrap();
        assert!(holds(&range, finish), "{range:?} for {finish}");
        assert!(range.latest.unwrap() - range.soonest < 1.0, "{range:?}");
    }

    /// Across many bursty downloads the range holds the finish about as often as it says,
    /// and it's a range worth having: not one so wide it couldn't miss.
    #[test]
    fn the_range_holds_the_finish_about_four_times_in_five() {
        for (name, total, ask_at) in [
            ("minutes to go", 400_000_000u64, 240),
            ("seconds to go", 150_000_000, 100),
        ] {
            let (mut held, mut widths) = (0, Vec::new());
            let runs = 300;
            for seed in 0..runs {
                let mut rng = StdRng::seed_from_u64(seed);
                let Some((range, finish)) = try_play(total, ask_at, bursty(&mut rng)) else {
                    continue;
                };
                let range = range.expect("it never stopped");
                held += holds(&range, finish) as usize;
                widths.push(range.latest.map_or(f64::INFINITY, |latest| latest / range.soonest));
            }
            widths.sort_by(f64::total_cmp);
            let share = held as f64 / widths.len() as f64;
            assert!((0.7..=0.93).contains(&share), "{name}: held {share}");
            assert!(
                widths[widths.len() / 2] < 9.0,
                "{name}: typically {}x",
                widths[widths.len() / 2]
            );
        }
    }

    /// The longer there is to go, the longer the stretches judged by, and bursts that make
    /// seconds differ wildly average out of minutes.
    #[test]
    fn bursts_matter_less_to_a_long_wait_than_a_short_one() {
        let width = |total, ask_at| {
            let mut widths: Vec<f64> = (0..100)
                .filter_map(|seed| {
                    let mut rng = StdRng::seed_from_u64(seed);
                    let range = try_play(total, ask_at, bursty(&mut rng))?.0.unwrap();
                    Some(range.latest.map_or(f64::INFINITY, |latest| latest / range.soonest))
                })
                .collect();
            widths.sort_by(f64::total_cmp);
            widths[widths.len() / 2]
        };
        let (long, short) = (width(2_000_000_000, 300), width(385_000_000, 300));
        assert!(long < short, "long {long}x, short {short}x");
    }

    /// The speed halves as peers leave: the forecast made after it follows, and one made as
    /// it happens is wide enough to say it doesn't know.
    #[test]
    fn a_change_of_speed_widens_the_range_and_is_then_followed() {
        let halving = |t: usize| if t < 200 { 2_000_000.0 } else { 1_000_000.0 };
        let (before, _) = play(2_000_000_000, 190, halving);
        let (during, finish) = play(2_000_000_000, 260, halving);
        let (after, finish_after) = play(2_000_000_000, 700, halving);
        let width = |range: &TimeLeft| range.latest.map_or(f64::INFINITY, |latest| latest / range.soonest);
        let (before, during, after) = (before.unwrap(), during.unwrap(), after.unwrap());
        assert!(width(&during) > width(&before), "{during:?} against {before:?}");
        assert!(holds(&during, finish), "{during:?} for {finish}");
        assert!(holds(&after, finish_after), "{after:?} for {finish_after}");
        assert!((after.likely - finish_after).abs() < finish_after * 0.05, "{after:?}");
    }

    /// One that stops for stretches at a time can't be given a latest.
    #[test]
    fn a_download_that_keeps_stalling_has_no_latest() {
        let (range, _) = play(3_000_000_000, 300, |t| if t % 100 < 25 { 3_000_000.0 } else { 0.0 });
        let range = range.unwrap();
        assert_eq!(range.latest, None, "{range:?}");
        assert!(range.soonest < range.likely);
    }

    /// Asked every second, the answer moves when a point is added, not each time.
    #[test]
    fn the_range_is_steady_between_points() {
        let mut rng = StdRng::seed_from_u64(7);
        let mut speed = bursty(&mut rng);
        let mut pace = Pace::new();
        let mut left = 1e9;
        let mut speeds_seen = std::collections::BTreeSet::new();
        for t in 0..300 {
            pace.record_at(t as f64, left as u64);
            left -= speed(t);
            if t >= 250 {
                let range = pace.time_left(1_000_000_000, 1.0).unwrap();
                speeds_seen.insert((1e9 / range.likely) as u64);
            }
        }
        assert!(speeds_seen.len() <= 50 / STEP as usize + 1, "{speeds_seen:?}");
    }

    /// Looked at once in a while (a daemon nobody is watching), the gaps are long stretches
    /// and not nonsense.
    #[test]
    fn gaps_between_looks_are_stretches_like_any_other() {
        let mut pace = Pace::new();
        for look in 0..8u64 {
            pace.record_at(look as f64 * 60.0, 1_000_000_000 - look * 60_000_000);
        }
        let range = pace.time_left(580_000_000, 1.0).unwrap();
        assert!((range.likely - 580.0).abs() < 1.0, "{range:?}");
    }
}
