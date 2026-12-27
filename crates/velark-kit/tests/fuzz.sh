#!/usr/bin/env bash
# Run all seeded tests of the engine and the kit with fresh seeds for a time.
#
#   crates/velark-kit/tests/fuzz.sh [seconds] [first seed]
#
# Four processes at once. A test that fails names its seed and goes on behind it, so one
# fault does not hide the next. The script fails at the end if there was any.
set -u
cd "$(dirname "$0")/../../.."
seconds=${1:-600} first=${2:-1000000}
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
: > "$work/failures"

# Fast code that still stops at an overflow or a broken assumption.
export CARGO_PROFILE_RELEASE_DEBUG_ASSERTIONS=true CARGO_PROFILE_RELEASE_OVERFLOW_CHECKS=true
build() { # name, what to test
  local name=$1 path
  shift
  cargo test --locked --release "$@" --no-run 2> "$work/build" || { cat "$work/build"; exit 1; }
  path=$(sed -n 's/.*Executable.*(\(.*\))$/\1/p' "$work/build" | head -1)
  cp "$path" "$work/$name" || exit 1
}
build native -p velark-native --lib
build chaos -p velark-native --test chaos
build kit -p velark-kit --lib

end=$((SECONDS + seconds))
failed() { # what, log
  echo "FAILED: $1" | tee -a "$work/failures"
  grep -a -A 25 panicked "$2" | head -n 60
}
# For a test that takes a time and stops at its first bad seed.
timed() { # program, test, first seed
  local seed=$3 log="$work/$2-$3.log" left bad
  while left=$((end - SECONDS)) && [ "$left" -gt 5 ]; do
    if FUZZ_SEED=$seed FUZZ_SECS=$left "$work/$1" "$2" --nocapture > "$log" 2>&1; then
      break
    fi
    bad=$(sed -n 's/.*FUZZ_SEED=\([0-9]*\) .*/\1/p' "$log" | tail -n 1)
    failed "$2 with FUZZ_SEED=${bad:-$seed or later} FUZZ_COUNT=1" "$log"
    seed=$((${bad:-$((seed + 1000))} + 1))
  done
  grep -a 'fuzz: seeds' "$log" | sed "s/^/$2, /"
}
# For tests that take a number of seeds. The seeds of one turn are named before it fails.
turns() {
  local seed=$first log="$work/turns.log"
  while [ $SECONDS -lt $end ]; do
    SEED=$seed SEEDS=10 "$work/chaos" --nocapture > "$log" 2>&1 ||
      failed "chaos with SEED=$seed SEEDS=10" "$log"
    CHAOS_FROM=$seed CHAOS=40 "$work/native" chaos_breaks_no_promise > "$log" 2>&1 ||
      failed "chaos_breaks_no_promise with CHAOS_FROM=$seed CHAOS=40" "$log"
    PIPES_FROM=$seed PIPES=40 "$work/kit" random_sessions_lose > "$log" 2>&1 ||
      failed "random_sessions_lose_and_invent_nothing with PIPES_FROM=$seed PIPES=40" "$log"
    SEED_FROM=$seed SEED_TIMES=4 "$work/kit" > "$log" 2>&1 ||
      failed "tests of velark-kit with SEED_FROM=$seed SEED_TIMES=4" "$log"
    seed=$((seed + 2000))
  done
  echo "tests that take a number of seeds: $(((seed - first) / 2000)) turns"
}
timed native fuzz_endpoints "$first" &
timed native fuzz_endpoints $((first + 100000000)) &
timed kit fuzz_messages "$first" &
turns &
wait
[ ! -s "$work/failures" ] || { echo; cat "$work/failures"; exit 1; }
