set -e
cargo +stable test --release --locked -p velark-native --lib --no-run 2>&1 | grep -E "^error|warning: unused|-->" || true
for v in "0 0" "1 0" "0 0.5" "0 1" "1 0.5" "1 1" "1 1.5"; do
  set -- $v; export UNDO=$1 HELD=$2; echo "=== UNDO=$1 HELD=$2"
  cargo +stable test --release --locked -p velark-native --lib report_held_up -- --ignored --nocapture 2>/dev/null | grep "^|"
done
