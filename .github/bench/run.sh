# Lines of `variants`: part, report, name, settings. A star runs in every part.
bin=$(ls -t target/release/deps/velark_native-* | grep -v '\.d$' | head -1)
while read -r part report name vars; do
  [ "$part" = "$1" ] || continue
  start=$SECONDS
  env $vars "$bin" "$report" --ignored --nocapture 2>&1 | grep -v "^running\|^$\|^test " | sed "s/^/$name: /"
  echo "$name: took $((SECONDS-start)) s"
done < .github/bench/variants
