#!/bin/sh
# Put the counters into a checkout.
set -e
n=crates/velark-native/src k=crates/velark-kit/src
cp ../bench/count.rs $n/count.rs
sed -i 's/^mod batch;/mod batch;\npub mod count;/' $n/lib.rs
sed -i 's/set_receive_buffer(&socket, RECEIVE_BUFFER)/set_receive_buffer(\&socket, crate::count::buffer().min(RECEIVE_BUFFER << 4))/' $n/net.rs
sed -i -e 's/^            return Ok(());$/            crate::count::add(0, 1);\n            crate::count::add(1, count as u64);\n&/' \
  -e 's/^                for datagram in buffer\[\.\.m\.len\].*/                crate::count::add(2, m.len.div_ceil(m.stride.max(1)) as u64);\n&/' \
  -e 's/^            row += count;/&\n            crate::count::add(3, count as u64);/' $n/batch.rs
sed -i 's/^            self\.dropped += 1;/&\n            if self.max_age == Some(std::time::Duration::from_millis(150).into()) {\n                crate::count::add(4, 1);\n            }/' $n/unreliable.rs
sed -i 's/^ *self\.lost += 1;/&\n crate::count::add(5, 1);/' $n/recovery.rs
sed -i -e 's/^ *self\.pulse\.beat(now, any_small);/&\n crate::count::add(6, 1);\n crate::count::add(7, self.recovery.window());/' \
  -e 's/^        let probe = self\.recovery\.can_probe();/&\n        if self.backlog.any() \&\& !probe \&\& !self.recovery.can_send(now) {\n            crate::count::add(8, 1);\n        }/' $n/connection.rs
sed -i -e 's/^        if !speaker\.afford(now, size) {/        if kind == StreamKind::Voice {\n            let mut header = Reader(header);\n            header.u32();\n            let wall = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH);\n            let wall = wall.unwrap_or_default().as_micros() as u64;\n            velark_native::count::add(9, 1);\n            velark_native::count::add(10, wall.saturating_sub(header.u64().unwrap_or(wall)));\n        }\n&/' \
  -e 's/^            out\.send(m\.peer, kind\.channel(), message\.clone());/            velark_native::count::add(11, u64::from(kind == StreamKind::Voice));\n&/' $k/streams.rs
sed -i -e 's/^            self\.gather()?;/            let begun = Instant::now();\n&\n            velark_native::count::add(12, begun.elapsed().as_micros() as u64);/' \
  -e 's/^        self\.flush()\.await?;/        let begun = Instant::now();\n&\n        velark_native::count::add(13, begun.elapsed().as_micros() as u64);/' $k/node.rs
cp ../bench/load-flood.rs crates/velark-kit/examples/load.rs
# Every one of the fourteen has to be there.
for i in 0 1 2 3 4 5 6 7 8 9 10 11 12 13; do
  grep -rq "count::add($i," $n $k || { echo "no counter $i"; exit 1; }
done
