
#[cfg(test)]
mod review {
    use super::*;
    use crate::sim::net::*;
    /// A peer that changes keys with every packet, and leaves one packet late at each end.
    #[test]
    fn review_late_over_many_changes_of_keys() {
        for jumps in [0u64, 1, 10, 100, 1000].repeat(3) {
            let mut net = Net::new(&[ChannelConfig::reliable(1)], Link::clean(20 * MS), 1);
            net.run_for(Duration::from_secs(1));
            let mut now = net.now;
            let mut packets = vec![];
            let mut make = |c: &mut Connection, now, frame: &[u8]| {
                let mut buf = [0; 100];
                buf[HEADER..HEADER + frame.len()].copy_from_slice(frame);
                let (_, n) = c.sealer.seal(now, 1, &mut buf, HEADER, HEADER + frame.len()).unwrap();
                buf[..n].to_vec()
            };
            let a = make(net.conn(1), now, &[]);
            packets.push(make(net.conn(1), now, &[]));
            packets.push(a);
            for _ in 0..jumps {
                now += Duration::from_secs(1000);
                packets.push(make(net.conn(1), now, &[]));
            }
            let late = make(net.conn(1), now, &[F_PING]);
            packets.push(make(net.conn(1), now, &[]));
            packets.push(late);
            let now = net.now;
            let c = net.conn(0);
            let (count, bytes) = (packets.len(), packets.iter().map(Vec::len).sum::<usize>());
            let start = std::time::Instant::now();
            for mut p in packets {
                let Some(plain) = c.open(now, &mut p) else { continue };
                c.process(now, &plain.to_vec(), |_, _| {}).unwrap();
            }
            let opened = start.elapsed();
            let mut out = [0; MAX_DATAGRAM];
            let start = std::time::Instant::now();
            let mut sent = 0;
            while sent < 1000 && c.poll_transmit(now, &mut out).is_some() {
                sent += 1;
            }
            println!("REVIEW {jumps} jumps: {count} packets, {bytes} bytes, opened in {opened:?}, then {sent} sent in {:?}", start.elapsed());
        }
    }
}
