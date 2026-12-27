#[cfg(test)]
mod review {
    use super::*;
    use crate::sim::net::*;
    /// What packets of a peer cost to receive: ordinary ones, and ones that change keys each time.
    #[test]
    fn review_cost_of_changes_of_keys() {
        for (name, step) in [("ordinary", 0), ("changes", 1000)].repeat(5) {
            let mut net = Net::new(&[ChannelConfig::reliable(1)], Link::clean(20 * MS), 1);
            net.run_for(Duration::from_secs(1));
            let mut theirs = net.now;
            let mut packets = vec![];
            for _ in 0..10_000 {
                theirs += Duration::from_secs(step);
                let mut buf = [0; 100];
                let c = net.conn(1);
                let (_, n) = c.sealer.seal(theirs, 1, &mut buf, HEADER, HEADER).unwrap();
                packets.push(buf[..n].to_vec());
            }
            let now = net.now;
            let c = net.conn(0);
            let mut taken = 0;
            let start = std::time::Instant::now();
            for p in &mut packets {
                if let Some(plain) = c.open(now, p) {
                    let plain = plain.to_vec();
                    c.process(now, &plain, |_, _| {}).unwrap();
                    taken += 1;
                }
            }
            let each = start.elapsed() / 10_000;
            println!("REVIEW {name}: {taken} of 10000 taken, {each:?} a packet");
        }
    }
}
