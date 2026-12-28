// Tells how the router in front of us maps UDP ports. Never prints an address of ours,
// unless told to with "show" (used only on GitHub's machine, whose address is no secret).
use std::{net::*, time::*};
fn ask(s: &UdpSocket, server: SocketAddr) -> Option<SocketAddr> {
    let t = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos().to_be_bytes();
    let mut q = vec![0, 1, 0, 0, 0x21, 0x12, 0xa4, 0x42]; q.extend(&t[4..16]);
    for _ in 0..4 {
        s.send_to(&q, server).ok()?;
        let mut b = [0; 512];
        let until = Instant::now() + Duration::from_millis(700);
        while Instant::now() < until {
            let Ok((n, from)) = s.recv_from(&mut b) else { continue };
            if from != server || n < 20 || b[4..20] != q[4..20] { continue }
            let mut i = 20;
            while i + 4 <= n {
                let (k, l) = (u16::from_be_bytes([b[i], b[i+1]]), u16::from_be_bytes([b[i+2], b[i+3]]) as usize);
                if k == 0x20 && l >= 8 && i + 12 <= n {
                    let p = u16::from_be_bytes([b[i+6], b[i+7]]) ^ 0x2112;
                    let ip = [b[i+8]^0x21, b[i+9]^0x12, b[i+10]^0xa4, b[i+11]^0x42];
                    return Some((Ipv4Addr::from(ip), p).into());
                }
                i += 4 + l.div_ceil(4) * 4;
            }
        }
    }
    None
}
// meet <port1> <port2> <file for our public addresses> <file with those of the other>
// Finds out how two sockets look from outside, keeps them open in the router, and once the
// other file exists sends to the other until both ways work. Prints no address.
fn main() {
    let a: Vec<String> = std::env::args().collect();
    let sockets: Vec<UdpSocket> = a[1..3].iter().map(|p| UdpSocket::bind(("0.0.0.0", p.parse::<u16>().unwrap())).unwrap()).collect();
    for s in &sockets { s.set_read_timeout(Some(Duration::from_millis(200))).unwrap(); }
    let server = || "stun.l.google.com:19302".to_socket_addrs().ok().and_then(|mut l| l.find(|x| x.is_ipv4()));
    let ours = || -> Option<String> { let at = server()?; Some(sockets.iter().map(|s| ask(s, at).map(|x| x.to_string())).collect::<Option<Vec<_>>>()?.join(" ")) };
    let first = ours().expect("no public address"); std::fs::write(&a[3], &first).unwrap();
    println!("public addresses found");
    let (start, mut fresh) = (Instant::now(), Instant::now());
    let theirs: Vec<SocketAddr> = loop {
        if let Ok(t) = std::fs::read_to_string(&a[4]) { let l: Vec<_> = t.split_whitespace().filter_map(|x| x.parse().ok()).collect(); if l.len() == 2 { break l } }
        if fresh.elapsed() > Duration::from_secs(10) { fresh = Instant::now(); if let Some(o) = ours() && o != first { println!("our public address changed"); std::process::exit(3) } }
        if start.elapsed() > Duration::from_secs(1500) { println!("the other never came"); std::process::exit(2) }
        std::thread::sleep(Duration::from_millis(300));
    };
    let (mut heard, mut answered, start) = ([false; 2], [false; 2], Instant::now());
    let mut done: Option<Instant> = None;
    while start.elapsed() < Duration::from_secs(600) {
        for (i, s) in sockets.iter().enumerate() {
            let _ = s.send_to(if heard[i] { b"velark meet 2" } else { b"velark meet 1" }, theirs[i]);
            let mut b = [0; 64];
            while let Ok((n, from)) = s.recv_from(&mut b) {
                if from.ip() == theirs[i].ip() && b[..n].starts_with(b"velark meet") {
                    if from != theirs[i] { println!("socket {i}: from another port than expected"); }
                    heard[i] = true; answered[i] |= b[n - 1] == b'2';
                }
            }
        }
        if heard == [true; 2] && answered == [true; 2] {
            // A little longer, so that the other hears it too.
            if done.get_or_insert_with(Instant::now).elapsed() > Duration::from_secs(2) { println!("both ways work, after {:.1} s", start.elapsed().as_secs_f32()); return }
        }
    }
    println!("no way: heard {heard:?}, answered {answered:?}"); std::process::exit(1);
}
