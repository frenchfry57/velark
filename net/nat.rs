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
fn main() {
    let a: Vec<String> = std::env::args().collect();
    let port: u16 = a.get(1).and_then(|p| p.parse().ok()).unwrap_or(0);
    let show = a.get(2).is_some_and(|s| s == "show");
    let s = UdpSocket::bind(("0.0.0.0", port)).unwrap();
    s.set_read_timeout(Some(Duration::from_millis(200))).unwrap();
    let local = s.local_addr().unwrap().port();
    let mut seen = vec![];
    for name in ["stun.l.google.com:19302", "stun1.l.google.com:19302", "stun.cloudflare.com:3478"] {
        let Some(server) = name.to_socket_addrs().ok().and_then(|mut l| l.find(|x| x.is_ipv4())) else { println!("{name}: no name"); continue };
        match ask(&s, server) { None => println!("{name}: no answer"), Some(x) => { println!("{name}: answered{}", if show { format!(" {x}") } else { String::new() }); seen.push(x) } }
    }
    if seen.len() > 1 {
        println!("same public address for all: {}", seen.iter().all(|x| x.ip() == seen[0].ip()));
        println!("same public port for all: {}", seen.iter().all(|x| x.port() == seen[0].port()));
        println!("public port is the local one: {}", seen[0].port() == local);
    }
    let mut own = false;
    if let Ok(u) = UdpSocket::bind("0.0.0.0:0") { if u.connect("192.0.2.1:9").is_ok() { own = seen.first().is_some_and(|x| Ok(x.ip()) == u.local_addr().map(|l| l.ip()).map_err(|_| ())); } }
    println!("no router at all: {own}");
    println!("IPv6 way out: {}", UdpSocket::bind("[::]:0").and_then(|u| u.connect("[2001:db8::1]:9")).is_ok());
}
