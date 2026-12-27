//! Keys out of what a terminal sends.
use std::io::{self, Read};
use tokio::sync::mpsc;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Key {
    Char(char),
    Up,
    Down,
    Left,
    Right,
    Enter,
    Back,
    Escape,
    /// Ctrl-C and Ctrl-D.
    Quit,
}

/// Reads keys in a thread of its own, since that blocks. It ends with the program.
pub fn read() -> mpsc::UnboundedReceiver<Key> {
    let (tell, keys) = mpsc::unbounded_channel();
    std::thread::spawn(move || {
        let mut held = vec![];
        let mut bytes = [0; 256];
        loop {
            let n = match io::stdin().read(&mut bytes) {
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Ok(n @ 1..) => n,
                // The terminal is gone, and nobody can ask us to stop any more.
                _ => {
                    let _ = tell.send(Key::Quit);
                    return;
                }
            };
            held.extend(&bytes[..n]);
            for key in parse(&mut held) {
                if tell.send(key).is_err() {
                    return;
                }
            }
        }
    });
    keys
}

/// Takes keys out of `bytes` and leaves the beginning of a character whose rest is still to
/// come. A terminal writes an escape sequence at once, so an escape at the end is the key.
fn parse(bytes: &mut Vec<u8>) -> Vec<Key> {
    let mut keys = vec![];
    let mut at = 0;
    while let Some(&byte) = bytes.get(at) {
        let rest = &bytes[at + 1..];
        let (key, len) = match (byte, rest) {
            (3 | 4, _) => (Some(Key::Quit), 1),
            (b'\r' | b'\n', _) => (Some(Key::Enter), 1),
            (8 | 127, _) => (Some(Key::Back), 1),
            (27, [b'[' | b'O', rest @ ..]) => {
                // Numbers first, then the letter that says what it is.
                let end = rest.iter().position(|b| (0x40..=0x7e).contains(b));
                let key = match end.map(|i| rest[i]) {
                    Some(b'A') => Some(Key::Up),
                    Some(b'B') => Some(Key::Down),
                    Some(b'C') => Some(Key::Right),
                    Some(b'D') => Some(Key::Left),
                    _ => None,
                };
                (key, 3 + end.unwrap_or(rest.len()))
            }
            (27, _) => (Some(Key::Escape), 1),
            (0..32, _) => (None, 1),
            _ => {
                let len = match byte {
                    0..0x80 => 1,
                    0x80..0xe0 => 2,
                    0xe0..0xf0 => 3,
                    _ => 4,
                };
                let Some(char) = bytes.get(at..at + len) else {
                    break;
                };
                match std::str::from_utf8(char) {
                    Ok(text) => (text.chars().next().map(Key::Char), len),
                    Err(_) => (None, 1),
                }
            }
        };
        keys.extend(key);
        at += len;
    }
    bytes.drain(..at.min(bytes.len()));
    keys
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keys_come_out_whole() {
        let mut bytes = "aé\r\x7f\x1b[A\x1bOD\x1b[1;5C\x1b[3~\x1b"
            .as_bytes()
            .to_vec();
        let expected = [
            Key::Char('a'),
            Key::Char('é'),
            Key::Enter,
            Key::Back,
            Key::Up,
            Key::Left,
            Key::Right,
            Key::Escape,
        ];
        assert_eq!(parse(&mut bytes), expected);
        assert!(bytes.is_empty());
        // One character in two reads.
        bytes.extend(&"€".as_bytes()[..2]);
        assert_eq!(parse(&mut bytes), []);
        bytes.extend(&"€\x03".as_bytes()[2..]);
        assert_eq!(parse(&mut bytes), [Key::Char('€'), Key::Quit]);
        // Whatever comes, nothing breaks.
        for a in 0..=255 {
            for b in 0..=255 {
                parse(&mut vec![a, b, b'[', a, b]);
            }
        }
    }
}
