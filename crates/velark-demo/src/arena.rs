//! What host and players agree on: the arena, and what their messages look like.
use std::{fmt, net::SocketAddr, str::FromStr};
use velark_kit::{MemberId, PublicKey, key_from_text, key_to_text};

/// The only room of the server.
pub const ROOM: &str = "arena";
pub const WIDTH: u8 = 42;
pub const HEIGHT: u8 = 28;
pub const COINS: u32 = 4;
/// Cells a second that somebody at the keyboard makes. Bots are slower.
pub const SPEED: f32 = 14.0;
pub const MAX_NAME: usize = 12;
pub const MAX_CHAT: usize = 200;

// ---- calls, and the codes of refusals ----

/// Take a coin: its number, and the place where the player saw it. The answer is empty.
pub const GRAB: u16 = 1;
/// The server rolls a dice, tells everybody, and answers with the number.
pub const ROLL: u16 = 2;
/// Nothing but an empty answer, to see how long that takes.
pub const PING: u16 = 3;

/// Somebody else had the coin first.
pub const TOO_LATE: u16 = 1;
pub const NOT_UNDERSTOOD: u16 = 2;
/// The server does not believe that the player is at that coin.
pub const TOO_FAR: u16 = 3;
/// To a join without a usable name, or to another room.
pub const NOT_WELCOME: u8 = 1;

// ---- the state of the room ----

/// The keys below this one are the coins, those above are players by their member id.
const PLAYERS: u32 = 1 << 16;

pub fn coin_value((x, y): (u8, u8)) -> [u8; 2] {
    [x, y]
}
pub fn player_key(member: MemberId) -> u32 {
    PLAYERS + member.get()
}
pub fn player_value(name: &str, score: u32) -> Vec<u8> {
    [&score.to_be_bytes(), name.as_bytes()].concat()
}

/// What the state says about one key.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Fact {
    Coin(u32, Option<(u8, u8)>),
    Player(MemberId, Option<(String, u32)>),
}
/// `None` if a value makes no sense, for example from a newer server.
pub fn read_state(key: u32, value: Option<&[u8]>) -> Option<Fact> {
    if key < PLAYERS {
        let place = value.map(|v| v.try_into().map(|[x, y]: [u8; 2]| (x, y)));
        return Some(Fact::Coin(key, place.transpose().ok()?));
    }
    let player = match value {
        None => None,
        Some(value) => {
            let (score, name) = value.split_first_chunk()?;
            let name = clean(&String::from_utf8_lossy(name), MAX_NAME);
            Some((name, u32::from_be_bytes(*score)))
        }
    };
    Some(Fact::Player(MemberId::from(key - PLAYERS), player))
}

// ---- positions, the frames of a stream ----

/// A place in the arena. Finer than a cell, so that movement looks smooth.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct Spot {
    pub x: f32,
    pub y: f32,
}
const PARTS: f32 = 1024.0;
impl Spot {
    pub fn write(self) -> [u8; 4] {
        let part = |v: f32| ((v * PARTS) as u16).to_be_bytes();
        let ([a, b], [c, d]) = (part(self.x), part(self.y));
        [a, b, c, d]
    }
    pub fn read(bytes: &[u8]) -> Option<Self> {
        let [a, b, c, d] = bytes.try_into().ok()?;
        let part = |bytes| f32::from(u16::from_be_bytes(bytes)) / PARTS;
        Some(Self {
            x: part([a, b]),
            y: part([c, d]),
        })
    }
    /// The nearest place that is inside.
    pub fn inside(self) -> Self {
        Self {
            x: self.x.clamp(0.0, f32::from(WIDTH) - 0.01),
            y: self.y.clamp(0.0, f32::from(HEIGHT) - 0.01),
        }
    }
    /// On the way to `to`, but at most `far` from here.
    pub fn towards(self, to: Self, far: f32) -> Self {
        let (x, y) = (to.x - self.x, to.y - self.y);
        let part = (far / x.hypot(y)).min(1.0);
        Self {
            x: self.x + x * part,
            y: self.y + y * part,
        }
    }
    pub fn touches(self, place: (u8, u8)) -> bool {
        self.near(place, 0.0)
    }
    /// Whether it would touch that place if it were up to `more` closer.
    pub fn near(self, (x, y): (u8, u8), more: f32) -> bool {
        (self.x - f32::from(x) - 0.5).abs() < 1.2 + more
            && (self.y - f32::from(y) - 0.5).abs() < 1.7 + more
    }
}

// ---- text ----

/// Text of somebody else, safe to show: without control characters, which could take over
/// the terminal, and not longer than `most` characters.
pub fn clean(text: &str, most: usize) -> String {
    let visible = text.chars().filter(|c| !c.is_control());
    visible.take(most).collect::<String>().trim().to_owned()
}

/// Where the server is and how to recognise it, in one word: `192.0.2.1:7777/<64 digits>`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Invite {
    pub addr: SocketAddr,
    pub key: PublicKey,
}
impl fmt::Display for Invite {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}/{}", self.addr, key_to_text(&self.key))
    }
}
impl FromStr for Invite {
    type Err = &'static str;
    fn from_str(text: &str) -> Result<Self, Self::Err> {
        let (addr, key) = text.trim().split_once('/').ok_or("no / in the line")?;
        Ok(Self {
            addr: addr.parse().map_err(|_| "bad address in the line")?,
            key: key_from_text(key).ok_or("the key after the / has 64 hex digits")?,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn what_is_written_can_be_read() {
        let member = MemberId::from(7);
        let state = |key, value: &[u8]| read_state(key, Some(value));
        assert_eq!(
            state(player_key(member), &player_value("Ann", 3)),
            Some(Fact::Player(member, Some(("Ann".into(), 3))))
        );
        assert_eq!(
            read_state(player_key(member), None),
            Some(Fact::Player(member, None))
        );
        assert_eq!(
            state(2, &coin_value((4, 5))),
            Some(Fact::Coin(2, Some((4, 5))))
        );
        assert_eq!((state(2, b"abc"), state(PLAYERS, b"abc")), (None, None));

        let corner = Spot { x: 99.0, y: 27.5 }.inside();
        let read = Spot::read(&corner.write()).unwrap();
        assert!((corner.x - read.x).abs() < 0.01 && read.y == 27.5);
        assert_eq!(Spot::read(b"abc"), None);

        for addr in ["127.0.0.1:7777", "[::1]:7777"] {
            let addr = addr.parse().unwrap();
            let invite = Invite { addr, key: [9; 32] };
            assert_eq!(invite.to_string().parse(), Ok(invite));
        }
        assert!("127.0.0.1:7777".parse::<Invite>().is_err());
    }

    #[test]
    fn nobody_controls_the_terminal_of_others() {
        assert_eq!(clean(" \x1b[2JAnn\r\n\u{9b}5m ", 20), "[2JAnn5m");
        assert_eq!(clean("abcdef", 3), "abc");
    }

    #[test]
    fn nobody_gets_further_than_they_may() {
        let start = Spot { x: 1.0, y: 1.0 };
        let goal = Spot { x: 4.0, y: 5.0 };
        assert_eq!(start.towards(goal, 2.5), Spot { x: 2.5, y: 3.0 });
        assert_eq!(start.towards(goal, 9.0), goal);
        // Standing still is no division by zero.
        assert_eq!(goal.towards(goal, 0.0), goal);
        assert!(goal.touches((3, 4)) && !goal.touches((8, 4)));
        assert!(goal.near((8, 4), 4.0) && !goal.near((9, 4), 4.0));
    }
}
