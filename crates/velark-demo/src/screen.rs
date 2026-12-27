//! What the terminal shows. Everything is drawn into a grid of cells first, and only rows
//! that changed go out, so that it does not flicker and works over a slow remote shell.
use crate::arena::{HEIGHT, Spot, WIDTH};
use std::{collections::VecDeque, fmt::Write};

#[derive(Clone, Copy, PartialEq)]
struct Cell {
    char: char,
    /// Colors out of the 256 that terminals know.
    color: u8,
    back: Option<u8>,
}
const EMPTY: Cell = Cell {
    char: ' ',
    color: TEXT,
    back: None,
};
pub const TEXT: u8 = 252;
pub const FAINT: u8 = 244;
pub const GOLD: u8 = 220;
pub const ALARM: u8 = 203;
const FRAME: u8 = 240;
const PLAYERS: [u8; 7] = [81, 213, 114, 208, 141, 203, 39];

pub fn player_color(id: u32) -> u8 {
    PLAYERS[id as usize % PLAYERS.len()]
}

pub struct Canvas {
    columns: usize,
    cells: Vec<Cell>,
}
impl Canvas {
    fn new(columns: usize, rows: usize) -> Self {
        let cells = vec![EMPTY; columns * rows];
        Self { columns, cells }
    }
    fn cell(&mut self, x: usize, y: usize) -> Option<&mut Cell> {
        if x >= self.columns {
            return None;
        }
        self.cells.get_mut(y * self.columns + x)
    }
    /// What does not fit is cut off. Returns the column after the text.
    fn text(&mut self, x: usize, y: usize, color: u8, text: &str) -> usize {
        let mut at = x;
        for char in text.chars() {
            if let Some(cell) = self.cell(at, y) {
                *cell = Cell {
                    char,
                    color,
                    back: cell.back,
                };
            }
            at += 1;
        }
        at
    }
    /// One of the two halves of a cell, so that a cell is about as high as it is wide.
    fn block(&mut self, x: usize, half: usize, color: u8) {
        let Some(cell) = self.cell(x, half / 2) else {
            return;
        };
        let other = match cell.char {
            '▀' if !half.is_multiple_of(2) => Some(cell.color),
            '▄' if half.is_multiple_of(2) => Some(cell.color),
            _ => None,
        };
        *cell = Cell {
            char: if half.is_multiple_of(2) { '▀' } else { '▄' },
            color,
            back: other,
        };
    }
    fn rows(&self) -> impl Iterator<Item = &[Cell]> {
        self.cells.chunks(self.columns)
    }
}

/// All that is to be seen.
#[derive(Default)]
pub struct View {
    pub title: String,
    /// Shown at the right of the title, for example that the line is bad.
    pub alarm: String,
    pub coins: Vec<(u8, u8)>,
    /// Color, name, score and place. A player whose place is not known yet has none. The
    /// one at the keyboard comes last and is drawn over the others.
    pub players: Vec<(u8, String, u32, Option<Spot>)>,
    /// Name and value.
    pub meters: Vec<(&'static str, String)>,
    /// Color and text, the newest last.
    pub chat: VecDeque<(u8, String)>,
    pub typing: Option<String>,
}

const ARENA_COLUMNS: usize = WIDTH as usize + 2;
const ARENA_ROWS: usize = HEIGHT as usize / 2 + 2;
/// Room beside the arena for scores and chat.
const SIDE: usize = 30;
const KEYS: &str = "arrows move  enter chat  r dice  f big file  b bad line  q quit";
const FEW_KEYS: &str = "arrows,enter:chat r:dice f:file b:line q";

impl View {
    pub fn draw(&self, columns: usize, rows: usize) -> Canvas {
        let mut canvas = Canvas::new(columns, rows);
        let below = 1 + ARENA_ROWS;
        let meters = self.meters.len();
        let wide = columns >= ARENA_COLUMNS + 1 + SIDE;
        // Beside each other, or on a phone one below the other.
        let least = below + meters + if wide { 1 } else { 4 };
        if columns < ARENA_COLUMNS || rows < least {
            let least = format!("needs {ARENA_COLUMNS} x {least}, this is {columns} x {rows}");
            canvas.text(0, 0, ALARM, "The window is too small:");
            canvas.text(0, 1, ALARM, &least);
            canvas.text(0, 2, FAINT, "q quits");
            return canvas;
        }
        let end = canvas.text(0, 0, TEXT, &self.title);
        let width = if wide { columns } else { ARENA_COLUMNS };
        let alarm = width.saturating_sub(self.alarm.chars().count());
        canvas.text(alarm.max(end + 1), 0, ALARM, &self.alarm);
        self.arena(&mut canvas);
        for (i, (name, value)) in self.meters.iter().enumerate() {
            canvas.text(0, below + i, FAINT, name);
            canvas.text(6, below + i, TEXT, value);
        }

        let last = rows - 1;
        match &self.typing {
            Some(text) => {
                // The end of a long line is what one is typing.
                let room = columns.saturating_sub(4);
                let skip = text.chars().count().saturating_sub(room);
                let text: String = text.chars().skip(skip).collect();
                let end = canvas.text(0, last, GOLD, &format!("> {text}"));
                canvas.text(end, last, GOLD, "_");
            }
            None => {
                let keys = if columns >= KEYS.len() {
                    KEYS
                } else {
                    FEW_KEYS
                };
                canvas.text(0, last, FAINT, keys);
            }
        }
        if wide {
            let x = ARENA_COLUMNS + 1;
            let shown = self.players.len().min(8);
            for (i, (color, name, score, _)) in self.ranking().take(shown).enumerate() {
                canvas.text(x, 1 + i, *color, &format!("{score:>4}  {name}"));
            }
            self.chat(&mut canvas, x, 2 + shown, last);
        } else {
            let mut x = 0;
            let y = below + meters;
            for (color, name, score, _) in self.ranking() {
                x = canvas.text(x, y, *color, &format!("{name} {score}")) + 2;
            }
            self.chat(&mut canvas, 0, y + 1, last);
        }
        canvas
    }
    fn ranking(&self) -> impl Iterator<Item = &(u8, String, u32, Option<Spot>)> {
        let mut players: Vec<_> = self.players.iter().collect();
        players.sort_by_key(|p| std::cmp::Reverse(p.2));
        players.into_iter()
    }
    fn arena(&self, canvas: &mut Canvas) {
        let line = "─".repeat(WIDTH.into());
        canvas.text(0, 1, FRAME, &format!("┌{line}┐"));
        canvas.text(0, ARENA_ROWS, FRAME, &format!("└{line}┘"));
        for y in 2..ARENA_ROWS {
            canvas.text(0, y, FRAME, "│");
            canvas.text(ARENA_COLUMNS - 1, y, FRAME, "│");
        }
        for &(x, y) in &self.coins {
            canvas.text(1 + usize::from(x), 2 + usize::from(y) / 2, GOLD, "◆");
        }
        // Names first, so that they cover nobody.
        let places = || {
            let known = self.players.iter().filter_map(|p| Some((p, p.3?)));
            known.map(|(p, at)| (p, 1 + at.x as usize, 4 + at.y as usize))
        };
        for ((_, name, ..), x, half) in places() {
            let len = name.chars().count();
            let fits = x + 2 + len < ARENA_COLUMNS;
            let at = if fits {
                x + 2
            } else {
                x.saturating_sub(len + 1)
            };
            canvas.text(at, half / 2, FAINT, name);
        }
        for ((color, ..), x, half) in places() {
            canvas.block(x, half, *color);
        }
    }
    /// The newest lines at the bottom, long ones over several rows.
    fn chat(&self, canvas: &mut Canvas, x: usize, top: usize, bottom: usize) {
        let width = canvas.columns.saturating_sub(x).max(1);
        let mut y = bottom;
        for (color, text) in self.chat.iter().rev() {
            let chars: Vec<char> = text.chars().collect();
            for part in chars.chunks(width).rev() {
                if y <= top {
                    return;
                }
                y -= 1;
                canvas.text(x, y, *color, &part.iter().collect::<String>());
            }
        }
    }
}

/// What the terminal shows now, to send only what is different.
#[derive(Default)]
pub struct Shown {
    size: (usize, usize),
    rows: Vec<Vec<Cell>>,
}
impl Shown {
    /// The bytes that turn what is shown into `canvas`.
    pub fn update(&mut self, canvas: &Canvas) -> String {
        let mut out = String::new();
        let size = (canvas.columns, canvas.cells.len());
        if self.size != size {
            self.size = size;
            self.rows.clear();
            out.push_str("\x1b[0m\x1b[2J");
        }
        for (y, row) in canvas.rows().enumerate() {
            if self.rows.get(y).is_some_and(|old| old == row) {
                continue;
            }
            let _ = write!(out, "\x1b[{};1H", y + 1);
            let mut now = None;
            for cell in row {
                let colors = (cell.color, cell.back);
                if now != Some(colors) {
                    now = Some(colors);
                    let _ = write!(out, "\x1b[0;38;5;{}m", cell.color);
                    if let Some(back) = cell.back {
                        let _ = write!(out, "\x1b[48;5;{back}m");
                    }
                }
                out.push(cell.char);
            }
            match self.rows.get_mut(y) {
                Some(old) => *old = row.to_vec(),
                None => self.rows.push(row.to_vec()),
            }
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn view() -> View {
        View {
            title: "Velark demo".into(),
            alarm: "BAD LINE".into(),
            coins: vec![(3, 4)],
            players: vec![
                (1, "Ann".into(), 2, Some(Spot { x: 10.0, y: 6.9 })),
                (2, "Ben".into(), 5, Some(Spot { x: 10.0, y: 7.0 })),
                (3, "Cleo".into(), 0, Some(Spot { x: 41.9, y: 27.9 })),
                (4, "Dan".into(), 1, None),
            ],
            meters: vec![("line", "all is well".into()); 4],
            chat: (0..50).map(|i| (1, format!("chat {i}"))).collect(),
            typing: None,
        }
    }
    fn rows(canvas: &Canvas) -> Vec<String> {
        let row = |row: &[Cell]| row.iter().map(|c| c.char).collect::<String>();
        canvas.rows().map(row).collect()
    }

    #[test]
    fn everything_has_its_place() {
        let wide = rows(&view().draw(80, 24));
        assert!(wide[0].starts_with("Velark demo ") && wide[0].ends_with(" BAD LINE"));
        assert_eq!(wide[4].chars().nth(4), Some('◆'));
        // Two players in the two halves of one cell.
        let both = view().draw(80, 24).cells[5 * 80 + 11];
        assert!((both.char, both.color, both.back) == ('▄', 2, Some(1)));
        assert!(wide[15].contains("Cleo ▄│"), "{}", wide[15]);
        assert!(wide[1].contains("   5  Ben"), "the best first");
        assert!(wide[22].ends_with(&format!("{:<35}", "chat 49")));
        assert!(wide[23].starts_with("arrows move"));

        let tall = rows(&view().draw(44, 30));
        assert!(tall[21].starts_with("Ben 5  Ann 2  Dan 1  Cleo 0"));
        assert!(tall[28].starts_with("chat 49"));
    }

    #[test]
    fn it_fits_any_window() {
        let mut view = view();
        view.typing = Some("a long line ".repeat(20));
        for columns in 1..120 {
            for rows in 1..40 {
                let canvas = view.draw(columns, rows);
                assert_eq!(canvas.cells.len(), columns * rows);
            }
        }
    }

    #[test]
    fn only_what_changed_is_sent() {
        let mut shown = Shown::default();
        let mut view = view();
        assert!(
            shown
                .update(&view.draw(80, 24))
                .starts_with("\x1b[0m\x1b[2J")
        );
        assert_eq!(shown.update(&view.draw(80, 24)), "");
        view.typing = Some("hi".into());
        let sent = shown.update(&view.draw(80, 24));
        assert!(sent.starts_with("\x1b[24;1H\x1b[0;38;5;220m> hi_") && sent.len() < 200);
    }
}
