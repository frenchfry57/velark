#![doc = include_str!("../README.md")]
#![forbid(unsafe_code)]

pub mod arena;
pub mod bots;
pub mod host;
mod keys;
pub mod line;
pub mod play;
pub mod player;
mod screen;
pub mod track;

pub type Failure = Box<dyn std::error::Error + Send + Sync>;
