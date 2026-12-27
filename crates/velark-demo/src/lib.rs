#![doc = include_str!("../README.md")]
#![forbid(unsafe_code)]

pub mod arena;
pub mod bots;
pub mod host;
pub mod line;
pub mod player;
pub mod track;

pub type Failure = Box<dyn std::error::Error + Send + Sync>;
