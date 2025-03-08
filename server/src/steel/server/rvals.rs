// src/steel/server/rvals.rs
use std::fmt;

#[derive(Debug)]
pub struct SteelError {
    pub message: String,
}

impl SteelError {
    pub fn new(message: impl Into<String>) -> Self {
        Self { message: message.into() }
    }
}

impl fmt::Display for SteelError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.message)
    }
}

pub trait Custom {}
pub enum SteelVal {
    StringV(String),
    // Add other variants as needed
}
