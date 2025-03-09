// src/steel/server/data_access.rs
// With this implementation
#[derive(Debug)]
pub struct SteelError(String);

impl SteelError {
    pub fn new(message: impl Into<String>) -> Self {
        Self(message.into())
    }
}

impl std::fmt::Display for SteelError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}
