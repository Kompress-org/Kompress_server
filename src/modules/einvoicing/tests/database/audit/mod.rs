//! eFaktúra audit before the January 2027 start.
//!
//! Each test states the correct behaviour, so it fails while its problem exists.
//! A panic that starts with `setup:` means the test itself is wrong, not the program.

mod content;
mod credit_notes;
mod layouts;
mod receiving;
mod sending;
