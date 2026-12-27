//! A single IPv4 TCP endpoint driven by the caller's packets and monotonic clock.

// --all-targets also builds a lib test harness despite test = false.
// Fuchsia's cfg(test) modules depend on its platform. tests/endpoint.rs
// exercises the ordinary library, including all wrapper code.
#![cfg(not(test))]

extern crate alloc;

mod internal;

pub use internal::endpoint::{Endpoint, State};
