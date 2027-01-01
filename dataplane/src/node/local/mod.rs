pub mod interface;
// Only Linux turns packets. The rest compiles everywhere, like its callers.
#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
pub(crate) mod turn;
pub mod writer;

#[cfg(target_os = "linux")]
pub mod reader_tso;
#[cfg(target_os = "linux")]
mod socket;
#[cfg(target_os = "linux")]
pub mod writer_tso;

#[cfg(not(target_os = "linux"))]
pub mod reader;
