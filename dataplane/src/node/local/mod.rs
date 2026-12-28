pub mod interface;
pub mod writer;

#[cfg(target_os = "linux")]
pub mod reader_tso;
#[cfg(target_os = "linux")]
mod socket;
#[cfg(target_os = "linux")]
pub mod writer_tso;

#[cfg(not(target_os = "linux"))]
pub mod reader;
