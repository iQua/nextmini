//! Tailscale control protocol for auth-key registration and peer maps, following
//! v1.104.7 (capability 148). The Noise server accepts capability 148 and up.
//! The caller owns HTTP and streaming. Browser login and MagicDNS are omitted.
//!
//! Limit request bodies to 1 MiB before parsing. The store limits host names to
//! 255 bytes and rejects NUL in host and user names. Streaming map requests
//! never update stored data. Logout expiry is unchecked text in the client's
//! time zone, so parse it with its offset before deciding whether to log out.
//!
//! A recorded Noise initiation also gets a response. Wait for the first
//! authenticated record before acting on `Handshake::machine`.

pub mod address;
pub mod frame;
pub mod keys;
pub mod messages;
pub mod noise;
pub mod record;
pub mod server;
mod settings;
mod state;
pub mod store;
mod stream;

pub use settings::TailnetConfig;
