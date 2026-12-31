//! Tailscale registration and peer maps, following v1.104.7 (capability 148).
//! The Noise server accepts capability 148 and up. Clients resolve MagicDNS
//! names from their maps. Login links require an operator's approval.
//!
//! Limit HTTP/2 request bodies to 64 KiB. The store limits host names to
//! 255 bytes and rejects NUL in host and user names. Streaming map requests
//! never update stored data. Logout expiry is unchecked text in the client's
//! time zone, so parse it with its offset before deciding whether to log out.
//!
//! A recorded Noise initiation also gets a response. Wait for the first
//! authenticated record before acting on `Handshake::machine`.

pub mod address;
pub mod entry;
pub mod frame;
pub mod keys;
mod map;
pub mod messages;
pub mod noise;
mod policy;
pub mod record;
pub mod server;
mod settings;
mod state;
pub mod store;
mod stream;

pub use settings::TailnetConfig;
