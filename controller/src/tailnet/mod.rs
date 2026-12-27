//! Tailscale control protocol for auth-key registration and peer maps, following
//! v1.104.7 (capability 148). The Noise server accepts capability 148 and up.
//! The store keeps device identities and join keys across restarts. The caller
//! owns HTTP, request size limits and streaming. Browser login and MagicDNS are omitted.

pub mod address;
pub mod frame;
pub mod keys;
pub mod messages;
pub mod noise;
pub mod record;
pub mod store;
