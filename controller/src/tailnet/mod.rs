//! Wire formats for Tailscale v1.104.7 and newer clients (capability 148+).
//! This covers control traffic for auth-key registration and peer maps.
//! Transport, storage, authorization and map streaming belong to the server.

pub mod frame;
pub mod keys;
pub mod messages;
pub mod noise;
pub mod record;
