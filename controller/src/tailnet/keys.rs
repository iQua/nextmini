use std::{fmt, str::FromStr};

use chacha20poly1305::aead::common::getrandom;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use x25519_dalek::{PublicKey, StaticSecret};

pub struct ServerKey(pub(super) StaticSecret);

impl ServerKey {
    pub fn generate() -> Result<Self, getrandom::Error> {
        let mut bytes = [0; 32];
        getrandom::fill(&mut bytes)?;
        Ok(Self(StaticSecret::from(bytes)))
    }

    pub fn public(&self) -> MachineKey {
        MachineKey(PublicKey::from(&self.0).to_bytes())
    }
}

impl fmt::Debug for ServerKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ServerKey([redacted])")
    }
}

fn parse_hex(hex: &str) -> Option<[u8; 32]> {
    if hex.len() != 64 {
        return None;
    }
    let (pairs, _) = hex.as_bytes().as_chunks::<2>();
    let mut bytes = [0; 32];
    for (byte, &[high, low]) in bytes.iter_mut().zip(pairs) {
        let high = char::from(high).to_digit(16)?;
        let low = char::from(low).to_digit(16)?;
        *byte = (high * 16 + low) as u8;
    }
    Some(bytes)
}

macro_rules! public_key {
    ($name:ident, $prefix:literal) => {
        #[derive(Clone, Copy, Debug, Default, Eq, Hash, PartialEq)]
        pub struct $name(pub [u8; 32]);

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str($prefix)?;
                for byte in self.0 {
                    write!(f, "{byte:02x}")?;
                }
                Ok(())
            }
        }

        impl FromStr for $name {
            type Err = &'static str;

            fn from_str(text: &str) -> Result<Self, Self::Err> {
                text.strip_prefix($prefix)
                    .and_then(parse_hex)
                    .map(Self)
                    .ok_or(concat!("invalid ", stringify!($name)))
            }
        }

        impl Serialize for $name {
            fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                serializer.collect_str(self)
            }
        }

        impl<'de> Deserialize<'de> for $name {
            fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
                String::deserialize(d)?
                    .parse()
                    .map_err(serde::de::Error::custom)
            }
        }
    };
}

public_key!(MachineKey, "mkey:");
public_key!(NodeKey, "nodekey:");
public_key!(DiscoKey, "discokey:");

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn public_keys_keep_their_kind_in_text_and_json() {
        let hex = "a5".repeat(32);
        for (prefix, text) in [
            ("mkey:", MachineKey([0xa5; 32]).to_string()),
            ("nodekey:", NodeKey([0xa5; 32]).to_string()),
            ("discokey:", DiscoKey([0xa5; 32]).to_string()),
        ] {
            assert_eq!(text, format!("{prefix}{hex}"));
            assert_eq!(text.parse::<MachineKey>().is_ok(), prefix == "mkey:");
            assert_eq!(text.parse::<NodeKey>().is_ok(), prefix == "nodekey:");
            assert_eq!(text.parse::<DiscoKey>().is_ok(), prefix == "discokey:");
        }
        let json = format!(r#""nodekey:{hex}""#);
        let key: NodeKey = serde_json::from_str(&json.replace("a5", "A5")).unwrap();
        assert_eq!(serde_json::to_string(&key).unwrap(), json);
        assert!(serde_json::from_str::<DiscoKey>(&json).is_err());
    }

    #[test]
    fn rejects_malformed_key_text_without_echoing_it() {
        for bad in ["", "a", "ff0", "+1", "xz", "é"] {
            let text = format!("mkey:{}{}", "00".repeat(31), bad);
            let error = text.parse::<MachineKey>().unwrap_err();
            assert!(!error.to_string().contains(&text));
        }
    }

    #[test]
    fn server_keys_are_fresh_and_debug_is_redacted() {
        let key = ServerKey::generate().unwrap();
        assert_ne!(key.public(), ServerKey::generate().unwrap().public());
        assert_eq!(format!("{key:?}"), "ServerKey([redacted])");
    }
}
