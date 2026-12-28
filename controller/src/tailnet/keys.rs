use std::fs::{File, OpenOptions};
use std::io::{ErrorKind, Read, Write};
use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
use std::path::Path;
use std::{fmt, str::FromStr};

use anyhow::{Context, ensure};
use blake2::digest::zeroize::Zeroizing;
use chacha20poly1305::aead::common::getrandom;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use x25519_dalek::{PublicKey, StaticSecret};

// POSIX geteuid takes no arguments and cannot fail. uid_t is u32 on Linux and macOS.
unsafe extern "C" {
    safe fn geteuid() -> u32;
}

pub struct ServerKey(pub(super) StaticSecret);

impl ServerKey {
    pub fn generate() -> Result<Self, getrandom::Error> {
        let mut bytes = Zeroizing::new([0; 32]);
        getrandom::fill(&mut *bytes)?;
        Ok(Self(StaticSecret::from(*bytes)))
    }

    pub fn public(&self) -> MachineKey {
        MachineKey(PublicKey::from(&self.0).to_bytes())
    }

    /// Store the public half too, so a torn write cannot silently change the identity.
    pub fn load_or_create(path: &Path) -> anyhow::Result<Self> {
        match OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(path)
        {
            Ok(mut file) => {
                let key = Self::generate()?;
                file.write_all(key.0.as_bytes())?;
                file.write_all(&key.public().0)?;
                file.sync_all()?;
                let dir = path
                    .parent()
                    .filter(|p| !p.as_os_str().is_empty())
                    .unwrap_or(Path::new("."));
                File::open(dir)
                    .and_then(|dir| dir.sync_all())
                    .context("Cannot sync the tailnet key_file directory")?;
                Ok(key)
            }
            Err(e) if e.kind() == ErrorKind::AlreadyExists => {
                let mut file = crate::tls::open_private(path)?;
                let mut secret = Zeroizing::new([0; 32]);
                let mut public = [0; 32];
                let damaged = "Incomplete or damaged tailnet key_file. Restore it from backup";
                let metadata = file.metadata()?;
                ensure!(
                    metadata.uid() == geteuid(),
                    "The tailnet key_file owner must be the controller account"
                );
                let len = metadata.len();
                ensure!(
                    len != 0,
                    "Empty tailnet key_file. Restore it from backup or delete it if no client has joined yet"
                );
                ensure!(len == 64, damaged);
                file.read_exact(&mut *secret).context(damaged)?;
                file.read_exact(&mut public).context(damaged)?;
                let key = Self(StaticSecret::from(*secret));
                ensure!(key.public().0 == public, damaged);
                Ok(key)
            }
            Err(e) => {
                Err(e).with_context(|| format!("Cannot create tailnet key_file {}", path.display()))
            }
        }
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
        #[derive(Clone, Copy, Default, Eq, Hash, PartialEq)]
        pub struct $name(pub [u8; 32]);

        impl fmt::Debug for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(concat!(stringify!($name), "([redacted])"))
            }
        }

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

    #[test]
    fn debug_output_omits_all_wire_keys() {
        assert_eq!(
            format!("{:?}", MachineKey([7; 32])),
            "MachineKey([redacted])"
        );
        assert_eq!(format!("{:?}", NodeKey([7; 32])), "NodeKey([redacted])");
        assert_eq!(format!("{:?}", DiscoKey([7; 32])), "DiscoKey([redacted])");
    }

    #[test]
    fn checks_the_key_owner_and_access_to_the_directory() -> anyhow::Result<()> {
        use std::fs;
        use std::os::unix::fs::{PermissionsExt, chown};
        let dir = std::env::temp_dir().join(format!("tailnet-key-{}", std::process::id()));
        fs::create_dir(&dir)?;
        let path = dir.join("identity");
        let (result, reason) = if geteuid() == 0 {
            // The Linux test container can read a file owned by another user.
            ServerKey::load_or_create(&path)?;
            chown(&path, Some(1), None)?;
            (ServerKey::load_or_create(&path), "owner")
        } else {
            // Creation is allowed but opening the directory for fsync is not.
            fs::set_permissions(&dir, fs::Permissions::from_mode(0o300))?;
            let result = ServerKey::load_or_create(&path);
            fs::set_permissions(&dir, fs::Permissions::from_mode(0o700))?;
            (result, "directory")
        };
        fs::remove_dir_all(dir)?;
        assert!(result.unwrap_err().to_string().contains(reason));
        Ok(())
    }

    #[test]
    fn the_server_never_replaces_an_existing_identity() -> anyhow::Result<()> {
        use std::fs;
        use std::os::unix::fs::PermissionsExt;
        let path =
            std::env::temp_dir().join(format!("nextmini-tailnet-{}.key", std::process::id()));
        let first = ServerKey::load_or_create(&path)?.public();
        assert_eq!(fs::metadata(&path)?.permissions().mode() & 0o777, 0o600);
        assert_eq!(ServerKey::load_or_create(&path)?.public(), first);
        fs::set_permissions(&path, fs::Permissions::from_mode(0o644))?;
        let error = ServerKey::load_or_create(&path).unwrap_err();
        assert!(error.to_string().contains("chmod 600"));
        fs::set_permissions(&path, fs::Permissions::from_mode(0o600))?;
        assert_eq!(ServerKey::load_or_create(&path)?.public(), first);
        let recovery = "or delete it if no client has joined yet";
        for len in [16, 32, 64, 65] {
            fs::write(&path, vec![0; len])?;
            let error = ServerKey::load_or_create(&path).unwrap_err();
            assert!(fs::read(&path)? == vec![0; len]);
            assert!(!error.to_string().contains(recovery));
        }
        fs::write(&path, [])?;
        let error = ServerKey::load_or_create(&path).unwrap_err();
        assert!(fs::read(&path)?.is_empty());
        fs::remove_file(&path)?;
        assert!(error.to_string().contains(recovery));
        Ok(())
    }
}
