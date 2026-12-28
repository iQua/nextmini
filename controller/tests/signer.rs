use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::process::Stdio;
use std::time::Duration;

use tokio::net::TcpListener;
use tokio::process::Command;
use tokio::time::timeout;

#[tokio::test]
async fn checks_the_quic_signer_before_resetting_the_database() -> anyhow::Result<()> {
    let db = TcpListener::bind("127.0.0.1:0").await?;
    let port = db.local_addr()?.port();
    let dir = std::env::temp_dir().join(format!("nextmini-signer-{}-{port}", std::process::id()));
    fs::create_dir(&dir)?;
    let path = dir.join("signer.pem");
    let run = async |protocol: &str| {
        fs::write(
            dir.join("config.toml"),
            format!("port = 0\nprotocol = '{protocol}'\n[db]\nhost = '127.0.0.1'\nport = {port}"),
        )
        .unwrap();
        let mut child = Command::new(env!("CARGO_BIN_EXE_controller"))
            .arg("--reset-db")
            .current_dir(&dir)
            .kill_on_drop(true)
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        tokio::select! {
            Ok(_) = db.accept() => { child.kill().await.unwrap(); None }
            status = child.wait() => {
                assert!(!status.unwrap().success());
                let output = child.wait_with_output().await.unwrap();
                Some(String::from_utf8(output.stderr).unwrap())
            }
        }
    };
    timeout(Duration::from_secs(15), async {
        for protocol in ["tcp", "udp"] {
            assert!(run(protocol).await.is_none() && !path.exists());
        }
        assert!(run("quic").await.is_none());
        assert_eq!(fs::metadata(&path)?.permissions().mode() & 0o777, 0o600);
        let original = fs::read(&path)?;
        assert!(run("quic").await.is_none() && original == fs::read(&path)?);
        fs::set_permissions(&path, fs::Permissions::from_mode(0o644))?;
        let error = run("quic").await.expect("readable signer reached database");
        assert!(error.contains("signer.pem") && error.contains("600"));
        fs::set_permissions(&path, fs::Permissions::from_mode(0o600))?;
        let (_, cert) = std::str::from_utf8(&original)?
            .split_once("-----END PRIVATE KEY-----\n")
            .unwrap();
        let other =
            rcgen::KeyPair::generate_for(&rcgen::PKCS_ECDSA_P256_SHA256)?.serialize_pem() + cert;
        for (data, reason) in [
            (other.as_str(), "Mismatched"),
            ("broken", "damaged"),
            ("", "empty"),
        ] {
            fs::write(&path, data)?;
            let error = run("quic").await.expect("invalid signer reached database");
            assert!(error.contains("signer.pem") && error.contains(reason));
            assert!(error.contains(
                "Restore signer.pem from backup, or delete it if no node has joined yet"
            ));
        }
        anyhow::Ok(())
    })
    .await??;
    fs::remove_dir_all(dir)?;
    Ok(())
}
