#![cfg(unix)]

use std::fs;
use std::process::Stdio;
use std::time::Duration;

use tokio::net::TcpListener;
use tokio::process::Command;
use tokio::time::timeout;

#[tokio::test]
async fn sigterm_stops_the_controller_as_ctrl_c_does() -> anyhow::Result<()> {
    // Stands for PostgreSQL. The controller waits for its first answer.
    let database = TcpListener::bind("127.0.0.1:0").await?;
    let dir = std::env::temp_dir().join(format!("nextmini-sigterm-{}", std::process::id()));
    fs::create_dir(&dir)?;
    fs::write(
        dir.join("config.toml"),
        format!(
            "port = 0\n[db]\nhost = \"127.0.0.1\"\nport = \"{}\"\nuser = \"nextmini\"\n\
             password = \"\"\ndatabase = \"nextmini\"\n",
            database.local_addr()?.port()
        ),
    )?;
    let result = timeout(Duration::from_secs(10), async {
        let mut controller = Command::new(env!("CARGO_BIN_EXE_controller"))
            .current_dir(&dir)
            .stdout(Stdio::null())
            .kill_on_drop(true)
            .spawn()?;
        let _connection = tokio::select! {
            connection = database.accept() => connection?,
            status = controller.wait() => anyhow::bail!("the controller ended: {status:?}"),
        };
        let pid = controller.id().unwrap().to_string();
        anyhow::ensure!(Command::new("kill").arg(pid).status().await?.success());
        let status = controller.wait().await?;
        anyhow::ensure!(status.code() == Some(0), "{status}");
        anyhow::Ok(())
    })
    .await;
    fs::remove_dir_all(&dir)?;
    result?
}
