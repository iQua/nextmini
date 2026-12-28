use std::io::Write;
use std::time::Duration;

use anyhow::{Context, Result, ensure};
use clap::Parser;
use controller::tailnet::store::{self, KeyOptions};
use sqlx::{Connection, PgConnection};

use crate::config::get_config;
use crate::db;

#[derive(Parser)]
#[command(
    name = "controller tailnet-key",
    about = "Issue a Tailscale join key and print it once"
)]
struct KeyCommand {
    #[arg(long)]
    user: String,
    #[arg(long)]
    ephemeral: bool,
    #[arg(long)]
    reusable: bool,
    #[arg(long, default_value = "1h", value_parser = lifetime)]
    expires: Duration,
}

fn lifetime(text: &str) -> Result<Duration, &'static str> {
    let invalid = "use a positive duration such as 30s, 15m, 1h or 7d";
    let unit = text.chars().next_back().ok_or(invalid)?;
    let scale = match unit {
        's' => 1,
        'm' => 60,
        'h' => 3600,
        'd' => 86400,
        _ => return Err(invalid),
    };
    let count = text[..text.len() - 1].parse::<u64>().map_err(|_| invalid)?;
    let seconds = count.checked_mul(scale).filter(|n| *n > 0).ok_or(invalid)?;
    Ok(Duration::from_secs(seconds))
}

pub async fn issue(args: &[std::ffi::OsString]) -> Result<()> {
    let cmd = KeyCommand::parse_from(args);
    let config = get_config("config.toml")?;
    ensure!(
        config.tailnet.is_some(),
        "Configure [tailnet] in config.toml before issuing a join key"
    );
    // Do not bind the control ports, reset tables or seed an experiment.
    let mut db = PgConnection::connect_with(&db::connect_options(&config))
        .await
        .context("Cannot connect to the configured PostgreSQL database")?;
    store::create_tables(&mut db).await?;
    let key = store::create_key(
        &mut db,
        KeyOptions {
            user_name: &cmd.user,
            ephemeral: cmd.ephemeral,
            reusable: cmd.reusable,
            lifetime: cmd.expires,
        },
    )
    .await?;
    writeln!(std::io::stdout().lock(), "{}", key.into_string())?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn join_keys_default_to_one_hour_and_single_use() {
        let opts = KeyCommand::try_parse_from(["tailnet-key", "--user", "alice"]).unwrap();
        assert!(!opts.ephemeral && !opts.reusable);
        assert_eq!(opts.expires, Duration::from_secs(3600));
        for (expiry, seconds) in [("30s", 30), ("5m", 300), ("2h", 7200), ("1d", 86400)] {
            let custom = KeyCommand::try_parse_from([
                "tailnet-key",
                "--user",
                "alice",
                "--ephemeral",
                "--reusable",
                "--expires",
                expiry,
            ])
            .unwrap();
            assert!(custom.ephemeral && custom.reusable);
            assert_eq!(custom.expires, Duration::from_secs(seconds));
        }
        for invalid in ["", "3", "1x", "-1s", "0m", "18446744073709551615d", "え"] {
            assert!(
                KeyCommand::try_parse_from([
                    "tailnet-key",
                    "--user",
                    "alice",
                    "--expires",
                    invalid
                ])
                .is_err()
            );
        }
        assert!(KeyCommand::try_parse_from(["tailnet-key"]).is_err());
    }
}
