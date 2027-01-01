use std::io::Write;
use std::time::Duration;

use anyhow::{Context, Result, ensure};
use clap::Parser;
use controller::tailnet::store::{self, KeyOptions};
use sqlx::{Connection, PgConnection};
use time::format_description::well_known::Rfc3339;

use crate::config::{Config, get_config};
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

async fn connect(config: &Config) -> Result<PgConnection> {
    // Do not bind the control ports, reset tables or seed an experiment.
    PgConnection::connect_with(&db::connect_options(config))
        .await
        .context("Cannot connect to the configured PostgreSQL database")
}

/// Says on one line what waits when no controller hears of a change.
async fn note_unheard(db: &mut PgConnection, waits: &str) -> Result<()> {
    if !store::controller_listens(db).await? {
        let mut out = std::io::stdout().lock();
        writeln!(out, "No controller is connected to this database, {waits}")?;
    }
    Ok(())
}

pub async fn issue(args: &[std::ffi::OsString]) -> Result<()> {
    let cmd = KeyCommand::parse_from(args);
    let config = get_config("config.toml")?;
    ensure!(
        config.tailnet.is_some(),
        "Configure [tailnet] in config.toml before issuing a join key"
    );
    let mut db = connect(&config).await?;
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

#[derive(Parser)]
#[command(name = "controller tailnet-approve")]
struct Approval {
    id: String,
    #[arg(long)]
    user: String,
}

pub async fn approve(args: &[std::ffi::OsString]) -> Result<()> {
    let cmd = Approval::parse_from(args);
    let config = get_config("config.toml")?;
    config
        .tailnet
        .as_ref()
        .and_then(|tailnet| tailnet.login_url())
        .context("Enable operator login under [tailnet] first")?;
    let mut db = connect(&config).await?;
    store::create_tables(&mut db).await?;
    let host = store::approve(&mut db, &cmd.id, &cmd.user)
        .await?
        .context("Login ID is unknown or expired")?;
    writeln!(std::io::stdout().lock(), "Approved login for {host:?}")?;
    let waits = "so the machine can join only if one connects before the login expires.";
    note_unheard(&mut db, waits).await
}

#[derive(Parser)]
#[command(
    name = "controller tailnet-nodes",
    about = "List or remove registered Tailscale machines, or let a key last forever"
)]
struct NodesCommand {
    #[arg(long, value_name = "NAME")]
    remove: Option<String>,
    #[arg(long, value_name = "NAME", conflicts_with = "remove")]
    no_expiry: Option<String>,
}

pub async fn nodes(args: &[std::ffi::OsString]) -> Result<()> {
    let cmd = NodesCommand::parse_from(args);
    let mut db = connect(&get_config("config.toml")?).await?;
    store::create_tables(&mut db).await?;
    if let Some(name) = cmd.remove.as_ref().or(cmd.no_expiry.as_ref()) {
        let found = if cmd.remove.is_some() {
            store::remove_by_name(&mut db, name).await?
        } else {
            store::never_expire(&mut db, name).await?
        };
        ensure!(found, "No tailnet node named {name:?}");
        let waits = if cmd.remove.is_some() {
            "so the machine keeps its access until one is."
        } else {
            "so this takes effect when one is."
        };
        return note_unheard(&mut db, waits).await;
    }
    let nodes = store::load_nodes(&mut db).await?;
    let mut out = std::io::stdout().lock();
    writeln!(out, "The database does not record online status.")?;
    let mut row = |[name, v4, v6, user, ephemeral, joined, relay]: [&str; 7]| {
        writeln!(
            out,
            "{name:<16} {v4:<15} {v6:<39} {user:<12} {ephemeral:<9} {joined:<27} {relay}"
        )
    };
    row([
        "NAME",
        "IPv4",
        "IPv6",
        "USER",
        "EPHEMERAL",
        "JOINED",
        "HOME RELAY",
    ])?;
    for node in nodes {
        let relay = node.reported.home_derp();
        row([
            &node.name,
            &node.addresses.0.to_string(),
            &node.addresses.1.to_string(),
            &node.user_name.escape_debug().to_string(),
            &node.ephemeral.to_string(),
            &node.created_at.format(&Rfc3339)?,
            &if relay == 0 {
                "-".into()
            } else {
                relay.to_string()
            },
        ])?;
    }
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
