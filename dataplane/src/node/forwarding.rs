//! The launcher and each opt-in exit own their rules in their own network namespace.
use std::io::{self, Error};
use std::process::Command;
use std::{fs, net::Ipv4Addr};

use nextmini_messages::first_client;
use tracing::error;

use super::config::LocalConfig;

pub(crate) const FORWARDING: &str = "/proc/sys/net/ipv4/ip_forward";

fn clients(config: &LocalConfig) -> String {
    let mask = config.local_netmask;
    let start = config.virtual_base_addr.to_bits() | first_client(mask) as u32;
    format!(
        "{}/{}",
        Ipv4Addr::from_bits(start),
        mask.to_bits().count_ones() + 1
    )
}

/// The last part of our comment survives SIGKILL, so the next run can still
/// restore the setting from before the first one.
fn previous_forwarding(line: &str, tag: &str) -> Option<bool> {
    let (_, rest) = line.split_once(" --comment ")?;
    let comment = rest.split_ascii_whitespace().next()?.trim_matches('"');
    match comment.strip_prefix(tag)? {
        ":0" => Some(false),
        ":1" => Some(true),
        _ => None,
    }
}

fn iptables(args: &[impl AsRef<std::ffi::OsStr>]) -> io::Result<Vec<u8>> {
    let output = Command::new("iptables")
        .args(["-w", "2"])
        .args(args)
        .output()?;
    if !output.status.success() {
        return Err(Error::other(format!(
            "iptables failed: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        )));
    }
    Ok(output.stdout)
}

pub(crate) struct Rules {
    pub tag: String,
    delete: Vec<Vec<String>>,
    restore_forwarding: bool,
}

impl Rules {
    pub fn new(tag: String) -> Self {
        Self {
            tag,
            delete: Vec::new(),
            restore_forwarding: false,
        }
    }

    pub fn enable_forwarding(&mut self) -> io::Result<()> {
        if fs::read_to_string(FORWARDING)?.trim() == "0" {
            fs::write(FORWARDING, "1")?;
            self.restore_forwarding = true;
        }
        Ok(())
    }

    pub fn add_rule(&mut self, table: &str, chain: &str, args: &[&str]) -> io::Result<()> {
        let action = if table == "nat" { "-A" } else { "-I" };
        let mut rule = vec![
            "-t",
            table,
            action,
            chain,
            "-m",
            "comment",
            "--comment",
            &self.tag,
        ];
        rule.extend_from_slice(args);
        iptables(&rule)?;
        rule[2] = "-D";
        self.delete
            .push(rule.into_iter().map(String::from).collect());
        Ok(())
    }

    fn remove_stale(&mut self) -> io::Result<()> {
        for table in ["filter", "nat", "mangle"] {
            let lines = iptables(&["-t", table, "-S"])?;
            for line in String::from_utf8_lossy(&lines).lines() {
                let Some(args) = line.strip_prefix("-A ") else {
                    continue;
                };
                if let Some(was_on) = previous_forwarding(line, &self.tag) {
                    self.restore_forwarding |= !was_on;
                    let mut rule = vec!["-t", table, "-D"];
                    rule.extend(args.split_ascii_whitespace().map(|s| s.trim_matches('"')));
                    iptables(&rule)?;
                }
            }
        }
        Ok(())
    }

    pub fn exit(config: &LocalConfig) -> io::Result<Self> {
        let tun = config.tun_interface_name.as_str();
        let mut rules = Self::new(format!("nextmini:exit:{tun}"));
        rules.remove_stale()?;
        let off = rules.restore_forwarding || fs::read_to_string(FORWARDING)?.trim() == "0";
        rules.tag.push_str(if off { ":0" } else { ":1" });
        let clients = clients(config);
        let network = format!(
            "{}/{}",
            config.virtual_base_addr,
            config.local_netmask.to_bits().count_ones()
        );

        rules.add_rule(
            "filter",
            "INPUT",
            &["-i", tun, "-s", &clients, "!", "-d", &network, "-j", "DROP"],
        )?;
        // Each filter rule goes first. Only answers may pass the drop below.
        rules.add_rule(
            "filter",
            "FORWARD",
            &["-o", tun, "-d", &clients, "-j", "DROP"],
        )?;
        rules.add_rule(
            "filter",
            "FORWARD",
            &[
                "-o",
                tun,
                "-d",
                &clients,
                "-m",
                "conntrack",
                "--ctstate",
                "RELATED,ESTABLISHED",
                "-j",
                "ACCEPT",
            ],
        )?;
        rules.add_rule(
            "filter",
            "FORWARD",
            &["-i", tun, "-s", &clients, "!", "-o", tun, "-j", "ACCEPT"],
        )?;
        // DNAT can turn a public address into a private service before FORWARD.
        // mangle runs before filter even if Docker inserts an ACCEPT later.
        rules.add_rule(
            "mangle",
            "FORWARD",
            &[
                "-i",
                tun,
                "-s",
                &clients,
                "-m",
                "conntrack",
                "--ctstate",
                "DNAT",
                "-j",
                "DROP",
            ],
        )?;
        rules.add_rule(
            "nat",
            "POSTROUTING",
            &["-s", &clients, "!", "-o", tun, "-j", "MASQUERADE"],
        )?;
        rules.enable_forwarding()?;
        Ok(rules)
    }

    pub fn clear(&mut self) {
        if std::mem::take(&mut self.restore_forwarding)
            && let Err(e) = fs::write(FORWARDING, "0")
        {
            error!("Failed to restore IPv4 forwarding: {e}");
        }
        for rule in self.delete.drain(..).rev() {
            if let Err(e) = iptables(&rule) {
                error!(?rule, "Failed to remove forwarding rule: {e}");
            }
        }
    }
}

impl Drop for Rules {
    fn drop(&mut self) {
        self.clear();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_rules_with_the_exact_exit_comment_belong_to_a_previous_run() {
        let tag = "nextmini:exit:nm0";
        for (comment, old) in [
            ("nextmini:exit:nm0:0", Some(false)),
            ("\"nextmini:exit:nm0:1\"", Some(true)),
            ("nextmini:exit:nm01:0", None),
            ("nextmini:exit:nm0:0:other", None),
            ("other:nextmini:exit:nm0:0", None),
            ("nextmini:123", None),
            ("\"another --comment nextmini:exit:nm0:0 rule\"", None),
        ] {
            let line = format!("-A FORWARD -i nm0 -m comment --comment {comment} -j ACCEPT");
            assert_eq!(previous_forwarding(&line, tag), old, "{comment}");
        }
    }

    #[test]
    fn only_the_upper_half_of_the_tun_network_is_translated() {
        use crate::node::config::LocalConfig;
        for (mask, expected) in [
            ([255, 255, 0, 0], "100.96.128.0/17"),
            ([255, 255, 255, 248], "100.96.0.4/30"),
        ] {
            let config = LocalConfig {
                virtual_base_addr: [100, 96, 0, 0].into(),
                local_netmask: mask.into(),
                ..LocalConfig::default()
            };
            assert_eq!(clients(&config), expected);
        }
    }
}
