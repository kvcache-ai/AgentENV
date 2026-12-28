//! Linux guest boot argument helpers shared by VMM drivers.

use crate::sandbox::config::MAX_EXTRA_DRIVES;
use crate::types::ExtraDrive;

/// Guest userspace (e.g. systemd-udevd's `MACAddressPolicy=`) may change eth0's
/// MAC after boot; without a gratuitous ARP the tap0 neighbour entry goes stale.
pub(crate) const GUEST_ARP_NOTIFY_BOOT_ARG: &str = "sysctl.net.ipv4.conf.all.arp_notify=1";

/// Read-only drives in writable reserved slots, such as read-only volumes,
/// would have their superblock written by init's default mount. They are
/// mounted `ro,noload` through envd after boot instead, as on snapshot launches.
pub(crate) fn mounts_after_boot(drive: &ExtraDrive) -> bool {
    drive.uses_reserved_slot() && drive.read_only()
}

/// Build the `agentenv_drives=vdc:/mnt/data,vdd:/mnt/logs:sub/path` boot arg
/// for extra drives that init mounts. Returns `None` if there are none.
/// Drive letter mapping: vda = tools drive, vdb = user image, vdc = first extra drive.
/// Each entry is `vd<letter>:<mountPath>[:<subPath>]`, with optional
/// Kubernetes-style `subPath` semantics. API validation rejects `:` in both
/// `mountPath` and `subPath`, so the `:` separators are unambiguous.
pub(crate) fn build_drives_boot_arg(extra_drives: &[ExtraDrive]) -> Option<String> {
    assert!(
        extra_drives.len() <= MAX_EXTRA_DRIVES,
        "too many extra drives for guest naming: {} > {}",
        extra_drives.len(),
        MAX_EXTRA_DRIVES
    );
    let entries: Vec<String> = extra_drives
        .iter()
        .enumerate()
        .filter(|(_, drive)| !mounts_after_boot(drive))
        .map(|(i, drive)| {
            let dev_letter = (b'c' + i as u8) as char;
            let mut entry = format!("vd{}:{}", dev_letter, drive.mount_path().display());
            if let Some(sub_path) = drive.sub_path() {
                entry.push(':');
                entry.push_str(&sub_path.display().to_string());
            }
            entry
        })
        .collect();
    (!entries.is_empty()).then(|| format!("agentenv_drives={}", entries.join(",")))
}

/// Append a space-separated argument to an optional kernel command line.
pub(crate) fn append_boot_arg(boot_args: &mut Option<String>, arg: &str) {
    *boot_args = Some(match boot_args.take() {
        Some(existing) => format!("{existing} {arg}"),
        None => arg.to_owned(),
    });
}

pub(crate) fn filter_extra_boot_args(
    extra_boot_args: Option<&str>,
    allowed_prefixes: &[String],
) -> Option<String> {
    let extra_boot_args = extra_boot_args?.trim();
    if extra_boot_args.is_empty() {
        return None;
    }

    let filtered: Vec<&str> = extra_boot_args
        .split_whitespace()
        .filter(|arg| is_allowed_extra_boot_arg(arg, allowed_prefixes))
        .collect();

    (!filtered.is_empty()).then(|| filtered.join(" "))
}

fn is_allowed_extra_boot_arg(arg: &str, allowed_prefixes: &[String]) -> bool {
    let is_valid_char =
        |ch: char| ch.is_ascii_alphanumeric() || matches!(ch, '_' | '-' | '.' | '/' | '+' | '=');
    if arg.is_empty() || !arg.chars().all(is_valid_char) {
        return false;
    }

    allowed_prefixes
        .iter()
        .filter(|prefix| !prefix.is_empty())
        .any(|prefix| arg.starts_with(prefix))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn filter_extra_boot_args_keeps_only_allowed_prefixes() {
        let prefixes = vec!["agentenv-custom.".to_string(), "agentenv.safe=".to_string()];

        assert_eq!(
            filter_extra_boot_args(
                Some("agentenv-custom.foo=bar debug agentenv.safe=1 root=/dev/vda"),
                &prefixes
            ),
            Some("agentenv-custom.foo=bar agentenv.safe=1".to_string())
        );
    }

    #[test]
    fn filter_extra_boot_args_drops_when_no_prefix_matches() {
        let prefixes = vec!["agentenv-custom.".to_string()];

        assert_eq!(
            filter_extra_boot_args(Some("debug panic=1"), &prefixes),
            None
        );
    }

    #[test]
    fn filter_extra_boot_args_drops_invalid_chars() {
        let prefixes = vec!["agentenv-custom.".to_string()];

        assert_eq!(
            filter_extra_boot_args(
                Some(
                    "agentenv-custom.flag agentenv-custom.bad_char=a:b agentenv-custom.good=azAZ09_-./+="
                ),
                &prefixes
            ),
            Some("agentenv-custom.flag agentenv-custom.good=azAZ09_-./+=".to_string())
        );
    }
}
