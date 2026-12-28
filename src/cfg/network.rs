use std::net::Ipv4Addr;

use anyhow::{bail, Context, Result};
use confique::Config;
use ipnetwork::Ipv4Network;

pub(crate) const NETWORK_MAX_SLOTS: usize = 32768;

// Part of the snapshot ABI: fresh boots pass this VM/tap link through the
// kernel `ip=` argument, and snapshot resume does not re-run boot args. Do not
// make this configurable unless vmLinkCidr is persisted in snapshot manifests
// and resume handles missing metadata for old snapshots.
const FIXED_NETWORK_VM_LINK_CIDR: &str = "169.254.0.20/30";

#[derive(Debug, Config, Clone)]
pub struct NetworkConfig {
    /// Resolver advertised to guests through the kernel `ip=` boot argument.
    #[config(default = "auto", env = "AENV_NETWORK_GUEST_DNS_SERVER")]
    pub guest_dns_server: String,
    #[config(nested)]
    pub egress: NetworkEgressConfig,
    #[config(nested)]
    pub internal: NetworkInternalConfig,
}

#[derive(Debug, Config, Clone)]
pub struct NetworkEgressConfig {
    /// Node-level destinations that sandbox egress policy cannot override.
    #[config(default = [
        "10.0.0.0/8",
        "100.64.0.0/10",
        "127.0.0.0/8",
        "169.254.0.0/16",
        "172.16.0.0/12",
        "192.168.0.0/16",
    ])]
    pub always_denied_cidrs: Vec<String>,
}

#[derive(Debug, Config, Clone)]
pub struct NetworkInternalConfig {
    /// CIDR used for per-slot host interaction addresses.
    #[config(default = "10.11.0.0/16")]
    pub host_interaction_cidr: String,
    /// CIDR used for per-slot namespace veth pairs.
    #[config(default = "10.12.0.0/16")]
    pub veth_cidr: String,
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct ResolvedNetworkInternalConfig {
    pub(crate) host_interaction_cidr: Ipv4Network,
    pub(crate) veth_cidr: Ipv4Network,
    pub(crate) vm_link_cidr: Ipv4Network,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum GuestDnsServer {
    /// Select the first node resolver that sandbox egress policy permits.
    Auto,
    /// Always advertise this address, whatever the node resolver configuration says.
    Fixed(Ipv4Addr),
}

impl NetworkConfig {
    pub(crate) fn validate(config: &Self) -> Result<()> {
        for cidr in &config.egress.always_denied_cidrs {
            cidr.parse::<Ipv4Network>().with_context(|| {
                format!("invalid network.egress.always_denied_cidrs entry {cidr:?}")
            })?;
        }

        Self::resolved_internal(config)?;
        Self::resolved_guest_dns_server(config)?;
        Ok(())
    }

    /// Parses `network.guest_dns_server` and rejects a fixed resolver that node
    /// egress policy always denies, since the guest could never reach it.
    pub(crate) fn resolved_guest_dns_server(config: &Self) -> Result<GuestDnsServer> {
        let raw = config.guest_dns_server.trim();
        if raw.eq_ignore_ascii_case("auto") {
            return Ok(GuestDnsServer::Auto);
        }

        let ip = raw.parse::<Ipv4Addr>().with_context(|| {
            format!(
                "invalid network.guest_dns_server {raw:?}; expected \"auto\" or an IPv4 address"
            )
        })?;
        if ip.is_loopback() || ip.is_unspecified() || ip.is_multicast() || ip.is_broadcast() {
            bail!("network.guest_dns_server {ip} is not a unicast address a sandbox can query");
        }
        for cidr in Self::denied_destinations(config)? {
            if cidr.contains(ip) {
                bail!(
                    "network.guest_dns_server {ip} is inside the always denied destination {cidr}; \
                     choose a resolver outside network.egress.always_denied_cidrs and the \
                     network.internal pools, and the fixed VM link {FIXED_NETWORK_VM_LINK_CIDR}"
                );
            }
        }
        Ok(GuestDnsServer::Fixed(ip))
    }

    /// Destinations that node egress policy rejects before any sandbox rule:
    /// the configured always-denied CIDRs plus the internal address pools.
    fn denied_destinations(config: &Self) -> Result<Vec<Ipv4Network>> {
        let internal = Self::resolved_internal(config)?;
        let mut denied = config
            .egress
            .always_denied_cidrs
            .iter()
            .map(|cidr| {
                cidr.parse::<Ipv4Network>().with_context(|| {
                    format!("invalid network.egress.always_denied_cidrs entry {cidr:?}")
                })
            })
            .collect::<Result<Vec<_>>>()?;
        denied.extend([
            internal.host_interaction_cidr,
            internal.veth_cidr,
            internal.vm_link_cidr,
        ]);
        Ok(denied)
    }

    pub(crate) fn resolved_internal(config: &Self) -> Result<ResolvedNetworkInternalConfig> {
        let host_interaction_cidr = config
            .internal
            .host_interaction_cidr
            .as_str()
            .parse::<Ipv4Network>()
            .context("invalid network.internal.host_interaction_cidr")?;
        let veth_cidr = config
            .internal
            .veth_cidr
            .as_str()
            .parse::<Ipv4Network>()
            .context("invalid network.internal.veth_cidr")?;
        let vm_link_cidr = FIXED_NETWORK_VM_LINK_CIDR
            .parse::<Ipv4Network>()
            .context("invalid fixed VM link CIDR")?;
        if vm_link_cidr.prefix() != 30 {
            bail!("fixed VM link CIDR must be a /30 network");
        }

        let max_slots = NETWORK_MAX_SLOTS as u32;
        let max_slot_index = max_slots - 1;
        if host_interaction_cidr.size() < max_slots {
            bail!(
                "network.internal.host_interaction_cidr ({host_interaction_cidr}) must contain at least {max_slots} addresses to cover slot indexes 1..={max_slot_index}; slot 0 is reserved"
            );
        }
        if veth_cidr.size() < max_slots * 2 {
            bail!(
                "network.internal.veth_cidr ({veth_cidr}) must contain at least {} addresses to cover two veth addresses per slot through slot {max_slot_index}",
                max_slots * 2
            );
        }

        for (left_name, left, right_name, right) in [
            (
                "network.internal.host_interaction_cidr",
                host_interaction_cidr,
                "network.internal.veth_cidr",
                veth_cidr,
            ),
            (
                "network.internal.host_interaction_cidr",
                host_interaction_cidr,
                "fixed VM link CIDR",
                vm_link_cidr,
            ),
            (
                "network.internal.veth_cidr",
                veth_cidr,
                "fixed VM link CIDR",
                vm_link_cidr,
            ),
        ] {
            if left.overlaps(right) {
                bail!("{left_name} ({left}) must not overlap {right_name} ({right})");
            }
        }

        Ok(ResolvedNetworkInternalConfig {
            host_interaction_cidr,
            veth_cidr,
            vm_link_cidr,
        })
    }
}

super::impl_config_default!(NetworkConfig, NetworkEgressConfig, NetworkInternalConfig);

pub(crate) fn normalize_dns_name(domain: &str) -> Option<String> {
    let domain = domain.to_ascii_lowercase();
    is_valid_dns_name(&domain).then_some(domain)
}

fn is_valid_dns_name(domain: &str) -> bool {
    const MAX_DNS_NAME_LEN: usize = 253;
    !domain.is_empty()
        && domain.len() <= MAX_DNS_NAME_LEN
        && domain.split('.').all(is_valid_dns_label)
}

fn is_valid_dns_label(label: &str) -> bool {
    const MAX_DNS_LABEL_LEN: usize = 63;
    let bytes = label.as_bytes();
    if bytes.is_empty() || bytes.len() > MAX_DNS_LABEL_LEN {
        return false;
    }
    if !matches!(bytes[0], b'a'..=b'z' | b'0'..=b'9')
        || !matches!(bytes[bytes.len() - 1], b'a'..=b'z' | b'0'..=b'9')
    {
        return false;
    }
    bytes
        .iter()
        .skip(1)
        .take(bytes.len().saturating_sub(2))
        .all(|byte| matches!(*byte, b'a'..=b'z' | b'0'..=b'9' | b'-'))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validate_accepts_custom_network_config() -> Result<()> {
        let config = NetworkConfig {
            guest_dns_server: "auto".to_string(),
            egress: NetworkEgressConfig {
                always_denied_cidrs: vec!["127.0.0.0/8".to_string(), "169.254.0.0/16".to_string()],
            },
            internal: NetworkInternalConfig {
                host_interaction_cidr: "100.64.0.0/16".to_string(),
                veth_cidr: "100.65.0.0/16".to_string(),
            },
        };

        NetworkConfig::validate(&config)
    }

    #[test]
    fn resolved_guest_dns_server_accepts_auto_and_permitted_addresses() -> Result<()> {
        let mut config = NetworkConfig::default();
        assert_eq!(
            NetworkConfig::resolved_guest_dns_server(&config)?,
            GuestDnsServer::Auto
        );

        config.guest_dns_server = " 1.1.1.1 ".to_string();
        assert_eq!(
            NetworkConfig::resolved_guest_dns_server(&config)?,
            GuestDnsServer::Fixed(Ipv4Addr::new(1, 1, 1, 1))
        );
        Ok(())
    }

    #[test]
    fn resolved_guest_dns_server_rejects_always_denied_addresses() {
        for (address, expected) in [
            ("10.0.0.2", "10.0.0.0/8"),
            ("169.254.169.253", "169.254.0.0/16"),
        ] {
            let config = NetworkConfig {
                guest_dns_server: address.to_string(),
                ..NetworkConfig::default()
            };
            let error = NetworkConfig::resolved_guest_dns_server(&config)
                .expect_err("denied resolver must be rejected")
                .to_string();
            assert!(
                error.contains(expected),
                "error for {address} should name {expected}: {error}"
            );
        }
    }

    #[test]
    fn resolved_guest_dns_server_rejects_internal_pool_addresses() {
        // Internal pools are denied even when `always_denied_cidrs` is empty.
        let config = NetworkConfig {
            guest_dns_server: "10.11.0.5".to_string(),
            egress: NetworkEgressConfig {
                always_denied_cidrs: Vec::new(),
            },
            ..NetworkConfig::default()
        };
        let error = NetworkConfig::resolved_guest_dns_server(&config)
            .expect_err("internal pool resolver must be rejected")
            .to_string();
        assert!(error.contains("10.11.0.0/16"), "{error}");
    }

    #[test]
    fn resolved_guest_dns_server_rejects_malformed_and_non_unicast_addresses() {
        for address in [
            "not-an-ip",
            "::1",
            "127.0.0.53",
            "0.0.0.0",
            "224.0.0.1",
            "255.255.255.255",
        ] {
            let config = NetworkConfig {
                guest_dns_server: address.to_string(),
                ..NetworkConfig::default()
            };
            assert!(
                NetworkConfig::resolved_guest_dns_server(&config).is_err(),
                "{address} must be rejected"
            );
        }
    }
}
