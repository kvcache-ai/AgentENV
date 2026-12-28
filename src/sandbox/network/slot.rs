use std::fs::{self, File};
use std::net::{IpAddr, Ipv4Addr};
use std::os::fd::{AsFd, AsRawFd, BorrowedFd, OwnedFd};
use std::path::PathBuf;
use std::process::Command;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};
use std::thread;
use std::time::Duration;

use anyhow::{anyhow, Context, Result};
use futures::{stream::TryStreamExt, StreamExt};
use netlink_packet_route::address::{AddressAttribute, AddressMessage};
use netlink_packet_route::link::{
    InfoData, InfoKind, InfoVeth, LinkAttribute, LinkFlags, LinkInfo,
};
use netlink_packet_route::{AddressFamily, RouteNetlinkMessage};
use nix::mount::{mount, MsFlags};
use nix::sched::{unshare, CloneFlags};
use rtnetlink::packet_core::{
    NetlinkMessage, NetlinkPayload, NLM_F_ACK, NLM_F_CREATE, NLM_F_EXCL, NLM_F_REQUEST,
};
use rtnetlink::{new_connection, Handle};
use tracing::{debug, info, warn};

use super::egress_proxy::EgressProxy;
use super::iptables_util::{
    apply_iptables_commands, is_missing_iptables_rule_error, IptablesRestoreCommand,
    OpenFailurePolicy,
};
use super::policy::{
    initialize_namespace_egress_chain, set_namespace_egress_policy, SandboxNetworkPolicy,
};
use super::{NetworkAddressPlan, NetworkError, HOST_VETH_PREFIX, MAX_SLOTS, NETNS_PREFIX};

/// Process-wide baseline network namespace fd.
///
/// Captured once from the current calling thread before any `unshare(CLONE_NEWNET)`.
/// All subsequent slots create their host-side interfaces in this namespace.
static HOST_NS_FD: OnceLock<OwnedFd> = OnceLock::new();

const ARP_RETRANS_TIME_MS: &str = "100";
const NEIGH_SYSCTL_RETRIES: usize = 5;
const NEIGH_SYSCTL_RETRY_DELAY_MS: u64 = 20;

/// Get a borrowed reference to the host network namespace fd.
pub(super) fn host_ns_fd() -> BorrowedFd<'static> {
    HOST_NS_FD
        .get_or_init(|| {
            let file = File::open("/proc/thread-self/ns/net")
                .expect("Failed to open host network namespace from /proc/thread-self/ns/net");
            OwnedFd::from(file)
        })
        .as_fd()
}

/// Immutable node configuration shared by all slots owned by a network manager.
#[derive(Debug)]
pub(super) struct SlotConfig {
    pub(super) address_plan: NetworkAddressPlan,
    guest_dns_ip: Ipv4Addr,
    netns_dir: PathBuf,
}

impl SlotConfig {
    pub(super) fn with_address_plan(&self, address_plan: NetworkAddressPlan) -> Arc<Self> {
        Arc::new(Self {
            address_plan,
            guest_dns_ip: self.guest_dns_ip,
            netns_dir: self.netns_dir.clone(),
        })
    }

    pub(super) fn new(
        address_plan: NetworkAddressPlan,
        guest_dns_ip: Ipv4Addr,
        netns_dir: PathBuf,
    ) -> Arc<Self> {
        Arc::new(Self {
            address_plan,
            guest_dns_ip,
            netns_dir,
        })
    }
}

#[derive(Debug)]
pub struct Slot {
    pub idx: u32,
    pub namespace_id: String,
    pub host_interaction_ip: Ipv4Addr,
    pub veth_host_ip: Ipv4Addr, // The IP on the Host side interface
    pub veth_vm_ip: Ipv4Addr,   // The IP on the VM/NS side interface (vpeer)
    config: Arc<SlotConfig>,
    egress_proxy: Arc<EgressProxy>,
    windows_isolated: AtomicBool,
    cleanup_armed: bool,
    /// Whether this namespace's user egress chain currently contains rules.
    /// Warm-pool reuse preserves the namespace, so the next tenant may need to
    /// clear rules left by the previous tenant.
    user_egress_rules_present: bool,
}

struct NamespaceSetup {
    idx: u32,
    namespace_id: String,
    veth_vm_ip: Ipv4Addr,
    veth_host_ip: Ipv4Addr,
    host_interaction_ip: Ipv4Addr,
    config: Arc<SlotConfig>,
}

impl Slot {
    fn host_veth_name(idx: u32) -> String {
        format!("{HOST_VETH_PREFIX}{idx}")
    }

    pub(super) fn new(
        idx: u32,
        config: Arc<SlotConfig>,
        egress_proxy: Arc<EgressProxy>,
    ) -> Result<Self, NetworkError> {
        // Validation for zero and overflow.
        if idx == 0 || idx >= (MAX_SLOTS as u32) {
            return Err(NetworkError::SlotOutOfRange {
                idx,
                max: (MAX_SLOTS as u32) - 1,
            });
        }

        let namespace_id = format!("{}{}", NETNS_PREFIX, uuid::Uuid::now_v7());
        let (host_interaction_ip, veth_host_ip, veth_vm_ip) = config
            .address_plan
            .slot_ips(idx)
            .map_err(NetworkError::NamespaceError)?;

        Ok(Self {
            idx,
            namespace_id,
            host_interaction_ip,
            veth_host_ip,
            veth_vm_ip,
            config,
            egress_proxy,
            windows_isolated: AtomicBool::new(false),
            cleanup_armed: false,
            user_egress_rules_present: false,
        })
    }

    /// Creates the network infrastructure for this slot using a separate thread
    /// to isolate namespace operations.
    #[tracing::instrument(
        skip(self),
        fields(
            slot = self.idx,
            namespace_id = %self.namespace_id,
            host_veth = %Self::host_veth_name(self.idx),
            host_interaction_ip = %self.host_interaction_ip
        )
    )]
    pub(super) fn create_network(&mut self) -> Result<(), NetworkError> {
        // Arm drop cleanup as soon as we begin touching kernel networking state.
        // If setup fails midway, Drop can still perform best-effort cleanup.
        self.cleanup_armed = true;

        // Capture individual fields rather than cloning `self`. Slot is not Clone
        // intentionally — a clone would carry Drop semantics and tear down the live
        // network when the thread finishes.
        let setup = NamespaceSetup {
            idx: self.idx,
            namespace_id: self.namespace_id.clone(),
            veth_vm_ip: self.veth_vm_ip,
            veth_host_ip: self.veth_host_ip,
            host_interaction_ip: self.host_interaction_ip,
            config: Arc::clone(&self.config),
        };
        let idx = setup.idx;
        let veth_host_ip = setup.veth_host_ip;
        let veth_vm_ip = setup.veth_vm_ip;
        let host_interaction_ip = setup.host_interaction_ip;

        // Use the runtime's baseline network namespace for the host peer.
        let host_ns_fd = host_ns_fd();

        // Spawn a thread to perform namespace operations safely.
        let handle = thread::spawn(move || Self::setup_namespace_internal(setup, host_ns_fd));

        match handle.join() {
            Ok(result) => result.map_err(NetworkError::NamespaceError),
            Err(e) => Err(NetworkError::NamespaceError(anyhow!(
                "Network setup thread panicked: {:?}",
                e
            ))),
        }?;

        // Configure the Host side now.
        Self::run_async(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .context("Failed to build tokio runtime")?;
            rt.block_on(Self::configure_host_interface_async(
                idx,
                veth_host_ip,
                veth_vm_ip,
                host_interaction_ip,
            ))
        })
        .map_err(NetworkError::NamespaceError)?;

        // Reduce ARP retransmit delay on host-side veth to avoid resume tail latency (issue #272).
        let veth_name = Self::host_veth_name(idx);
        Self::tune_neigh_retrans_time_ms(&veth_name);

        Ok(())
    }

    #[tracing::instrument(
        skip_all,
        fields(
            slot = setup.idx,
            namespace_id = %setup.namespace_id,
            veth_vm_ip = %setup.veth_vm_ip,
            veth_host_ip = %setup.veth_host_ip,
            host_interaction_ip = %setup.host_interaction_ip
        )
    )]
    fn setup_namespace_internal(
        setup: NamespaceSetup,
        host_ns_fd: BorrowedFd<'static>,
    ) -> Result<()> {
        let NamespaceSetup {
            idx,
            namespace_id,
            veth_vm_ip,
            veth_host_ip,
            host_interaction_ip,
            config,
        } = setup;
        let address_plan = &config.address_plan;
        let netns_dir = &config.netns_dir;

        // 1. Create/Open Target Network Namespace
        if !netns_dir.exists() {
            fs::create_dir_all(netns_dir).with_context(|| {
                format!(
                    "Failed to create AENV network namespace directory {}",
                    netns_dir.display()
                )
            })?;
        }
        let netns_path = netns_dir.join(&namespace_id);
        if !netns_path.exists() {
            File::create(&netns_path).context("Failed to create netns file")?;
        }

        // Unshare logic
        unshare(CloneFlags::CLONE_NEWNET).context("Failed to unshare(CLONE_NEWNET)")?;

        // Bind mount the new namespace to make it persistent/named
        mount(
            Some("/proc/thread-self/ns/net"),
            &netns_path,
            None::<&str>,
            MsFlags::MS_BIND,
            None::<&str>,
        )
        .context("Failed to bind mount new namespace")?;

        // New namespaces inherit the host's IPv4 settings, commonly loose
        // reverse-path filtering, which accepts guest packets with any routable
        // source. Use strict mode for every interface created below; the kernel
        // applies max(all, dev), so both values must be strict.
        for conf in ["all", "default"] {
            fs::write(format!("/proc/sys/net/ipv4/conf/{conf}/rp_filter"), "1")
                .with_context(|| format!("Failed to enable strict rp_filter for {conf}"))?;
        }

        // Configure interfaces inside the namespace via netlink
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .context("Failed to build tokio runtime in thread")?;
        let tap_ip = address_plan.tap_ip();
        let vm_link_prefix = address_plan.vm_link_prefix();

        rt.block_on(Self::configure_namespace_interfaces(
            idx,
            veth_vm_ip,
            veth_host_ip,
            tap_ip,
            vm_link_prefix,
            host_ns_fd,
        ))?;

        // Enable IP forwarding inside this namespace so packets received on tap0
        // (from the VM) can be forwarded to vpeer (towards the host/internet).
        fs::write("/proc/sys/net/ipv4/ip_forward", "1")
            .context("Failed to enable IP forwarding in namespace")?;

        // Reduce ARP retransmit delay for faster resume (issue #272)
        Self::tune_neigh_retrans_time_ms("tap0");
        Self::tune_neigh_retrans_time_ms("vpeer");

        // IPTables Setup
        Self::configure_namespace_iptables_rules(
            host_interaction_ip,
            veth_vm_ip,
            address_plan.vm_ip(),
            config.guest_dns_ip,
            &address_plan.internal_egress_denied_cidrs(),
        )
    }

    /// Configures all network interfaces inside the namespace:
    /// creates the veth pair across namespaces, sets up loopback/vpeer/tap0, and adds default route.
    #[tracing::instrument(
        skip(host_ns_fd),
        fields(
            slot = idx,
            veth_vm_ip = %veth_vm_ip,
            veth_host_ip = %veth_host_ip
        )
    )]
    async fn configure_namespace_interfaces(
        idx: u32,
        veth_vm_ip: Ipv4Addr,
        veth_host_ip: Ipv4Addr,
        tap_ip: Ipv4Addr,
        vm_link_prefix: u8,
        host_ns_fd: BorrowedFd<'_>,
    ) -> Result<()> {
        let (connection, handle, _) = new_connection().context("Failed to connect to netlink")?;
        tokio::spawn(connection);

        // Create Veth Pair (veth-{idx} and vpeer)
        let veth_name = Self::host_veth_name(idx);
        let vpeer_name = "vpeer";

        // Create the host peer in its final namespace. Moving it after creation
        // waits for an RCU barrier while holding the host-wide RTNL lock.
        let mut veth_msg = netlink_packet_route::link::LinkMessage::default();
        veth_msg
            .attributes
            .push(LinkAttribute::IfName(vpeer_name.into()));

        let mut peer_msg = netlink_packet_route::link::LinkMessage::default();
        peer_msg.attributes.push(LinkAttribute::IfName(veth_name));
        peer_msg
            .attributes
            .push(LinkAttribute::NetNsFd(host_ns_fd.as_raw_fd()));

        let info = LinkAttribute::LinkInfo(vec![
            LinkInfo::Kind(InfoKind::Veth),
            LinkInfo::Data(InfoData::Veth(InfoVeth::Peer(peer_msg))),
        ]);
        veth_msg.attributes.push(info);

        handle
            .link()
            .add(veth_msg)
            .execute()
            .await
            .context("Failed to create veth pair")?;

        // Configure IPs inside NS
        // Loopback UP
        let mut lo_links = handle.link().get().match_name("lo".to_string()).execute();
        if let Some(lo) = lo_links.try_next().await? {
            let mut msg = netlink_packet_route::link::LinkMessage::default();
            msg.header.index = lo.header.index;
            msg.header.flags.insert(LinkFlags::Up);
            msg.header.change_mask.insert(LinkFlags::Up);

            handle
                .link()
                .set(msg)
                .execute()
                .await
                .context("Failed to set lo up")?;
        }

        // Vpeer setup
        // For /31 point-to-point links (RFC 3021), we should NOT set a broadcast address.
        let vpeer_name_str = "vpeer";
        let mut vpeer_links = handle
            .link()
            .get()
            .match_name(vpeer_name_str.to_string())
            .execute();
        if let Some(vpeer) = vpeer_links.try_next().await? {
            // Add IP without broadcast (RFC 3021 for /31)
            Self::add_address_no_broadcast(&handle, vpeer.header.index, veth_vm_ip, 31)
                .await
                .context("Failed to add address to vpeer")?;

            // Set vpeer UP
            let mut link_msg = netlink_packet_route::link::LinkMessage::default();
            link_msg.header.index = vpeer.header.index;
            link_msg.header.flags.insert(LinkFlags::Up);
            link_msg.header.change_mask.insert(LinkFlags::Up);
            handle
                .link()
                .set(link_msg)
                .execute()
                .await
                .context("Failed to set vpeer up")?;
        }

        // Create tap0 owned by the runtime user. Firecracker runs without
        // CAP_NET_ADMIN, and some kernels refuse to attach an unprivileged
        // process to a persistent tap device that has no owner.
        let owner = nix::unistd::Uid::effective().to_string();
        let status = crate::privileges::run_with_scoped_capabilities(
            &[crate::privileges::CAP_NET_ADMIN],
            || {
                Command::new("ip")
                    .args(["tuntap", "add", "tap0", "mode", "tap", "user", &owner])
                    .status()
                    .context("Failed to execute ip tuntap")
            },
        )?;
        if !status.success() {
            return Err(anyhow!("ip tuntap add failed"));
        }

        // Enable tap0 and add strict IP via Netlink
        let mut tap_links = handle.link().get().match_name("tap0".to_string()).execute();
        if let Some(tap) = tap_links.try_next().await? {
            handle
                .address()
                .add(tap.header.index, IpAddr::V4(tap_ip), vm_link_prefix)
                .execute()
                .await
                .context("Failed to add address to tap0")?;

            let mut link_msg = netlink_packet_route::link::LinkMessage::default();
            link_msg.header.index = tap.header.index;
            link_msg.header.flags.insert(LinkFlags::Up);
            link_msg.header.change_mask.insert(LinkFlags::Up);
            handle
                .link()
                .set(link_msg)
                .execute()
                .await
                .context("Failed to set tap0 up")?;
        }

        // Add default route via veth_host_ip (the host side of the veth pair)
        // Using rtnetlink's RouteMessageBuilder API
        let route_msg = rtnetlink::RouteMessageBuilder::<std::net::Ipv4Addr>::new()
            .gateway(veth_host_ip)
            .build();
        handle
            .route()
            .add(route_msg)
            .execute()
            .await
            .context("Failed to add default route")?;

        Ok(())
    }

    /// Builds the kernel `ip=` boot argument for this slot's VM network configuration.
    ///
    /// Format: `ip=<vm_ip>::<tap_ip>:<netmask>:<hostname>:<iface>:<autoconf>:<dns>`
    pub(crate) fn build_ip_boot_arg(&self) -> String {
        format!(
            "ip={}::{}:{}:instance:eth0:off:{}",
            self.config.address_plan.vm_ip(),
            self.config.address_plan.tap_ip(),
            self.config.address_plan.vm_link_mask(),
            self.config.guest_dns_ip
        )
    }

    pub(crate) fn guest_dns_server(&self) -> Ipv4Addr {
        self.config.guest_dns_ip
    }

    pub(crate) fn namespace_path(&self) -> std::path::PathBuf {
        self.config.netns_dir.join(&self.namespace_id)
    }

    /// Start DHCP for the one guest address assigned to this slot. The lease
    /// must be destroyed on release so a Linux guest cannot inherit the rule.
    pub(crate) async fn start_dhcp(&self, log: &std::path::Path) -> Result<tokio::process::Child> {
        use crate::privileges::{
            spawn_tokio_command_in_netns, CAP_NET_ADMIN, CAP_NET_BIND_SERVICE, CAP_NET_RAW,
        };

        let netns = self.namespace_path();
        let mut allow = tokio::process::Command::new("iptables");
        allow.args([
            "-w",
            "-t",
            "raw",
            "-I",
            "PREROUTING",
            "-i",
            "tap0",
            "-s",
            "0.0.0.0/32",
            "-d",
            "255.255.255.255/32",
            "-p",
            "udp",
            "--sport",
            "68",
            "--dport",
            "67",
            "-j",
            "ACCEPT",
        ]);
        let mut rule = spawn_tokio_command_in_netns(allow, &[CAP_NET_ADMIN], &netns).await?;
        anyhow::ensure!(
            rule.wait().await?.success(),
            "failed to allow slot DHCP broadcasts"
        );

        let ip = self.config.address_plan.vm_ip();
        let gateway = self.config.address_plan.tap_ip();
        let mask = self.config.address_plan.vm_link_mask();
        let dns = self.guest_dns_server();
        let mut dhcp = tokio::process::Command::new("dnsmasq");
        dhcp.args([
            "--no-daemon",
            "--conf-file=/dev/null",
            "--port=0",
            "--interface=tap0",
            "--bind-interfaces",
            "--no-ping",
            "--leasefile-ro",
            "--dhcp-authoritative",
            &format!("--dhcp-range={ip},{ip},{mask},1h"),
            &format!("--dhcp-option=option:router,{gateway}"),
            &format!("--dhcp-option=option:dns-server,{dns}"),
        ])
        .stdin(std::process::Stdio::null())
        .stderr(File::create(log)?)
        .kill_on_drop(true);
        spawn_tokio_command_in_netns(
            dhcp,
            &[CAP_NET_BIND_SERVICE, CAP_NET_ADMIN, CAP_NET_RAW],
            &netns,
        )
        .await
        .context("start sandbox DHCP server (dnsmasq)")
    }

    async fn run_namespace_iptables(
        netns: &std::path::Path,
        table: Option<&str>,
        args: &[&str],
    ) -> Result<()> {
        let mut command = tokio::process::Command::new("iptables");
        command
            .arg("-w")
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::piped());
        if let Some(table) = table {
            command.args(["-t", table]);
        }
        command.args(args);
        let child = crate::privileges::spawn_tokio_command_in_netns(
            command,
            &[crate::privileges::CAP_NET_ADMIN],
            netns,
        )
        .await
        .context("spawn namespace iptables")?;
        let output = child
            .wait_with_output()
            .await
            .context("wait namespace iptables")?;
        anyhow::ensure!(
            output.status.success(),
            "namespace iptables {:?} failed: {}",
            args,
            String::from_utf8_lossy(&output.stderr).trim()
        );
        Ok(())
    }

    async fn delete_namespace_iptables_rule(netns: &std::path::Path, args: &[&str]) -> Result<()> {
        match Self::run_namespace_iptables(netns, Some("mangle"), args).await {
            Ok(()) => Ok(()),
            Err(error) if is_missing_iptables_rule_error(&format!("{error:#}")) => Ok(()),
            Err(error) => Err(error),
        }
    }

    const WINDOWS_BOOTSTRAP_RULES: [&'static [&'static str]; 4] = [
        &[
            "-i", "tap0", "-p", "udp", "--sport", "68", "--dport", "67", "-j", "ACCEPT",
        ],
        &[
            "-i",
            "tap0",
            "-m",
            "conntrack",
            "--ctstate",
            "ESTABLISHED,RELATED",
            "--ctdir",
            "REPLY",
            "-j",
            "ACCEPT",
        ],
        &["-i", "tap0", "-j", "DROP"],
        &[
            "-i",
            "vpeer",
            "-m",
            "conntrack",
            "--ctdir",
            "REPLY",
            "-j",
            "DROP",
        ],
    ];

    /// Close guest egress before Windows boot while keeping DHCP and
    /// host-initiated readiness traffic with its replies working. Rules in
    /// mangle PREROUTING run before conntrack exceptions and proxy redirects.
    pub(crate) async fn isolate_windows_bootstrap(&self) -> Result<()> {
        if self.windows_isolated.swap(true, Ordering::AcqRel) {
            return Ok(());
        }
        let netns = self.namespace_path();
        let result = async {
            for rule in Self::WINDOWS_BOOTSTRAP_RULES.iter().rev().copied() {
                let mut args = vec!["-I", "PREROUTING", "1"];
                args.extend_from_slice(rule);
                Self::run_namespace_iptables(&netns, Some("mangle"), &args).await?;
            }
            Ok::<(), anyhow::Error>(())
        }
        .await;
        if let Err(error) = result {
            for rule in Self::WINDOWS_BOOTSTRAP_RULES {
                let mut args = vec!["-D", "PREROUTING"];
                args.extend_from_slice(rule);
                let _ = Self::delete_namespace_iptables_rule(&netns, &args).await;
            }
            self.windows_isolated.store(false, Ordering::Release);
            return Err(error);
        }
        // The TAP is closed; drop old proxy sessions and their listener before
        // the guest is reconstructed. Readiness activates the policy later.
        self.egress_proxy.teardown(self.host_interaction_ip);
        Ok(())
    }

    /// Remove temporary bootstrap isolation after the requested egress policy
    /// has been activated.
    pub(crate) async fn finish_windows_bootstrap(&self) -> Result<()> {
        if !self.windows_isolated.swap(false, Ordering::AcqRel) {
            return Ok(());
        }
        let netns = self.namespace_path();
        let mut first_error = None;
        for rule in Self::WINDOWS_BOOTSTRAP_RULES {
            let mut args = vec!["-D", "PREROUTING"];
            args.extend_from_slice(rule);
            if let Err(error) = Self::delete_namespace_iptables_rule(&netns, &args).await {
                if first_error.is_none() {
                    first_error = Some(error);
                }
            }
        }
        if let Some(error) = first_error {
            self.windows_isolated.store(true, Ordering::Release);
            return Err(error);
        }
        Ok(())
    }

    pub(crate) fn set_egress_policy(
        &mut self,
        policy: Option<&SandboxNetworkPolicy>,
    ) -> Result<()> {
        // Policy updates run through the owning FirecrackerSandbox's mutable
        // operation lock; cleanup owns this Slot exclusively. Avoid holding a
        // second lock across namespace I/O, iptables, or proxy joins.
        let wants_rules = policy.is_some_and(SandboxNetworkPolicy::has_runtime_egress_rules);
        if !wants_rules && !self.user_egress_rules_present {
            return Ok(());
        }

        let requires_egress_proxy = policy.is_some_and(SandboxNetworkPolicy::requires_egress_proxy);
        let had_active_proxy_policy = self.egress_proxy.has_active(self.host_interaction_ip);
        if requires_egress_proxy {
            self.egress_proxy
                .ensure_listener(self.host_interaction_ip, &self.namespace_path())?;
            self.egress_proxy.prepare(
                self.host_interaction_ip,
                policy.expect("proxy policy must be present when interception is requested"),
            );
            // There was no old proxy policy to preserve. Activating before the
            // redirect is installed keeps the old default-allow behavior while
            // the namespace rules are being committed.
            if !had_active_proxy_policy {
                self.egress_proxy.activate(self.host_interaction_ip);
            }
        }

        let netns_path = self.namespace_path();
        let guest_dns_ip = self.config.guest_dns_ip;
        let egress_proxy_port = self.egress_proxy.port();
        let policy = policy.cloned();
        let handle = thread::spawn(move || -> Result<()> {
            let netns = File::open(&netns_path).with_context(|| {
                format!("failed to open network namespace {}", netns_path.display())
            })?;
            nix::sched::setns(netns.as_fd(), CloneFlags::CLONE_NEWNET)
                .context("failed to enter sandbox network namespace")?;
            set_namespace_egress_policy(policy.as_ref(), guest_dns_ip, egress_proxy_port)
        });

        let result = match handle.join() {
            Ok(result) => result,
            Err(e) => Err(anyhow!("egress policy setup thread panicked: {:?}", e)),
        };
        if result.is_ok() {
            self.user_egress_rules_present = wants_rules;
            if requires_egress_proxy && had_active_proxy_policy {
                self.egress_proxy.activate(self.host_interaction_ip);
            } else if !requires_egress_proxy {
                self.egress_proxy.deactivate(self.host_interaction_ip);
            }
        } else if requires_egress_proxy {
            if had_active_proxy_policy {
                self.egress_proxy.discard_pending(self.host_interaction_ip);
            } else {
                self.egress_proxy.teardown(self.host_interaction_ip);
            }
        }
        result
    }

    /// Configures iptables rules inside the namespace for VM traffic routing.
    /// This includes:
    /// - Enabling IP forwarding so the namespace can route between tap0 and vpeer.
    /// - FORWARD rules to permit traffic between the VM (tap0) and the host veth (vpeer).
    /// - SNAT/DNAT for host<->VM communication via host_interaction_ip.
    /// - Dropping guest packets whose source is not the VM's assigned address.
    #[tracing::instrument(fields(vm_ip = %vm_ip, host_interaction_ip = %host_interaction_ip))]
    fn configure_namespace_iptables_rules(
        host_interaction_ip: Ipv4Addr,
        veth_vm_ip: Ipv4Addr,
        vm_ip: Ipv4Addr,
        guest_dns_ip: Ipv4Addr,
        internal_egress_denied_cidrs: &[String],
    ) -> Result<()> {
        let commands = [
            // FORWARD: Allow traffic from VM (tap0) to host/internet (vpeer).
            IptablesRestoreCommand::Append {
                table: "filter",
                chain: "FORWARD",
                rule: "-i tap0 -o vpeer -j ACCEPT".to_string(),
            },
            // FORWARD: Allow established/related traffic from host/internet (vpeer) back to VM (tap0).
            IptablesRestoreCommand::Append {
                table: "filter",
                chain: "FORWARD",
                rule: "-i vpeer -o tap0 -m state --state RELATED,ESTABLISHED -j ACCEPT".to_string(),
            },
            // SNAT: Rewrite source IP from the VM to the slot's host interaction IP.
            // This covers both host<->VM communication and internet-bound traffic from the VM.
            // The host then applies its own MASQUERADE to reach the internet.
            IptablesRestoreCommand::Append {
                table: "nat",
                chain: "POSTROUTING",
                rule: format!("-o vpeer -s {} -j SNAT --to {}", vm_ip, host_interaction_ip),
            },
            // Namespace-local egress proxy connections originate from vpeer's
            // address rather than the guest address above. Give them the same
            // routable slot identity so host FORWARD/MASQUERADE rules apply.
            IptablesRestoreCommand::Append {
                table: "nat",
                chain: "POSTROUTING",
                rule: format!("-o vpeer -s {veth_vm_ip} -j SNAT --to {host_interaction_ip}"),
            },
            // DNAT: Rewrite destination IP from the host interaction IP to the VM.
            // This allows the host to reach the VM using the unique HostIP.
            IptablesRestoreCommand::Append {
                table: "nat",
                chain: "PREROUTING",
                rule: format!("-i vpeer -d {} -j DNAT --to {}", host_interaction_ip, vm_ip),
            },
            // Anti-spoofing: the guest may only send from its assigned address.
            // Other sources would bypass the SNAT above and leave the node as-is.
            IptablesRestoreCommand::Append {
                table: "raw",
                chain: "PREROUTING",
                rule: format!("-i tap0 ! -s {vm_ip} -j DROP"),
            },
        ];

        apply_iptables_commands(&commands, OpenFailurePolicy::ReturnErr)?;
        initialize_namespace_egress_chain(guest_dns_ip, internal_egress_denied_cidrs)
    }

    fn tune_neigh_retrans_time_ms(interface: &str) {
        let retrans_path = format!("/proc/sys/net/ipv4/neigh/{interface}/retrans_time_ms");

        for attempt in 0..=NEIGH_SYSCTL_RETRIES {
            match fs::write(&retrans_path, ARP_RETRANS_TIME_MS) {
                Ok(()) => {
                    return;
                }
                Err(err)
                    if err.kind() == std::io::ErrorKind::NotFound
                        && attempt < NEIGH_SYSCTL_RETRIES =>
                {
                    debug!(
                        interface,
                        path = %retrans_path,
                        attempt = attempt + 1,
                        error = %err,
                        "ARP retransmit sysctl not ready; retrying"
                    );
                    thread::sleep(Duration::from_millis(NEIGH_SYSCTL_RETRY_DELAY_MS));
                }
                Err(err) => {
                    warn!(
                        interface,
                        path = %retrans_path,
                        error = %err,
                        "failed to configure ARP retransmit delay"
                    );
                    return;
                }
            }
        }
    }

    /// Helper to run async code, handling the case where we might already be in a tokio runtime.
    fn run_async<F, T>(f: F) -> Result<T>
    where
        F: FnOnce() -> Result<T> + Send + 'static,
        T: Send + 'static,
    {
        let has_current_runtime =
            std::panic::catch_unwind(|| tokio::runtime::Handle::try_current().is_ok())
                .unwrap_or(false);

        if has_current_runtime {
            // We're inside a runtime, spawn a blocking thread to avoid nested runtime
            std::thread::spawn(f)
                .join()
                .map_err(|e| anyhow!("Thread panicked: {:?}", e))?
        } else {
            // Not inside a runtime, we can run directly
            f()
        }
    }

    #[tracing::instrument(
        fields(
            slot = idx,
            host_veth = %Self::host_veth_name(idx),
            veth_host_ip = %veth_host_ip,
            veth_vm_ip = %veth_vm_ip,
            host_interaction_ip = %host_interaction_ip
        )
    )]
    async fn configure_host_interface_async(
        idx: u32,
        veth_host_ip: Ipv4Addr,
        veth_vm_ip: Ipv4Addr,
        host_interaction_ip: Ipv4Addr,
    ) -> Result<()> {
        let (connection, handle, _) = new_connection().context("Netlink connect host")?;
        tokio::spawn(connection);

        let veth_name = Self::host_veth_name(idx);

        // Wait/Check for interface
        let mut links = handle.link().get().match_name(veth_name.clone()).execute();
        if let Some(link) = links.try_next().await? {
            // Add only the veth link IP, not the host_interaction_ip.
            // host_interaction_ip is used as a routing destination, not an interface address
            //
            // For /31 point-to-point links (RFC 3021), we should NOT set a broadcast address.
            Self::add_address_no_broadcast(&handle, link.header.index, veth_host_ip, 31)
                .await
                .context("Failed to add IP to host veth")?;

            // Set UP
            let mut link_msg = netlink_packet_route::link::LinkMessage::default();
            link_msg.header.index = link.header.index;
            link_msg.header.flags.insert(LinkFlags::Up);
            link_msg.header.change_mask.insert(LinkFlags::Up);
            handle
                .link()
                .set(link_msg)
                .execute()
                .await
                .context("Failed to set host veth up")?;

            // Add route from host to namespace: packets destined for host_interaction_ip
            // are forwarded through vpeer IP (in the namespace) as the gateway.
            // This is how the host can reach the VM - the namespace's DNAT rule then
            // translates the destination to the VM's internal IP.
            //
            // Using `ip route add` command as netlink route add with gateway on /31
            // subnet has compatibility issues with some kernel configurations.
            let output = crate::privileges::run_with_scoped_capabilities(
                &[crate::privileges::CAP_NET_ADMIN],
                || {
                    std::process::Command::new("ip")
                        .args([
                            "route",
                            "add",
                            &format!("{}/32", host_interaction_ip),
                            "via",
                            &veth_vm_ip.to_string(),
                            "dev",
                            &veth_name,
                        ])
                        .output()
                        .context("Failed to execute ip route add")
                },
            )?;

            if !output.status.success() {
                return Err(anyhow!(
                    "Failed to add route to {}/32 via {} dev {}: {}",
                    host_interaction_ip,
                    veth_vm_ip,
                    veth_name,
                    String::from_utf8_lossy(&output.stderr)
                ));
            }
        } else {
            return Err(anyhow!(
                "Host veth interface {} not found after creation",
                veth_name
            ));
        }
        Ok(())
    }

    /// Async helper to delete veth interface.
    /// Idempotent: succeeds even if the interface doesn't exist.
    async fn delete_veth_interface_async(idx: u32) -> Result<()> {
        let (connection, handle, _) = new_connection()?;
        tokio::spawn(connection);

        let veth_name = Self::host_veth_name(idx);
        let mut links = handle.link().get().match_name(veth_name.clone()).execute();

        // try_next returns Err if interface doesn't exist (ENODEV), treat as success
        match links.try_next().await {
            Ok(Some(link)) => {
                // Interface exists, try to delete; ignore "not found" race
                if let Err(e) = handle.link().del(link.header.index).execute().await {
                    let msg = e.to_string();
                    if !msg.contains("No such device") && !msg.contains("ENODEV") {
                        return Err(e.into());
                    }
                }
            }
            Ok(None) => {} // Interface not found
            Err(e) => {
                let msg = e.to_string();
                if !msg.contains("No such device") && !msg.contains("ENODEV") {
                    return Err(e.into());
                }
            }
        }
        Ok(())
    }

    /// Deletes host veth using Tokio-assisted netlink cleanup.
    ///
    /// This is the regular (non-shutdown) cleanup path and preserves the
    /// previous runtime behavior used by normal slot release.
    fn delete_host_veth_interface_with_tokio(idx: u32) -> Result<()> {
        Self::run_async(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .map_err(|e| anyhow!("Failed to build runtime: {}", e))?;
            rt.block_on(Self::delete_veth_interface_async(idx))
        })
    }

    /// Deletes host veth using `ip link del`.
    ///
    /// Kept synchronous as the fallback path for shutdown/exit cleanup where
    /// Tokio context may already be unavailable.
    fn delete_host_veth_interface_sync(idx: u32) -> Result<()> {
        let veth_name = Self::host_veth_name(idx);
        let output = crate::privileges::run_with_scoped_capabilities(
            &[crate::privileges::CAP_NET_ADMIN],
            || {
                Command::new("ip")
                    .args(["link", "del", &veth_name])
                    .output()
                    .context("Failed to execute ip link del")
            },
        )?;

        if output.status.success() {
            return Ok(());
        }

        let stderr = String::from_utf8_lossy(&output.stderr);
        let stderr_lower = stderr.to_lowercase();
        if stderr_lower.contains("cannot find device")
            || stderr_lower.contains("no such device")
            || stderr_lower.contains("not found")
        {
            return Ok(());
        }

        Err(anyhow!(
            "Failed to delete veth interface {}: {}",
            veth_name,
            stderr.trim()
        ))
    }

    /// Tries Tokio-assisted veth cleanup first and falls back to synchronous
    /// cleanup on either regular error or panic.
    #[tracing::instrument(fields(slot = idx, host_veth = %Self::host_veth_name(idx)))]
    fn delete_host_veth_interface(idx: u32) -> Result<()> {
        match std::panic::catch_unwind(|| Self::delete_host_veth_interface_with_tokio(idx)) {
            Ok(Ok(())) => Ok(()),
            Ok(Err(err)) => {
                info!(
                    slot = idx,
                    error = %err,
                    "tokio-assisted slot cleanup failed; falling back to sync cleanup"
                );
                Self::delete_host_veth_interface_sync(idx)
            }
            Err(_) => {
                info!(
                    slot = idx,
                    "tokio-assisted slot cleanup panicked; falling back to sync cleanup"
                );
                Self::delete_host_veth_interface_sync(idx)
            }
        }
    }

    /// Cleans up the network resources for this slot.
    /// This includes deleting the host-side veth interface, removing the network namespace,
    /// and removing the host-side MASQUERADE rule.
    /// Idempotent: safe to call multiple times or concurrently.
    #[tracing::instrument(
        skip(self),
        fields(
            slot = self.idx,
            namespace_id = %self.namespace_id,
            host_veth = %Self::host_veth_name(self.idx),
            host_interaction_ip = %self.host_interaction_ip,
            force_sync
        )
    )]
    pub(super) fn cleanup(&mut self, force_sync: bool) -> Result<(), NetworkError> {
        // Skip cleanup for slots that never attempted network setup.
        // This avoids touching host networking state for logical-only Slot values.
        if !self.cleanup_armed {
            return Ok(());
        }
        self.cleanup_armed = false;

        // A namespace-local listener pins the namespace. Stop proxy acceptance
        // before removing the veth and unmounting the namespace, including
        // panic/drop cleanup paths that bypass the normal release path.
        self.egress_proxy.teardown(self.host_interaction_ip);

        // 1. Delete Host Veth Interface (this destroys the pair)
        let delete_result = if force_sync {
            Self::delete_host_veth_interface_sync(self.idx)
        } else {
            Self::delete_host_veth_interface(self.idx)
        };
        if let Err(e) = delete_result {
            self.cleanup_armed = true;
            return Err(NetworkError::NamespaceError(e));
        }

        // 2. Unmount Netns Bind Mount (may need multiple unmounts if mounted multiple times)
        let netns_path = self.namespace_path();
        let path = netns_path.as_path();
        if path.exists() {
            loop {
                match nix::mount::umount(path) {
                    Ok(_) => continue,
                    Err(nix::errno::Errno::EINVAL) => break, // Not mounted anymore
                    Err(nix::errno::Errno::ENOENT) => break, // File removed by another process
                    Err(e) => {
                        self.cleanup_armed = true;
                        return Err(NetworkError::NamespaceError(anyhow!(
                            "Failed to unmount netns: {}",
                            e
                        )));
                    }
                }
            }

            // 3. Delete Netns File (ignore NotFound - another process may have deleted it)
            match fs::remove_file(path) {
                Ok(_) => {}
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => {
                    self.cleanup_armed = true;
                    return Err(NetworkError::IoError(e));
                }
            }
        }

        Ok(())
    }

    /// Add an IPv4 address to an interface without setting broadcast address.
    /// This is needed for /31 point-to-point links (RFC 3021) where there is no
    /// broadcast address. The rtnetlink crate's AddressMessageBuilder incorrectly
    /// calculates a broadcast address for /31 networks.
    async fn add_address_no_broadcast(
        handle: &Handle,
        if_index: u32,
        addr: Ipv4Addr,
        prefix_len: u8,
    ) -> Result<()> {
        let mut msg = AddressMessage::default();
        msg.header.family = AddressFamily::Inet;
        msg.header.prefix_len = prefix_len;
        msg.header.index = if_index;

        // Add Address and Local attributes (required for IPv4)
        // Do NOT add Broadcast attribute for /31 networks
        msg.attributes
            .push(AddressAttribute::Address(IpAddr::V4(addr)));
        msg.attributes
            .push(AddressAttribute::Local(IpAddr::V4(addr)));

        let mut req = NetlinkMessage::from(RouteNetlinkMessage::NewAddress(msg));
        req.header.flags = NLM_F_REQUEST | NLM_F_ACK | NLM_F_CREATE | NLM_F_EXCL;

        let mut response = handle.clone().request(req)?;
        while let Some(message) = response.next().await {
            if let NetlinkPayload::Error(err) = message.payload {
                return Err(anyhow!("Netlink error: {:?}", err));
            }
        }
        Ok(())
    }
}

impl Drop for Slot {
    fn drop(&mut self) {
        if let Err(e) = self.cleanup(true) {
            warn!(slot = self.idx, error = %e, "slot drop cleanup failed");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_slot(idx: u32, address_plan: NetworkAddressPlan) -> Result<Slot, NetworkError> {
        Slot::new(
            idx,
            SlotConfig::new(
                address_plan,
                Ipv4Addr::new(192, 0, 2, 53),
                std::env::temp_dir().join("aenv-network-tests/netns"),
            ),
            EgressProxy::new(),
        )
    }

    fn command_stdout(command: &str, args: &[&str]) -> Option<String> {
        let output = Command::new(command).args(args).output().ok()?;
        if !output.status.success() {
            return None;
        }
        Some(String::from_utf8_lossy(&output.stdout).into_owned())
    }

    fn host_veth_exists(slot_idx: u32) -> bool {
        let veth_name = Slot::host_veth_name(slot_idx);
        command_stdout("ip", &["-o", "link", "show", &veth_name])
            .map(|s| !s.trim().is_empty())
            .unwrap_or(false)
    }

    fn unused_test_slot() -> Slot {
        // Claim each index once so concurrent tests cannot pick the same free
        // slot before either of them creates it.
        static NEXT_IDX: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(30_000);
        let address_plan = NetworkAddressPlan::default();
        std::iter::repeat_with(|| NEXT_IDX.fetch_add(1, std::sync::atomic::Ordering::Relaxed))
            .take_while(|idx| *idx < MAX_SLOTS as u32)
            .find(|idx| !host_veth_exists(*idx))
            .and_then(|idx| test_slot(idx, address_plan).ok())
            .expect("failed to find an unused high-numbered network test slot")
    }

    #[test]
    fn test_slot_ip_calculation() {
        let address_plan = NetworkAddressPlan::default();

        // Test Slot 1
        let slot1 = test_slot(1, address_plan).expect("Slot 1 should be valid");
        assert_eq!(slot1.idx, 1);
        assert_eq!(slot1.host_interaction_ip.to_string(), "10.11.0.1");

        // Base 10.12.0.0. Offset 1*2 = 2.
        // Host: .2, VM: .3
        assert_eq!(slot1.veth_host_ip.to_string(), "10.12.0.2");
        assert_eq!(slot1.veth_vm_ip.to_string(), "10.12.0.3");

        // Test Slot 2
        let slot2 = test_slot(2, address_plan).expect("Slot 2 should be valid");
        assert_eq!(slot2.host_interaction_ip.to_string(), "10.11.0.2");
        // Offset 2*2 = 4. Host .4, VM .5
        assert_eq!(slot2.veth_host_ip.to_string(), "10.12.0.4");
        assert_eq!(slot2.veth_vm_ip.to_string(), "10.12.0.5");
    }

    #[test]
    fn custom_address_plan_calculates_slot_ips_and_boot_arg() {
        let config = crate::cfg::NetworkConfig {
            guest_dns_server: "auto".to_string(),
            egress: crate::cfg::NetworkEgressConfig::default(),
            internal: crate::cfg::NetworkInternalConfig {
                host_interaction_cidr: "100.64.0.0/16".to_string(),
                veth_cidr: "100.65.0.0/16".to_string(),
            },
        };
        let address_plan = NetworkAddressPlan::from_config(&config).unwrap();
        let slot = test_slot(2, address_plan).expect("slot should be valid");

        assert_eq!(slot.host_interaction_ip.to_string(), "100.64.0.2");
        assert_eq!(slot.veth_host_ip.to_string(), "100.65.0.4");
        assert_eq!(slot.veth_vm_ip.to_string(), "100.65.0.5");
        assert_eq!(
            slot.build_ip_boot_arg(),
            "ip=169.254.0.21::169.254.0.22:255.255.255.252:instance:eth0:off:192.0.2.53"
        );
    }

    #[test]
    fn test_slot_overflow() {
        let address_plan = NetworkAddressPlan::default();

        // Max valid index is 32767
        let max_valid = 32767;
        let slot = test_slot(max_valid, address_plan);
        assert!(slot.is_ok());

        // 32768 should fail
        let overflow = test_slot(32768, address_plan);
        assert!(overflow.is_err());
        match overflow {
            Err(NetworkError::SlotOutOfRange { idx, max }) => {
                assert_eq!(idx, 32768);
                assert_eq!(max, 32767);
            }
            _ => panic!("Expected SlotOutOfRange error"),
        }
    }

    #[test]
    fn empty_egress_policy_skips_known_clean_slot() {
        let mut slot = test_slot(1, NetworkAddressPlan::default()).unwrap();
        let empty_policy = SandboxNetworkPolicy::default();

        slot.set_egress_policy(None).unwrap();
        slot.set_egress_policy(Some(&empty_policy)).unwrap();

        assert!(!slot.user_egress_rules_present);
    }

    #[test]
    fn failed_egress_cleanup_keeps_slot_marked_dirty() {
        let mut slot = test_slot(1, NetworkAddressPlan::default()).unwrap();
        slot.user_egress_rules_present = true;

        assert!(slot.set_egress_policy(None).is_err());

        assert!(slot.user_egress_rules_present);
    }

    #[test]
    fn failed_egress_apply_keeps_clean_slot_marked_clean() {
        let mut slot = test_slot(1, NetworkAddressPlan::default()).unwrap();
        let policy = SandboxNetworkPolicy::new(
            true,
            crate::sandbox::network::BaseSandboxNetworkPolicy::Deny,
            crate::sandbox::network::SandboxNetworkEgressPolicy::default(),
        );

        assert!(slot.set_egress_policy(Some(&policy)).is_err());

        assert!(!slot.user_egress_rules_present);
    }

    #[test]
    #[ignore = "requires CAP_NET_ADMIN/CAP_SYS_ADMIN and affects system configuration"]
    fn reused_slot_restores_node_dns_and_clears_custom_dns() {
        crate::logging::init_for_tests();
        let mut slot = unused_test_slot();
        slot.create_network().unwrap();
        let filter = |slot: &Slot| {
            let namespace = File::open(slot.namespace_path()).unwrap();
            thread::spawn(move || {
                nix::sched::setns(namespace.as_fd(), CloneFlags::CLONE_NEWNET).unwrap();
                command_stdout("iptables-save", &["-t", "filter"]).unwrap()
            })
            .join()
            .unwrap()
        };
        let baseline = filter(&slot);
        let mut policy = SandboxNetworkPolicy::default();
        policy.egress.allowed_domains.push("example.com".into());
        policy
            .egress
            .denied_cidrs
            .push(crate::sandbox::ALL_INTERNET_TRAFFIC_CIDR);
        policy.egress.dns_servers = Some(vec![Ipv4Addr::new(203, 0, 113, 53)]);
        slot.set_egress_policy(Some(&policy)).unwrap();
        let custom = filter(&slot);
        assert!(!custom.contains("--dport 53"));
        assert!(custom.contains("-d 203.0.113.53/32 "));
        slot.set_egress_policy(None).unwrap();
        let restored = filter(&slot);
        let expected_node_dns = ["udp", "tcp"].map(|protocol| {
            format!(
                "-A AGENTENV-NODE-DNS -d {}/32 -p {protocol} -m {protocol} --dport 53 -j ACCEPT",
                slot.config.guest_dns_ip
            )
        });
        for rules in [&baseline, &restored] {
            assert_eq!(
                rules
                    .lines()
                    .filter(|line| line.starts_with("-A AGENTENV-NODE-DNS "))
                    .collect::<Vec<_>>(),
                expected_node_dns
            );
        }
        assert!(!restored.contains("-d 203.0.113.53/32 "));
        slot.cleanup(false).unwrap();
    }

    #[test]
    #[ignore = "requires CAP_NET_ADMIN/CAP_SYS_ADMIN and affects system configuration"]
    fn test_network_lifecycle() {
        crate::logging::init_for_tests();

        // Use a free high slot ID to avoid collisions with dev/prod and stale
        // devices from interrupted test runs.
        let mut slot = unused_test_slot();

        // 1. Create Network
        // This requires CAP_NET_ADMIN and CAP_SYS_ADMIN.
        match slot.create_network() {
            Ok(_) => {}
            Err(e) => {
                // If it fails due to permissions, we skip, otherwise fail
                let err_str = e.to_string();
                if err_str.contains("Operation not permitted") || err_str.contains("EPERM") {
                    println!("Skipping test due to lack of permissions");
                    return;
                }
                panic!("Failed to create network: {:?}", e);
            }
        }

        // 2. Verify Namespace File
        let netns_path = slot.namespace_path();
        assert!(
            netns_path.exists(),
            "Namespace file should exist after creation"
        );

        // 3. Verify Host Veth Interface
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let slot_idx = slot.idx;
        rt.block_on(async {
            let (connection, handle, _) = new_connection().unwrap();
            tokio::spawn(connection);
            let mut links = handle
                .link()
                .get()
                .match_name(Slot::host_veth_name(slot_idx))
                .execute();
            let link = links.try_next().await.unwrap();
            assert!(
                link.is_some(),
                "{} should exist on host",
                Slot::host_veth_name(slot_idx)
            );
            let flags = link.unwrap().header.flags;
            assert!(flags.contains(LinkFlags::Up | LinkFlags::LowerUp));
        });

        let namespace = netns_path.clone();
        let peer = thread::spawn(move || {
            let netns = File::open(namespace).unwrap();
            nix::sched::setns(netns.as_fd(), CloneFlags::CLONE_NEWNET).unwrap();
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            rt.block_on(async {
                let (connection, handle, _) = new_connection().unwrap();
                tokio::spawn(connection);
                let mut links = handle.link().get().match_name("vpeer".into()).execute();
                let link = links.try_next().await.unwrap().expect("vpeer should exist");
                assert!(link
                    .header
                    .flags
                    .contains(LinkFlags::Up | LinkFlags::LowerUp));
                let mut host = handle
                    .link()
                    .get()
                    .match_name(Slot::host_veth_name(slot_idx))
                    .execute();
                // ENODEV is expected: the host peer belongs only to the host namespace.
                match host.try_next().await {
                    Ok(None) => {}
                    Err(rtnetlink::Error::NetlinkError(err)) if err.raw_code() == -libc::ENODEV => {
                    }
                    result => panic!("Expected host peer to be absent, got {result:?}"),
                }
                assert_eq!(
                    fs::read_to_string("/proc/sys/net/ipv4/conf/vpeer/rp_filter")
                        .unwrap()
                        .trim(),
                    "1"
                );
            });
            // Firecracker attaches to tap0 without CAP_NET_ADMIN, so the
            // runtime user must own it. `ip` prints the owner by name.
            let euid = nix::unistd::Uid::effective();
            let owner = nix::unistd::User::from_uid(euid)
                .ok()
                .flatten()
                .map_or_else(|| euid.to_string(), |user| user.name);
            let details = command_stdout("ip", &["-d", "link", "show", "tap0"])
                .expect("ip -d link show tap0");
            assert!(
                details.contains(&format!("persist on user {owner} ")),
                "tap0 should be owned by {owner}: {details}"
            );
        })
        .join();

        // 4. Cleanup, including when the namespace-side assertions fail.
        let clean_res = slot.cleanup(false);
        assert!(clean_res.is_ok(), "cleanup should succeed");
        peer.expect("namespace-side checks failed");

        // 5. Verify Removal
        assert!(!netns_path.exists(), "Namespace file should be removed");
        rt.block_on(async {
            let (connection, handle, _) = new_connection().unwrap();
            tokio::spawn(connection);
            let mut links = handle
                .link()
                .get()
                .match_name(Slot::host_veth_name(slot_idx))
                .execute();
            // ENODEV (-19) is returned when interface doesn't exist, which is expected
            let link = links.try_next().await.unwrap_or(None);
            assert!(
                link.is_none(),
                "{} should be gone",
                Slot::host_veth_name(slot_idx)
            );
        });
    }

    /// Attaches to the slot's persistent `tap0`, as Firecracker would, so the
    /// test can inject frames that the namespace sees as guest traffic.
    fn open_tap0() -> File {
        let tap = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open("/dev/net/tun")
            .expect("open /dev/net/tun");
        // SAFETY: ifreq is plain old data; the name and flags are set before use.
        let mut req: libc::ifreq = unsafe { std::mem::zeroed() };
        for (dst, src) in req.ifr_name.iter_mut().zip(b"tap0") {
            *dst = *src as libc::c_char;
        }
        req.ifr_ifru.ifru_flags = (libc::IFF_TAP | libc::IFF_NO_PI) as libc::c_short;
        // SAFETY: TUNSETIFF reads a valid ifreq for the duration of the call.
        let rc = unsafe { libc::ioctl(tap.as_raw_fd(), libc::TUNSETIFF, &mut req) };
        assert_eq!(rc, 0, "TUNSETIFF tap0: {}", std::io::Error::last_os_error());
        tap
    }

    fn tap0_mac() -> Vec<u8> {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let (connection, handle, _) = new_connection().unwrap();
            tokio::spawn(connection);
            let link = handle
                .link()
                .get()
                .match_name("tap0".to_string())
                .execute()
                .try_next()
                .await
                .unwrap()
                .expect("tap0 should exist in the slot namespace");
            link.attributes
                .into_iter()
                .find_map(|attr| match attr {
                    LinkAttribute::Address(mac) => Some(mac),
                    _ => None,
                })
                .expect("tap0 should have a MAC address")
        })
    }

    /// Builds an Ethernet/IPv4/UDP frame (UDP checksum 0 is valid for IPv4).
    fn udp_frame(dst_mac: &[u8], src: Ipv4Addr, dst: Ipv4Addr, port: u16) -> Vec<u8> {
        let payload = b"spoof-test";
        let udp_len = (8 + payload.len()) as u16;
        let mut ip = vec![0x45, 0, 0, 0, 0, 0, 0x40, 0, 64, 17, 0, 0];
        ip[2..4].copy_from_slice(&(20 + udp_len).to_be_bytes());
        ip.extend_from_slice(&src.octets());
        ip.extend_from_slice(&dst.octets());
        let sum = ip
            .chunks(2)
            .map(|word| u32::from(u16::from_be_bytes([word[0], word[1]])))
            .sum::<u32>();
        let sum = (sum & 0xffff) + (sum >> 16);
        let checksum = !((sum & 0xffff) + (sum >> 16)) as u16;
        ip[10..12].copy_from_slice(&checksum.to_be_bytes());

        let mut frame = dst_mac.to_vec();
        frame.extend_from_slice(&[0x02, 0, 0, 0, 0, 0x01, 0x08, 0x00]);
        frame.extend_from_slice(&ip);
        frame.extend_from_slice(&40000u16.to_be_bytes());
        frame.extend_from_slice(&port.to_be_bytes());
        frame.extend_from_slice(&udp_len.to_be_bytes());
        frame.extend_from_slice(&[0, 0]);
        frame.extend_from_slice(payload);
        frame
    }

    #[test]
    #[ignore = "requires CAP_NET_ADMIN/CAP_SYS_ADMIN and affects system configuration"]
    fn node_dns_cannot_bypass_platform_denies() {
        use std::io::Write as _;

        crate::logging::init_for_tests();
        for (dns_ip, denied_cidr) in [
            (Ipv4Addr::new(169, 254, 1, 1), "169.254.0.0/16"),
            (Ipv4Addr::new(10, 11, 0, 9), "10.11.0.0/16"),
        ] {
            let mut slot = unused_test_slot();
            Arc::get_mut(&mut slot.config).unwrap().guest_dns_ip = dns_ip;
            slot.create_network().unwrap();
            let netns_path = slot.namespace_path();
            let vm_ip = slot.config.address_plan.vm_ip();
            let result = thread::spawn(move || {
                let netns = File::open(netns_path).unwrap();
                nix::sched::setns(netns.as_fd(), CloneFlags::CLONE_NEWNET).unwrap();
                // Keep even a mistakenly accepted probe inside this namespace.
                apply_iptables_commands(
                    &[IptablesRestoreCommand::Append {
                        table: "mangle",
                        chain: "POSTROUTING",
                        rule: "-o vpeer -j DROP".to_string(),
                    }],
                    OpenFailurePolicy::ReturnErr,
                )
                .unwrap();
                let mut tap = open_tap0();
                tap.write_all(&udp_frame(&tap0_mac(), vm_ip, dns_ip, 53))
                    .unwrap();
                let destination = format!("-d {denied_cidr} ");
                for _ in 0..100 {
                    let rules = command_stdout("iptables-save", &["-c", "-t", "filter"])
                        .expect("read firewall counters");
                    if rules.lines().any(|line| {
                        line.starts_with("[1:")
                            && line.contains("-A AGENTENV-EGRESS ")
                            && line.contains(&destination)
                            && line.contains("-j REJECT")
                    }) {
                        return;
                    }
                    thread::sleep(Duration::from_millis(10));
                }
                panic!(
                    "DNS to {dns_ip} must hit the platform deny for {denied_cidr}:\n{}",
                    command_stdout("iptables-save", &["-c", "-t", "filter"]).unwrap()
                );
            })
            .join();
            slot.cleanup(false).unwrap();
            result.expect("DNS probe thread panicked");
        }
    }

    #[test]
    #[ignore = "requires CAP_NET_ADMIN/CAP_SYS_ADMIN and affects system configuration"]
    fn guest_packets_with_foreign_source_are_dropped() {
        use std::io::Write as _;

        crate::logging::init_for_tests();
        let mut slot = unused_test_slot();
        if let Err(e) = slot.create_network() {
            let err_str = e.to_string();
            if err_str.contains("Operation not permitted") || err_str.contains("EPERM") {
                println!("Skipping test due to lack of permissions");
                return;
            }
            panic!("Failed to create network: {:?}", e);
        }

        let netns_path = slot.namespace_path();
        let vm_ip = slot.config.address_plan.vm_ip();
        let local_ip = slot.veth_vm_ip;
        // Another slot's routable identity and an arbitrary public address.
        let foreign_sources = [Ipv4Addr::new(10, 11, 0, 9), Ipv4Addr::new(203, 0, 113, 7)];
        let result = thread::spawn(move || {
            let netns = File::open(&netns_path).unwrap();
            nix::sched::setns(netns.as_fd(), CloneFlags::CLONE_NEWNET).unwrap();
            let mut tap = open_tap0();
            let mac = tap0_mac();
            let socket = std::net::UdpSocket::bind((local_ip, 0)).unwrap();
            socket
                .set_read_timeout(Some(Duration::from_millis(500)))
                .unwrap();
            let port = socket.local_addr().unwrap().port();
            let mut delivered = |src: Ipv4Addr| {
                tap.write_all(&udp_frame(&mac, src, local_ip, port))
                    .unwrap();
                socket.recv(&mut [0; 64]).is_ok()
            };

            let assigned = delivered(vm_ip);
            let foreign = foreign_sources.map(&mut delivered);
            // Strict rp_filter must still reject spoofed sources on its own.
            apply_iptables_commands(
                &[IptablesRestoreCommand::Delete {
                    table: "raw",
                    chain: "PREROUTING",
                    rule: format!("-i tap0 ! -s {vm_ip} -j DROP"),
                }],
                OpenFailurePolicy::ReturnErr,
            )
            .unwrap();
            let foreign_without_raw_rule = foreign_sources.map(&mut delivered);
            (assigned, foreign, foreign_without_raw_rule)
        })
        .join();
        assert!(slot.cleanup(false).is_ok(), "cleanup should succeed");

        let (assigned, foreign, foreign_without_raw_rule) = result.expect("probe thread panicked");
        assert!(
            assigned,
            "packet from the assigned VM IP should be delivered"
        );
        assert_eq!(foreign, [false, false], "spoofed sources should be dropped");
        assert_eq!(
            foreign_without_raw_rule,
            [false, false],
            "strict rp_filter should drop spoofed sources without the raw rule"
        );
    }
}
