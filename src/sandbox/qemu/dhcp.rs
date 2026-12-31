//! Single-lease DHCP responder on a slot's `tap0`. Windows guests have no
//! kernel command line, so they learn the slot's fixed guest address here.
use crate::sandbox::network::GuestIpv4;
use anyhow::{Context, Result};
use std::{
    net::{Ipv4Addr, UdpSocket},
    os::fd::AsRawFd,
    path::Path,
};
use tokio::task::JoinHandle;

const BOOTREQUEST: u8 = 1;
const BOOTREPLY: u8 = 2;
const MAGIC_COOKIE: [u8; 4] = [99, 130, 83, 99];
const HEADER_LEN: usize = 240;

const DISCOVER: u8 = 1;
const OFFER: u8 = 2;
const REQUEST: u8 = 3;
const ACK: u8 = 5;
const NAK: u8 = 6;
const INFORM: u8 = 8;

const OPT_PAD: u8 = 0;
const OPT_NETMASK: u8 = 1;
const OPT_ROUTER: u8 = 3;
const OPT_DNS: u8 = 6;
const OPT_CLASSLESS_STATIC_ROUTE: u8 = 121;
const OPT_MICROSOFT_CLASSLESS_STATIC_ROUTE: u8 = 249;
const OPT_REQUESTED_IP: u8 = 50;
const OPT_LEASE_TIME: u8 = 51;
const OPT_MESSAGE_TYPE: u8 = 53;
const OPT_SERVER_ID: u8 = 54;
const OPT_END: u8 = 255;

/// Link-local address the guest's envd uses to read startup metadata.
const METADATA_IP: Ipv4Addr = Ipv4Addr::new(169, 254, 169, 254);

pub(super) struct DhcpServer {
    task: JoinHandle<()>,
}

impl Drop for DhcpServer {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl DhcpServer {
    /// Wait for the socket to close so a reused slot can bind port 67 again.
    pub async fn shutdown(mut self) {
        self.task.abort();
        let _ = (&mut self.task).await;
    }

    pub fn start(netns: &Path, guest: GuestIpv4) -> Result<Self> {
        let ns = std::fs::File::open(netns)?;
        let socket = crate::privileges::run_with_scoped_capabilities(
            &[
                crate::privileges::CAP_SYS_ADMIN,
                crate::privileges::CAP_NET_ADMIN,
            ],
            move || {
                if unsafe { libc::setns(ns.as_raw_fd(), libc::CLONE_NEWNET) } != 0 {
                    return Err(std::io::Error::last_os_error().into());
                }
                // Namespace-local, as in the metadata server.
                let sysctl = "/proc/sys/net/ipv4/ip_unprivileged_port_start";
                let previous = std::fs::read_to_string(sysctl)?;
                std::fs::write(sysctl, "0")?;
                let bound = UdpSocket::bind((Ipv4Addr::UNSPECIFIED, 67));
                std::fs::write(sysctl, previous)
                    .context("restore DHCP namespace port threshold")?;
                let socket = bound?;
                // Broadcast replies would otherwise follow the default route
                // out of vpeer.
                let device = b"tap0\0";
                if unsafe {
                    libc::setsockopt(
                        socket.as_raw_fd(),
                        libc::SOL_SOCKET,
                        libc::SO_BINDTODEVICE,
                        device.as_ptr().cast(),
                        device.len() as libc::socklen_t,
                    )
                } != 0
                {
                    return Err(std::io::Error::last_os_error().into());
                }
                socket.set_broadcast(true)?;
                socket.set_nonblocking(true)?;
                Ok(socket)
            },
        )?;
        let socket = tokio::net::UdpSocket::from_std(socket).context("DHCP socket")?;
        let task = tokio::spawn(async move {
            let mut buffer = [0u8; 1500];
            loop {
                let size = match socket.recv(&mut buffer).await {
                    Ok(size) => size,
                    Err(error) => {
                        tracing::warn!(%error, "QEMU DHCP responder exited");
                        return;
                    }
                };
                let Some((reply, destination)) = reply(&buffer[..size], &guest) else {
                    continue;
                };
                if let Err(error) = socket.send_to(&reply, (destination, 68)).await {
                    tracing::warn!(%error, "QEMU DHCP reply failed");
                }
            }
        });
        Ok(Self { task })
    }
}

/// Windows does not send link-local destinations through the default route,
/// so the metadata route must be explicit. The default route is repeated
/// because RFC 3442 clients ignore the router option when this option is present.
fn classless_static_routes(gateway: Ipv4Addr) -> Vec<u8> {
    let mut routes = vec![0]; // 0.0.0.0/0
    routes.extend_from_slice(&gateway.octets());
    routes.push(32);
    routes.extend_from_slice(&METADATA_IP.octets());
    routes.extend_from_slice(&gateway.octets());
    routes
}

/// Options of a packet, validated through `OPT_END`. Returns `None` for a
/// missing terminator, truncated option or truncated length byte.
fn parse_options(packet: &[u8]) -> Option<Vec<(u8, &[u8])>> {
    let mut rest = packet.get(HEADER_LEN..)?;
    let mut options = Vec::new();
    loop {
        let (&kind, tail) = rest.split_first()?;
        match kind {
            OPT_END => return Some(options),
            OPT_PAD => rest = tail,
            _ => {
                let (&len, tail) = tail.split_first()?;
                let value = tail.get(..len as usize)?;
                options.push((kind, value));
                rest = &tail[len as usize..];
            }
        }
    }
}

fn find_option<'a>(options: &[(u8, &'a [u8])], code: u8) -> Option<&'a [u8]> {
    options
        .iter()
        .find(|(kind, _)| *kind == code)
        .map(|(_, value)| *value)
}

#[cfg(test)]
fn option(packet: &[u8], code: u8) -> Option<&[u8]> {
    find_option(&parse_options(packet)?, code)
}

/// The reply to one client message and its destination, or `None` for
/// messages that need none.
fn reply(request: &[u8], guest: &GuestIpv4) -> Option<(Vec<u8>, Ipv4Addr)> {
    if request.len() < HEADER_LEN
        || request[0] != BOOTREQUEST
        || request[236..HEADER_LEN] != MAGIC_COOKIE
    {
        return None;
    }
    let options = parse_options(request)?;
    let ciaddr = Ipv4Addr::new(request[12], request[13], request[14], request[15]);
    let message = find_option(&options, OPT_MESSAGE_TYPE)?;
    let inform = message == [INFORM];
    let kind = match message {
        [DISCOVER] => OFFER,
        [REQUEST] => {
            if find_option(&options, OPT_SERVER_ID).is_some_and(|id| id != guest.gateway.octets()) {
                return None; // The client chose another server.
            }
            let requested = find_option(&options, OPT_REQUESTED_IP)
                .and_then(|ip| <[u8; 4]>::try_from(ip).ok())
                .map(Ipv4Addr::from)
                .unwrap_or(ciaddr);
            if requested == guest.address {
                ACK
            } else {
                NAK // e.g. a lease remembered from another network.
            }
        }
        [INFORM] => ACK,
        _ => return None,
    };
    // RFC 2131 §4.1: ACKs to a configured client address go to that address;
    // clients without an address and NAKs listen for broadcasts.
    let destination = if kind == ACK && ciaddr != Ipv4Addr::UNSPECIFIED && ciaddr == guest.address {
        guest.address
    } else {
        Ipv4Addr::BROADCAST
    };
    let mut packet = request[..HEADER_LEN].to_vec();
    packet[0] = BOOTREPLY;
    packet[3] = 0; // hops
    if !inform {
        packet[12..16].fill(0); // ciaddr
    }
    let yiaddr = if kind == NAK || inform {
        Ipv4Addr::UNSPECIFIED
    } else {
        guest.address
    };
    packet[16..20].copy_from_slice(&yiaddr.octets());
    packet[20..24].fill(0); // siaddr: no boot server
    packet[44..236].fill(0); // sname, file
    let mut options = vec![
        (OPT_MESSAGE_TYPE, vec![kind]),
        (OPT_SERVER_ID, guest.gateway.octets().to_vec()),
    ];
    if kind != NAK {
        if !inform {
            // Infinite: the guest keeps its address across pause, resume and
            // snapshot restore without renewing.
            options.push((OPT_LEASE_TIME, u32::MAX.to_be_bytes().to_vec()));
        }
        let routes = classless_static_routes(guest.gateway);
        options.extend([
            (OPT_NETMASK, guest.netmask.octets().to_vec()),
            (OPT_ROUTER, guest.gateway.octets().to_vec()),
            (OPT_DNS, guest.dns.octets().to_vec()),
            (OPT_CLASSLESS_STATIC_ROUTE, routes.clone()),
            (OPT_MICROSOFT_CLASSLESS_STATIC_ROUTE, routes),
        ]);
    }
    for (code, value) in options {
        packet.push(code);
        packet.push(value.len() as u8);
        packet.extend(value);
    }
    packet.push(OPT_END);
    Some((packet, destination))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn guest() -> GuestIpv4 {
        GuestIpv4 {
            address: Ipv4Addr::new(169, 254, 0, 21),
            gateway: Ipv4Addr::new(169, 254, 0, 22),
            netmask: Ipv4Addr::new(255, 255, 255, 252),
            dns: Ipv4Addr::new(10, 1, 2, 1),
        }
    }

    fn request(options: &[(u8, &[u8])]) -> Vec<u8> {
        let mut packet = vec![0u8; HEADER_LEN];
        packet[0] = BOOTREQUEST;
        packet[1] = 1;
        packet[2] = 6;
        packet[4..8].copy_from_slice(&[1, 2, 3, 4]); // xid
        packet[10] = 0x80; // broadcast flag
        packet[28..34].copy_from_slice(&[0x52, 0x54, 0, 0x12, 0x34, 0x56]);
        packet[236..].copy_from_slice(&MAGIC_COOKIE);
        packet.push(OPT_PAD);
        for (code, value) in options {
            packet.push(*code);
            packet.push(value.len() as u8);
            packet.extend_from_slice(value);
        }
        packet.push(OPT_END);
        packet
    }

    fn yiaddr(packet: &[u8]) -> Ipv4Addr {
        Ipv4Addr::new(packet[16], packet[17], packet[18], packet[19])
    }

    #[test]
    fn discover_is_offered_the_slot_address() {
        // Windows first asks for the lease it remembers from another network.
        let (offer, destination) = reply(
            &request(&[
                (OPT_MESSAGE_TYPE, &[DISCOVER]),
                (OPT_REQUESTED_IP, &[10, 0, 2, 15]),
            ]),
            &guest(),
        )
        .unwrap();
        assert_eq!(destination, Ipv4Addr::BROADCAST);
        assert_eq!(offer[0], BOOTREPLY);
        assert_eq!(&offer[4..8], &[1, 2, 3, 4]);
        assert_eq!(&offer[10..12], &[0x80, 0]);
        assert_eq!(&offer[28..34], &[0x52, 0x54, 0, 0x12, 0x34, 0x56]);
        assert_eq!(yiaddr(&offer), guest().address);
        assert_eq!(option(&offer, OPT_MESSAGE_TYPE), Some(&[OFFER][..]));
        assert_eq!(option(&offer, OPT_SERVER_ID), Some(&[169, 254, 0, 22][..]));
        assert_eq!(option(&offer, OPT_NETMASK), Some(&[255, 255, 255, 252][..]));
        assert_eq!(option(&offer, OPT_ROUTER), Some(&[169, 254, 0, 22][..]));
        assert_eq!(option(&offer, OPT_DNS), Some(&[10, 1, 2, 1][..]));
        assert_eq!(option(&offer, OPT_LEASE_TIME), Some(&[255; 4][..]));
    }

    #[test]
    fn replies_route_the_metadata_service_through_the_gateway() {
        let routes = vec![
            0, // 0.0.0.0/0
            169, 254, 0, 22, // via the gateway
            32, // 169.254.169.254/32
            169, 254, 169, 254, // destination
            169, 254, 0, 22, // via the gateway
        ];
        for request_packet in [
            request(&[(OPT_MESSAGE_TYPE, &[DISCOVER])]),
            request(&[
                (OPT_MESSAGE_TYPE, &[REQUEST]),
                (OPT_REQUESTED_IP, &[169, 254, 0, 21]),
                (OPT_SERVER_ID, &[169, 254, 0, 22]),
            ]),
        ] {
            let (reply, _) = reply(&request_packet, &guest()).unwrap();
            assert_eq!(
                option(&reply, OPT_CLASSLESS_STATIC_ROUTE),
                Some(routes.as_slice())
            );
            assert_eq!(
                option(&reply, OPT_MICROSOFT_CLASSLESS_STATIC_ROUTE),
                Some(routes.as_slice())
            );
            // The router option stays for clients that ignore classless routes.
            assert_eq!(option(&reply, OPT_ROUTER), Some(&[169, 254, 0, 22][..]));
        }
    }

    #[test]
    fn request_for_the_slot_address_is_acknowledged() {
        let (ack, destination) = reply(
            &request(&[
                (OPT_MESSAGE_TYPE, &[REQUEST]),
                (OPT_REQUESTED_IP, &[169, 254, 0, 21]),
                (OPT_SERVER_ID, &[169, 254, 0, 22]),
            ]),
            &guest(),
        )
        .unwrap();
        assert_eq!(destination, Ipv4Addr::BROADCAST);
        assert_eq!(option(&ack, OPT_MESSAGE_TYPE), Some(&[ACK][..]));
        assert_eq!(yiaddr(&ack), guest().address);
    }

    #[test]
    fn request_for_another_address_is_refused() {
        let (nak, destination) = reply(
            &request(&[
                (OPT_MESSAGE_TYPE, &[REQUEST]),
                (OPT_REQUESTED_IP, &[10, 0, 2, 15]),
            ]),
            &guest(),
        )
        .unwrap();
        assert_eq!(destination, Ipv4Addr::BROADCAST);
        assert_eq!(option(&nak, OPT_MESSAGE_TYPE), Some(&[NAK][..]));
        assert_eq!(yiaddr(&nak), Ipv4Addr::UNSPECIFIED);
        assert_eq!(option(&nak, OPT_ROUTER), None);
    }

    #[test]
    fn renewal_uses_ciaddr() {
        let mut renew = request(&[(OPT_MESSAGE_TYPE, &[REQUEST])]);
        renew[12..16].copy_from_slice(&[169, 254, 0, 21]);
        let (ack, destination) = reply(&renew, &guest()).unwrap();
        assert_eq!(option(&ack, OPT_MESSAGE_TYPE), Some(&[ACK][..]));
        assert_eq!(destination, guest().address);
    }

    #[test]
    fn inform_gets_options_without_a_lease() {
        let mut inform = request(&[(OPT_MESSAGE_TYPE, &[INFORM])]);
        inform[12..16].copy_from_slice(&[169, 254, 0, 21]);
        let (ack, destination) = reply(&inform, &guest()).unwrap();
        assert_eq!(option(&ack, OPT_MESSAGE_TYPE), Some(&[ACK][..]));
        assert_eq!(destination, guest().address);
        assert_eq!(yiaddr(&ack), Ipv4Addr::UNSPECIFIED);
        assert_eq!(&ack[12..16], &[169, 254, 0, 21]);
        assert_eq!(option(&ack, OPT_LEASE_TIME), None);
        assert_eq!(option(&ack, OPT_DNS), Some(&[10, 1, 2, 1][..]));
        assert_eq!(
            option(&ack, OPT_CLASSLESS_STATIC_ROUTE),
            Some(classless_static_routes(guest().gateway).as_slice())
        );
    }

    #[test]
    fn other_messages_are_ignored() {
        let guest = guest();
        // Another server was selected.
        assert!(reply(
            &request(&[
                (OPT_MESSAGE_TYPE, &[REQUEST]),
                (OPT_REQUESTED_IP, &[169, 254, 0, 21]),
                (OPT_SERVER_ID, &[10, 0, 2, 2]),
            ]),
            &guest
        )
        .is_none());
        // RELEASE, DECLINE, no type, a reply, truncated and malformed packets.
        assert!(reply(&request(&[(OPT_MESSAGE_TYPE, &[7])]), &guest).is_none());
        assert!(reply(&request(&[(OPT_MESSAGE_TYPE, &[4])]), &guest).is_none());
        assert!(reply(&request(&[]), &guest).is_none());
        let mut bootreply = request(&[(OPT_MESSAGE_TYPE, &[DISCOVER])]);
        bootreply[0] = BOOTREPLY;
        assert!(reply(&bootreply, &guest).is_none());
        assert!(reply(&[0u8; 100], &guest).is_none());
        let mut overrun = request(&[]);
        overrun.truncate(HEADER_LEN);
        overrun.extend([OPT_MESSAGE_TYPE, 9, DISCOVER]);
        assert!(reply(&overrun, &guest).is_none());
    }
}
