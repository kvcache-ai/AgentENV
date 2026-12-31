# Networking

Each sandbox has an isolated network stack. Networking controls two separate boundaries:

- **Egress:** which IP addresses, CIDRs, and domains the sandbox can connect to.
- **Ingress:** whether services exposed through the AgentENV proxy are public or require the sandbox traffic access token.

## What You Can Configure

Network configuration has two levels. Configure node-level guardrails in the
AgentENV config file; they apply to every sandbox on that node. Configure
sandbox-level policy by sending fields in sandbox API requests. Sandbox egress
policy can be set at creation and replaced later with an update request.

| Scope | Field | Default | Meaning |
|---|---|---|---|
| Sandbox | `allow_internet_access` (warm)<br>`allowInternetAccess` (cold) | `true` | Base egress policy. `false` rejects destinations without a matching grant, including DNS. |
| Sandbox | `network.allowOut` | Empty | Allowed IPv4 CIDRs, IPs, or domain patterns. |
| Sandbox | `network.denyOut` | Empty | Denied IPv4 CIDRs or IPs. Domains are not supported. |
| Sandbox | `network.dnsServers` | Node resolver | Additional access for domain allowlists. See [DNS access](#dns-access). |
| Sandbox | `network.`<br>`allowPublicTraffic` | `true` | Whether proxied services are public. When `false`, requests require a traffic access token. |
| Node | `[network.egress].`<br>`always_denied_cidrs` | Configured in AgentENV config file | CIDRs denied before sandbox policy. Sandbox `allowOut` cannot override them. |

## Matching Rules

Rules are evaluated in this order:

```mermaid
flowchart LR
    A[Destination<br/>packet] --> N{Node-level<br/>deny?}
    N -->|Yes| E[Reject<br/>traffic]
    N -->|No| R{Node DNS<br/>grant?}
    R -->|Yes| C[Allow<br/>traffic]
    R -->|No| B{Matches allowOut<br/>or active dnsServers?}
    B -->|Yes| C
    B -->|No| D{Matches<br/>denyOut?}
    D -->|Yes| E
    D -->|No| F{"allow_internet_access?"}
    F -->|Yes| C
    F -->|No| E
```

`allowOut` can override an overlapping user-configured `denyOut`, but it cannot
override node-level internal/reserved-network deny rules. Setting
`allow_internet_access: false` adds a deny-by-default base policy after the
explicit rules.

Domain names can be used only in `allowOut` for HTTP/HTTPS connections. Exact
names and wildcard forms such as `*.example.com` are supported. If `allowOut`
contains a domain, also set `denyOut` to `["0.0.0.0/0"]` to block destinations
outside the domain, IP, and DNS grants.

## DNS Access

AgentENV configures the guest with an IPv4 resolver on cold boot. By default it
is the first node resolver that node egress policy permits, falling back to
`8.8.8.8`. Ordinary internet-enabled sandboxes can reach that resolver subject
to node-level and sandbox egress rules. With internet access disabled or all
traffic denied, an IP-only allowlist grants no additional DNS access.

> [!NOTE]
> All DNS grants, including the default node resolver, remain subject to internal network denies and `always_denied_cidrs`. Resolvers inside those ranges are skipped during selection, so a node whose resolvers are all denied needs `network.guest_dns_server` set to a permitted address, or the range allowed in the node policy.

When `allowOut` includes a domain, `dnsServers` (`dns_servers` in the E2B
Python SDK) controls additional access.

| `dnsServers` | Access |
|---|---|
| Omitted | UDP and TCP port 53 on the node-selected resolver, subject to node restrictions, including with `denyOut: ["0.0.0.0/0"]`. |
| `[]` | No additional access. Explicit IP and CIDR grants still apply. |
| Up to 10 IPv4 addresses | **All ports** on those addresses, subject to node restrictions. This replaces the node resolver grant. |

Without a domain in `allowOut`, `dnsServers` has no effect. The field only
changes the firewall. To use a custom resolver, configure it in the guest's
`/etc/resolv.conf` as well.

A reachable resolver can answer queries for any name. To allow HTTPS to a
domain without granting guest DNS access, use the following network settings
and supply an address with `curl --resolve example.com:443:203.0.113.1 https://example.com/`.
The proxy reads the TLS server name and resolves it on the host.

```json
{
  "allowOut": ["example.com"],
  "denyOut": ["0.0.0.0/0"],
  "dnsServers": []
}
```

## Configure at Creation

Both warm and cold sandbox creation support network policy.

Warm start from a template or snapshot:

```bash
curl -X POST \
  -H 'X-API-Key: test-key' \
  -H 'Content-Type: application/json' \
  -d '{
    "templateID": "my-ubuntu",
    "network": {
      "allowOut": ["*.example.com"],
      "denyOut": ["0.0.0.0/0"],
      "allowPublicTraffic": false
    }
  }' \
  http://127.0.0.1:8000/sandboxes
```

Cold start from an OCI image with all outbound access disabled, including DNS:

```bash
curl -X POST \
  -H 'X-API-Key: test-key' \
  -H 'Content-Type: application/json' \
  -d '{
    "image": "ubuntu:24.04",
    "allowInternetAccess": false
  }' \
  http://127.0.0.1:8000/sandboxes-cold
```

## Update a Running Sandbox

Replace the egress policy of a running sandbox:

```bash
curl -X PUT \
  -H 'X-API-Key: test-key' \
  -H 'Content-Type: application/json' \
  -d '{"allowOut": ["8.8.8.8/32"], "denyOut": ["0.0.0.0/0"]}' \
  http://127.0.0.1:8000/sandboxes/<sandbox-id>/network
```

The update replaces the current egress rules. Omitted fields return to their
defaults. Repeat `dnsServers` on each update to keep a custom list or an empty
list. Sandbox details show the list only when it was explicitly set.

In the current implementation, updates primarily affect new connections and do
not actively terminate existing ones. For domain-policy replacement, the old
policy remains active until the new namespace rules are installed and the new
proxy policy is activated.
