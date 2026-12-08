# Proxy

The reverse proxy lets you reach services running inside a sandbox from outside. It supports HTTP requests, SSE streams, and WebSocket connections.

## Endpoints

The gateway and runtime use the same routing rules. A configured sandbox host
(`{port}-{sandboxID}.{domain}`) takes precedence over routing headers and
preserves the entire path. Header routing on the base API host strips one
explicit `/proxy` prefix.

| Client path | Sandbox path with Host routing | Sandbox path with header routing |
| --- | --- | --- |
| `/` | `/` | `/` |
| `/proxy` | `/proxy` | `/` |
| `/proxy/` | `/proxy/` | `/` |
| `/files` | `/files` | `/files` |
| `/proxy/files` | `/proxy/files` | `/files` |
| `/proxy/proxy/files` | `/proxy/proxy/files` | `/proxy/files` |
| `/health` | `/health` | `/health` |
| `/metrics` | `/metrics` | `/metrics` |

Query strings are forwarded unchanged. With header routing, use the explicit
`/proxy` prefix if the sandbox path overlaps a control-plane API. For example,
`/proxy/sandboxes` reaches the sandbox's `/sandboxes` endpoint.
Health and metrics requests with a sandbox host or routing headers use sandbox
authentication. Omit both when checking the node itself.

For example, start an HTTP server on port `8080` inside a running sandbox:

```bash
aenv exec <sandbox-id> sh -c 'echo "Hello from AgentENV" > /tmp/index.html'
aenv exec <sandbox-id> python3 -m http.server 8080 --directory /tmp
```

Access the service through the AgentENV proxy:

```bash
curl http://127.0.0.1:8000/proxy/index.html \
  -H "x-agentenv-sandbox-id: <sandbox-id>" \
  -H "x-agentenv-target-port: 8080"
```

## Header-Based Routing

When using the base API host, identify the target sandbox and port with these headers:

| Header | Description |
|--------|-------------|
| `x-agentenv-sandbox-id` | Sandbox UUID to route to |
| `x-agentenv-target-port` | Port of the service inside the sandbox |

E2B-compatible aliases are also accepted:

| Header | Alias for |
|--------|-----------|
| `e2b-sandbox-id` | `x-agentenv-sandbox-id` |
| `e2b-sandbox-port` | `x-agentenv-target-port` |

Header routing requires both the sandbox ID and the port. If either is missing, the gateway and runtime return HTTP 400.
These routing headers are stripped before the request is forwarded to the sandbox.

## Access Control

Proxy authentication is independent from AgentENV API authentication:

| Traffic | When it applies | Required credential |
| --- | --- | --- |
| Public application ingress | The sandbox uses `allowPublicTraffic: true`, which is the default. | None |
| Private application ingress | The sandbox uses `allowPublicTraffic: false`. | `e2b-traffic-access-token: <trafficAccessToken>` |
| Secure envd traffic | The sandbox was created with secure communication enabled. | `X-Access-Token: <envdAccessToken>` |

`X-API-Key` authenticates AgentENV control-plane APIs only. It does not grant
access to private application ingress or secure envd. An `X-API-Key` or
`X-Admin-Token` header that carries the admin key or a team API key is stripped
on proxy requests; other values remain available to sandbox applications.
AgentENV also strips the traffic token, and forwards `X-Access-Token` only to
the matching secure envd port.

Host-based proxy requests derive the sandbox ID and port from `Host`. For example,
`http://8080-<sandbox-uuid>.sandbox.example.com/health` targets port `8080`.
The configured domain must route to the AgentENV server in single-node mode or
to the gateway in multi-node mode. Configure the same proxy domains on the
gateway and runtime nodes. Use the base API host for lifecycle and other
control-plane APIs.
