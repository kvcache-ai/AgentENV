# Teams

One AgentENV deployment can serve several teams. Each team has its own API
keys and sees only its own sandboxes, templates, snapshots, volumes, images,
and builds. Another team's resource is indistinguishable from a missing one:
requests for it return `404 Not Found`.

## The Admin Team and Key

Every deployment has a built-in `admin` team. The deployment's existing API key
(see [API Authentication](./authentication/api-authentication.md)) is the admin
key: it acts as the `admin` team, so a single-team deployment keeps working
unchanged after an upgrade, and resources created before teams existed belong to
`admin`.

The admin key also:

- can call `/nodes`, `/nodes/*`, `/admin/*`, and `/unstable/admin/*`. Ordinary
  team keys receive `403 Forbidden` on these routes.
- works in `X-Admin-Token` as well as `X-API-Key`.
- acts as another team when the request carries that team's ID in `X-Team-ID`.
  Ordinary team keys ignore `X-Team-ID`.

A team can be made an **admin team**. Its API keys then have the admin key's
rights above, except that `X-Admin-Token` accepts only the deployment admin
key. The built-in `admin` team is an admin team.

## Create a Key for Your Team

An operator issues the team's first key. Anyone with a team key can use
`POST /api-keys` to create another key for the same team.

```bash
curl -X POST http://127.0.0.1:8000/api-keys \
  -H "X-API-Key: $TEAM_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{"name":"ci"}'
```

The request and response follow E2B's API key format. AgentENV authenticates
with the existing team key. This endpoint ignores `X-Team-ID`, even for an
admin team's key. The deployment admin key must use
`POST /admin/teams/{teamID}/api-keys`.

Save the `key` from the `201 Created` response. It also contains `id`, `name`,
`mask`, and `createdAt`. AgentENV omits `createdBy` because a team key has no
user identity. Each new key has the team's full permissions and can create
more keys. Revoking one key leaves the others active.

## Manage Teams and Keys as an Operator

The following commands require the deployment admin key or a key of an admin team.

```bash
aenv admin team create research --name "Research" --email "research@example.com"
aenv admin team list
aenv admin team inspect <team-id>
aenv admin team update <team-id> --name "Research Lab"
aenv admin api-key create <team-id> ci    # prints the key once
aenv admin api-key list <team-id>
aenv admin api-key delete <team-id> <key-id>
aenv admin team promote <team-id>         # make it an admin team
aenv admin team demote <team-id>
```

The server assigns a positive integer ID to each new team. The built-in
`admin` team has ID `1`. Routes marked E2B use the same HTTP method and
path as E2B, with AgentENV team IDs and operator credentials.

| Method and path | Route | Purpose |
| --- | --- | --- |
| `POST /unstable/admin/teams` | AgentENV | Create a team with `slug`, `name`, and optional `email`. The response includes `teamID`. |
| `GET /unstable/admin/teams` | E2B | Filter, sort, and paginate teams (`sortBy=runningSandboxes` includes `runningSandboxCount`). Returns `items` and `total`. |
| `GET /unstable/admin/teams/{teamID}` | E2B | Inspect a team |
| `PATCH /unstable/admin/teams/{teamID}` | AgentENV | Change the name, contact email, or both |
| `GET /unstable/teams/{teamID}/limits` | E2B | Read a team's limits (accessible to that team's own API keys and to admin credentials) |
| `GET /unstable/admin/teams/{teamID}/limits` | E2B | Read a team's limits as an operator |
| `PATCH /unstable/admin/teams/{teamID}/limits` | E2B | Change or clear one or more limits |
| `PUT /unstable/admin/teams/{teamID}/admin` | AgentENV | Promote a team to an admin team |
| `DELETE /unstable/admin/teams/{teamID}/admin` | AgentENV | Remove a team's admin rights |
| `GET /admin/teams/{teamID}/api-keys` | E2B | List a team's API keys |
| `POST /admin/teams/{teamID}/api-keys` | E2B | Create an API key with a `name` |
| `DELETE /admin/teams/{teamID}/api-keys/{apiKeyID}` | E2B | Revoke a key |

Pass list filters in the query string. For example,
`GET /unstable/admin/teams?search=research&sortBy=name&sortOrder=asc&limit=10&offset=0`
returns the first ten matches in name order. The default page size is 50 and
the maximum is 100. The response reports the total before pagination.

Both PATCH endpoints update only the fields you supply and return the
updated resource. Send `{"email":""}` to remove a contact email. A team's
slug is permanent because it namespaces the team's templates.

An admin team cannot be banned, and a banned team cannot become an admin
team. Revoked keys, bans, and changes to admin status take effect within
a minute, the lifetime of key lookups cached by nodes. A banned team's requests return
`403 Forbidden`.

AgentENV stores only a SHA-256 hash of each key, in the same format as E2B, and
shows the raw key only in the response that creates it. Team keys start with
`aenv_`.

## Names and Public Templates

Template, snapshot, and volume names are unique within a team, so two teams can
each have a template named `python`. Responses list template and snapshot names
as `team-slug/alias`.

A team that owns a template can make it public, letting every team launch it:

```bash
curl -X PATCH http://127.0.0.1:8000/templates/<template-id> \
  -H "X-API-Key: <api-key>" -H "Content-Type: application/json" \
  -d '{"public": true}'
```

A bare alias resolves to the caller's own template first and then to a public
template, so `python` published publicly by `admin` works for every team that has
no `python` of its own. `team-slug/alias` names one team's template exactly. A
public alias must be unique across teams; publishing a second public `python`
returns `409 Conflict`. Only templates can be public, not sandbox snapshots.
Template lists show only the caller's own templates, as in E2B; use a public
template by its alias, `team-slug/alias` name, or ID.

Images and their tags (`aenv pull --image`, imageOnly builds, and images that
cold starts publish automatically) also belong to a team. A team can use an
image by digest only if it published that image itself, and the digest stays
usable after the team's tags move to newer images. Layer content is still
stored once and shared across teams.

Dockerfile builds keep teams apart as well. Each team builds from its own
BuildKit cache volume (`aenv-buildkit-cache`), which appears in its volume
list, and the worker that runs a build belongs to the team that started it.
Only the builder template is shared: it is an internal template that every
team's builds launch, but that no team can resolve, list, or launch.

## Limits

New teams start with all limits unset (`null` in JSON responses), meaning
unlimited. Operators configure per-team limits with
`PATCH /unstable/admin/teams/{teamID}/limits` or `aenv admin team limits`. A
team's own API keys can inspect their team's limits via
`GET /unstable/teams/{teamID}/limits` (calling it for another `teamID` returns
`403 Forbidden`).

| Field | Minimum | Scope and enforcement | Exceeded status |
| --- | --- | --- | --- |
| `maxVcpu` | `1` | Per-sandbox vCPU ceiling across warm/cold start, resume, connect, proxy auto-resume, fork, and template builds | `400 Bad Request` |
| `maxRamMb` | `1` | Per-sandbox memory ceiling (MiB) across the same lifecycle and build operations | `400 Bad Request` |
| `diskMb` | `1` | Per-sandbox and per-template root disk ceiling (MiB); pure upper-bound check without implicit shrinking | `400 Bad Request` |
| `maxLengthHours` | `1` | Maximum continuous execution session duration (hours) from start or resume | `400 Bad Request` |
| `concurrentSandboxes` | `0` | Active non-builder sandboxes across the cluster (`0` freezes all starts, resumes, forks, and auto-resumes; `fork` with `count >= limit` returns `400`) | `429 Too Many Requests` |
| `concurrentTemplateBuilds` | `1` | Active template or image builds (`POST /v3/templates`) for the team | `429 Too Many Requests` |
| `apiTeamRpsList` | `1` | Per-endpoint 1-second GCRA rate limit (requests/sec) across list and metrics endpoints | `429 Too Many Requests` |
| `apiTeamRpsDelete` | `1` | Per-endpoint 1-second GCRA rate limit (requests/sec) across sandbox, snapshot, template, and volume delete endpoints | `429 Too Many Requests` |

Notes on specific limits:

- **`diskMb` and 64 GiB sparse root disks**: Standard OCI images converted to
  OverlayBD carry a `65536` MiB (64 GiB) virtual root disk, and nodes keep
  `[ublk.overlaybd] allow_shrink = false` by default. AgentENV checks the
  effective root disk size directly against `diskMb` without auto-shrinking, so
  values below `65536` require native smaller images or `allow_shrink = true`.
- **`maxLengthHours` continuous session lifetime**: Explicitly requesting a
  `timeout` longer than `maxLengthHours` on create, cold start, resume,
  connect, or fork returns `400 Bad Request`; omitted or inherited timeouts are
  capped at `maxLengthHours`. Extending a running sandbox (`POST /sandboxes/{sandboxID}/timeout`,
  `/refreshes`, or running `/connect`) caps the new deadline to the time left
  in the current execution session and returns `400 Bad Request`
  (`Max instance length exceeded`) once the session reaches `maxLengthHours`.
  Resuming a paused sandbox starts a fresh execution session.
- **`concurrentSandboxes`**: Paused sandboxes and internal template-builder VMs
  do not consume a slot. Setting `concurrentSandboxes` to `0` blocks all new
  starts, wakes, forks, and proxy auto-resumes with `429 Too Many Requests`.
- **Rate-limit headers**: Endpoints governed by `apiTeamRpsList` or
  `apiTeamRpsDelete` return `RateLimit-Limit`, `RateLimit-Remaining`, and
  `RateLimit-Reset` headers (plus `Retry-After` on `429`). In multi-node
  clusters the gateway asks the primary scheduler to admit
  `GET /sandboxes`, `GET /v2/sandboxes`, and `GET /sandboxes/metrics` before
  listing nodes or looking up sandbox bindings. Each endpoint has its own
  bucket per effective team. A rejection returns `429` without sending list
  or metrics requests to the nodes. A failed admission check returns `503`.
  The gateway keeps no rate-limit state. Replicas share the same budget and
  restarting a gateway does not replenish it. Changes to a team's limit can
  take up to five seconds to reach other nodes and the scheduler.
- **Burst and refill**. A rate of `R` allows an initial burst of `R` requests
  and replenishes one request every `1/R` seconds. The limiter retains
  fractional microseconds between requests. Rejections leave the bucket
  unchanged. A rate change preserves the outstanding wait, rounded up to the
  next microsecond. Both the scheduler and standalone nodes cap the effective
  rate at 1,000,000,000 requests per second and report it in `RateLimit-Limit`.
  Use `null` for unlimited access.

```bash
aenv admin team limits <team-id> \
  --max-vcpu 8 --max-ram-mb 16384 --max-length-hours 24 \
  --concurrent-sandboxes 20 --concurrent-template-builds 4 \
  --disk-mb 65536 --api-team-rps-list 50 --api-team-rps-delete 20
aenv admin team limits <team-id> --concurrent-sandboxes 0   # freeze all sandbox starts/resumes
aenv admin team limits <team-id> --clear-max-vcpu           # clear one limit to unlimited (null)
aenv admin team limits <team-id> --clear                    # clear every limit to unlimited
```

In `PATCH /unstable/admin/teams/{teamID}/limits`, omitted fields keep their
current value and `null` clears a field back to unlimited. For example, the
following request sets a four-vCPU limit, clears the memory limit, and leaves
every other limit unchanged:

```bash
curl -X PATCH "http://127.0.0.1:8000/unstable/admin/teams/$TEAM_ID/limits" \
  -H "X-API-Key: $ADMIN_API_KEY" -H "Content-Type: application/json" \
  -d '{"maxVcpu":4,"maxRamMb":null}'
```

`GET` and `PATCH` return the E2B-compatible `limits` object. Unset limits are
`null`; for E2B response compatibility, `defaultFreeDiskSizeMb` is reported as
`0` and the unimplemented fields (`eventsTtlDays`, `maxFreeDiskSizeMb`,
`maxSecrets`) are reported as `null`.

## Multi-Node Deployments

Runtime nodes authenticate requests and enforce ownership themselves. The
gateway additionally rejects unknown or banned team keys before scheduling: it
asks a runtime node who the key authenticates as (`GET /internal/auth`) and
keeps the answer for 10 seconds. It needs no access to the metadata catalog and
no configuration for team keys. The gateway checks the admin key itself; while
no node is active, it answers team keys with `503 Service Unavailable`.

The gateway serves `GET /nodes` without forwarding it to a node, so there a
revoked key or a change to a team's admin status can take 10 seconds longer to
take effect.

The standalone metadata service authenticates its clients with the admin key, so
it must receive `AENV_API_KEY` like the nodes and gateway.

## Upgrading

- Upgrade the primary scheduler, then all runtime nodes, then the gateways.
  The new gateway requires `AdmitFanout` and the nodes' fan-out policy endpoint.
  Older gateways can continue using signed v1 deduplication tokens during the
  rollout. Only a v2 receipt proves the scheduler already admitted the request.
- The existing API key keeps full access as the admin key, and existing
  resources belong to `admin`. Run `server db migrate` to add the team tables.
- Template and snapshot `names` change from `alias` to `admin/alias`.
- `GET /sandboxes` lists only the caller's team's sandboxes, including for the
  admin key. Use `GET /nodes` for node-wide counts.
- Custom extension hooks receive `teamId`
  ([Lifecycle Hooks](./custom-extension/lifecycle-hooks.md)).
- Each team builds from its own BuildKit cache, so the first build after the
  upgrade starts with an empty cache and prepares a new internal builder
  template. The previous `aenv-buildkit-cache` volume and `aenv-builder-<hash>`
  template stay in `admin` as an ordinary volume and template; delete them
  once they are no longer needed.
