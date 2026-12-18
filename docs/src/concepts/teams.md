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

- calls the operator routes `/nodes*`, `/admin/*`, `/unstable/admin/*`,
  `/unstable/management/*`, and `/unstable/teams/*`, which reject ordinary
  team keys with `403 Forbidden`;
- is accepted in `X-Admin-Token` as well as `X-API-Key`;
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
aenv admin api-key create <team-id> ci    # prints the key once
aenv admin api-key list <team-id>
aenv admin api-key delete <team-id> <key-id>
aenv admin team ban <team-id> --reason "billing"
aenv admin team unban <team-id>
aenv admin team promote <team-id>         # make it an admin team
aenv admin team demote <team-id>
```

Team IDs are integers assigned when a team is created; `admin` is team `1`.

The following table lists the team management HTTP endpoints. An **E2B extension**
is an operation that AgentENV adds to the E2B API.

| Method and path | Compatibility | Purpose |
| --- | --- | --- |
| `POST /admin/teams` | E2B extension | Create a team from `slug`, `name`, and optional `email`. The response uses `teamID` for the assigned ID. |
| `POST /unstable/admin/teams/query` | E2B-compatible | Filter, sort, and paginate teams (`{"items", "total"}`) |
| `GET /unstable/admin/teams/{teamID}` | E2B-compatible | Inspect a team |
| `PUT /unstable/management/projects/{projectID}` | E2B-compatible | Create or update a team by explicit ID (`{"slug", "name", "email"}`) |
| `PUT /unstable/admin/teams/{teamID}/ban` | E2B-compatible | Ban a team with an optional `{"reason"}` body |
| `DELETE /unstable/admin/teams/{teamID}/ban` | E2B-compatible | Unban a team |
| `PUT /unstable/admin/teams/{teamID}/admin` | E2B extension | Promote a team to an admin team |
| `DELETE /unstable/admin/teams/{teamID}/admin` | E2B extension | Remove a team's admin rights |
| `GET /admin/teams/{teamID}/api-keys` | E2B-compatible | List a team's API keys |
| `POST /admin/teams/{teamID}/api-keys` | E2B-compatible | Create an API key (`{"name"}`) |
| `DELETE /admin/teams/{teamID}/api-keys/{apiKeyID}` | E2B-compatible | Revoke a key |
| `GET /unstable/teams/{teamID}/limits` | E2B-compatible | Read effective team limits (`{"limits": {...}}`, `0` = unlimited) |
| `PUT /unstable/management/projects/{projectID}/limits` | E2B-compatible | Reconcile per-sandbox limits (`0` = unlimited) |

A team's slug is permanent; it namespaces the team's template names. An admin
team cannot be banned, and a banned team cannot become an admin team. Revoked
keys, bans, and changes to a team's admin status take effect within a minute,
the lifetime of key lookups cached by nodes. A banned team's requests return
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

Per-team limits cap each sandbox at creation: `maxVcpu`, `maxRamMb`, and
`maxLengthHours` (the requested timeout). A launch that exceeds a limit is
rejected with `400 Bad Request`. So is a template build that asks for more
vCPUs or memory than the limits allow, and a fork of a sandbox that has more.
Later requests that set a sandbox's timeout (connect, refresh, set timeout,
resume, and fork) are capped at `maxLengthHours` instead of rejected; a fork
that sets no timeout gives its children the source's, capped the same way.
Unset limits do not apply.

```bash
aenv admin team limits <team-id> --max-vcpu 8 --max-ram-mb 16384 --max-length-hours 24
aenv admin team limits <team-id> --max-vcpu 4    # the other limits keep their value
aenv admin team limits <team-id> --clear         # remove every limit
```

`PUT /unstable/management/projects/{projectID}/limits` reconciles all three
enforced limits (`max_vcpu`, `max_ram_mb`, and `max_sandbox_length_hours`);
passing `0` clears that limit, and `GET /unstable/teams/{teamID}/limits`
reports unset or unimplemented limits as `0`.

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
