# Teams

One AgentENV deployment can serve several teams. Each team has its own API
keys and sees only its own sandboxes, templates, snapshots, volumes, image tags,
and builds. Another team's resource is indistinguishable from a missing one:
requests for it return `404 Not Found`.

## The Admin Team and Key

Every deployment has a built-in `admin` team. The deployment's existing API key
(see [API Authentication](./authentication/api-authentication.md)) is the admin
key: it acts as the `admin` team, so a single-team deployment keeps working
unchanged after an upgrade, and resources created before teams existed belong to
`admin`.

The admin key also:

- calls the operator routes `/nodes*` and `/admin/*`, which reject ordinary
  team keys with `403 Forbidden`;
- is accepted in `X-Admin-Token` as well as `X-API-Key`;
- acts as another team when the request carries that team's ID in `X-Team-ID`.
  Ordinary team keys ignore `X-Team-ID`.

A team can be made an **admin team**. Its API keys then have the admin key's
rights above, except that `X-Admin-Token` accepts only the admin key. The
built-in `admin` team is an admin team.

## Manage Teams and Keys

Team management requires the admin key or a key of an admin team. With the CLI:

```bash
aenv team create research --name "Research"
aenv team list
aenv api-key create <team-id> ci          # prints the key once
aenv api-key list <team-id>
aenv api-key delete <team-id> <key-id>
aenv team ban <team-id> --reason "billing"
aenv team unban <team-id>
aenv team promote <team-id>               # make it an admin team
aenv team demote <team-id>
```

Team IDs are integers assigned when a team is created; `admin` is team `1`.

The same operations are available over HTTP:

| Method and path | Purpose |
| --- | --- |
| `GET`/`POST /admin/teams` | List or create teams (`{"slug", "name"}`) |
| `GET`/`PATCH /admin/teams/{teamID}` | Inspect, or change `{"name", "isBanned", "blockedReason", "isAdmin"}` |
| `GET`/`POST /admin/teams/{teamID}/api-keys` | List or create keys (`{"name"}`) |
| `DELETE /admin/teams/{teamID}/api-keys/{keyID}` | Revoke a key |
| `GET`/`PUT /admin/teams/{teamID}/limits` | Read or replace per-sandbox limits |

A team's slug is permanent; it namespaces the team's template names. An admin
team cannot be banned, and a banned team cannot become an admin team. Revoked
keys, bans, and changes to a team's admin status take effect within a minute,
the lifetime of key lookups cached by nodes and the gateway. A banned team's
requests return `403 Forbidden`.

AgentENV stores only a SHA-256 hash of each key, in the same format as E2B, and
shows the raw key only in the response that creates it.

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

Image tags (`aenv pull --image`, imageOnly builds, and images that cold starts
publish automatically) also belong to a team. A team can use an image by digest
only if it published that image itself, and the digest stays usable after the
team's tags move to newer images. Image and layer content is still stored once
and shared across teams.

## Limits

Per-team limits cap each sandbox at creation: `maxVcpu`, `maxRamMb`, and
`maxLengthHours` (the requested timeout). A launch that exceeds a limit is
rejected with `400 Bad Request`. Later requests that set a sandbox's timeout
(connect, refresh, set timeout, resume, and fork) are capped at
`maxLengthHours` instead of rejected. Unset limits do not apply.

```bash
aenv team limits <team-id> --max-vcpu 8 --max-ram-mb 16384 --max-length-hours 24
```

## Multi-Node Deployments

Runtime nodes enforce ownership themselves; the gateway additionally rejects
unknown or banned team keys before scheduling. For the gateway to accept team
keys, give it the shared metadata catalog in `AENV_DATABASE_URL`: the PostgreSQL
URL, or the `http://` address of `server metadata serve`. Without it, the gateway
accepts only the admin key. The Docker Compose and Kubernetes manifests set this.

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
