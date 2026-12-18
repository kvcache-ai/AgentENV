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

- calls the operator routes `/nodes*` and `/admin/*`, which reject ordinary
  team keys with `403 Forbidden`;
- is accepted in `X-Admin-Token` as well as `X-API-Key`;
- acts as another team when the request carries that team's ID in `X-Team-ID`.
  Ordinary team keys ignore `X-Team-ID`.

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
