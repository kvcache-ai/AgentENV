# AENV dashboard

Open `/dashboard/` on your AENV node or cluster gateway. The gateway forwards
`/dashboard` requests to an active node, which serves the app and enforces
dashboard sign-in. Enter your AENV API key to connect. The key stays in memory
by default. **Remember on this browser** saves it in localStorage for this
origin, where scripts running on the same origin can read it. Use this
option only on trusted devices. **Sign out** clears the stored key.
For remote access, use HTTPS on a dedicated host, preserve the Host header
and forward WebSocket upgrades for `/dashboard/rpc`.

## Teams and access

Sign in with a team API key to see that team's sandboxes, templates,
snapshots and volumes. The sidebar shows the active team. The deployment
admin key starts in the built-in `admin` team. Administrators can use
**Cluster → Teams** to search by team ID, name or contact email.

- Choose **Manage** to open a team's profile. The active workspace stays
  visible while you inspect another team. **Switch workspace** closes open
  terminals and resets selections and charts. You keep your admin rights.
  Reloading returns you to the team that owns the sign-in key.
- Choose **Create team** to set a permanent slug, name and optional contact.
  Click the team name to rename it in place. **Edit details** also makes the contact email editable.
  **Enter** saves changes and **Escape** cancels, including for quota edits.
- Choose **Edit quotas** to change per-sandbox vCPU, RAM and lifetime limits.
  Set a value to zero for unlimited use. Only changed fields are sent.
- Under **API keys**, choose **Create key** and copy the new key before
  choosing **Done**. The table shows masked values. Choose **Revoke** and
  confirm to retire a key.
- Under **Cluster access**, choose **Manage access** to grant or remove
  administrator rights for every key belonging to that team.

The node checks the caller's permissions for each dashboard request and each
new terminal connection. Only administrators see the cluster pages, including
service logs. Team key changes can take up to a minute to reach nodes.
See [Teams](../../docs/src/concepts/teams.md) for ownership and limit rules.

![Managing team details, sandbox quotas and API keys](teams.png)

## Multi-node deployments

In Docker Compose and Kubernetes, the gateway forwards the dashboard to
an active node. Each node uses `AENV_DASHBOARD_GATEWAY_URL` to send dashboard
API calls and terminal streams back through the gateway. The scheduler places
new sandboxes on eligible nodes and routes terminal and file access to the
owner. Inventory and exact ID lookup cover the active team across the cluster.
Each page requests at most the page size from each node.

For a custom cluster, set `AENV_DASHBOARD_GATEWAY_URL` on every runtime node
to the trusted HTTP(S) origin of the gateway, such as `http://gateway:8080`.
This endpoint receives team credentials. Leave it unset for a standalone node.
Open the dashboard through the gateway and forward `/nodes` under the same
deployment prefix for the administrator's cluster overview.

Admins can select a different log source without changing the workspace.
The proxy must preserve the `log_node` query and `X-Agentenv-Node-Id`
response header for log selection.

The browser saves the selected theme for the current origin. The terminal
keeps its dark background and ANSI colors in both themes.

## Building the browser dashboard

[Docker Compose](../../docs/src/deployment/docker-compose.md) builds the dashboard
inside Docker as part of `make deploy-up`. Open `http://127.0.0.1:8000/dashboard/`
after startup. Release binaries and published images also include the dashboard.
Local `cargo build`, `make build-server` and standalone Docker builds omit it by default.

To build a local server with the dashboard, install Native Shell 0.10.0 with
its matching web runtime, Node.js 22 and npm. Run the following from the
repository root. Set `NSH=/path/to/nsh` if needed.

```sh
make build-server-dashboard
```

This rebuilds the frontend before compiling the node with the `dashboard`
Cargo feature. Run it again after frontend edits. For a standalone Docker build, pass
`--build-arg AENV_SERVER_SOURCE=server-with-dashboard --build-arg AENV_SERVER_FEATURES=dashboard`
to build and embed the frontend inside Docker.

The [dashboard workflow](../../.github/workflows/dashboard.yml) downloads
and verifies the pinned Linux x86-64 NSH tools, builds the frontend and
runs the Chromium tests. The [release workflow](../../.github/workflows/release.yml)
uses the same `dashboard-web` artifact for both server architectures and the
KVM and PVM images. The artifact contains two generated files under
`crates/dashboard-server/src/assets/`. Git ignores both files.

- `web.bin` contains individually gzipped resources.
- `web.json` maps filenames to MIME types and byte ranges in `web.bin`.

For a browser preview, run `make -C crates/aenv-dashboard web` followed by
`node crates/aenv-dashboard/tests/fixture.js` and connect with the key
`fixture`. The preview uses a simulated inventory. The PTY needs a node or
the automated WebSocket fixture.

The browser loads [Inter](fonts/Inter-LICENSE.txt), the [NSH runtime](NSH-LICENSE.txt)
and xterm.js from the node. xterm.js and its fit addon load on the first
shell connection. The package includes their MIT licenses.

## Using the dashboard

![Sandboxes view with example data](sandboxes.png)

[Preview the white theme](sandboxes-light.png)

- **Sandboxes** opens the newest 100 sandboxes. Choose 25, 50 or 100 rows
  and use **Previous** and **Next**. State filters and newest/oldest ordering
  apply across pages. Changing these settings returns to the first page.
- Type a name or ID to filter the current page. Choose **Open ID** to look up
  an exact sandbox ID anywhere in the active team's inventory.
  **Back** returns to the same page. The workspace refreshes by ID, so a
  sandbox stays open when new launches move it to another page.
- The four summary cards and column sorting cover the current page. CPU and
  memory include running sandboxes with samples. The separate running count
  beside the title covers the active team across the configured deployment when available.
  A partial result warning means some nodes could not be reached.
- The inventory refreshes every 30 seconds. Metrics refresh every 10 seconds
  for running sandboxes on that page. Background tabs suspend polling.
  **Expires** shows the running timeout or paused retention deadline.
  A dash means the value is unavailable.
- **Sandboxes** shows disk usage alongside CPU and memory when space permits.
  Click **Disk used** to sort by usage. Open the sandbox overview for
  individual readings on narrow screens.
- Click a sandbox row, press Enter on the selected sandbox or choose
  **Open workspace** from **…**. **Back** or Esc returns to the filtered
  inventory. Click the ID to copy it, or **Shell** for direct terminal access.
- Use **Pause** or **Snapshot** beside **Shell** on a running sandbox or in its
  workspace. **Snapshot** opens an inline field for an optional name.
  Press **Enter** to create or **Escape** to cancel. Paused sandboxes show
  **Resume**, which starts a five-minute timeout.
- Select checkboxes to pause, resume, snapshot or delete in bulk. Shift-click
  another checkbox to select a range. The header checkbox selects all matching
  rows on the current page. Changing pages clears the selection. Review the IDs before confirming.
  Actions run one at a time. **Retry failed** asks you to confirm just the
  failed requests.
- Click the pencil beside a sandbox name, or select a row and
  press **F2**. **Enter** saves the display name, **Escape** cancels, and
  **Reset** restores the original name. The workspace and terminal tabs use
  the new name. Search accepts either name or the original ID.
  Names are local to the browser profile (local storage)
  and scoped to the endpoint and team ID. Everyone using that profile can see them.
  Templates always show the names returned by AENV.
- Click **Launch** on a template or distributed snapshot to start a sandbox
  immediately with a five-minute timeout. Local snapshots need promotion first.
  On **Sandboxes**, the launch button names the template it will use. It prefers
  a template named `base` (including `team-slug/base`), otherwise the first available template alphabetically, and remembers
  the last template launched by ID during this session. Hover over **Launch**
  to check the source and timeout. When creation succeeds, the confirmation
  shows the sandbox ID and **Open workspace** once the sandbox is listed.
- Choose **Customize…**, press **N**, or use **Launch with options…** in a
  source's row menu to change the timeout, mount a volume, or open a terminal
  after creation. If no template is available, **New sandbox** opens the picker.
- **Shell** opens a maximized terminal with a tab for each running sandbox.
  Select a tab to switch sessions, drag the top edge to resize, or
  collapse the panel to keep the shells connected while you use the table.
  Drag to select text, double-click a word or triple-click a line. For keyboard
  selection, hold Shift and use the arrow keys, Home or End. Copy with
  Ctrl+Shift+C and paste with Ctrl+Shift+V or Ctrl+V. On macOS use Cmd+C
  and Cmd+V. Ctrl+C copies selected text or interrupts the running command
  when the selection is empty. Paste goes directly to the focused shell,
  including over HTTP. Use **−** and **+** to change the font size (10–30 px)
  or click the size to reset it to 15 px. Press Tab for shell completion and Shift+Tab for reverse completion
  when supported by the guest shell. With the terminal focused, use
  Ctrl+=, Ctrl+− and Ctrl+0 to zoom in, zoom out and reset.
  **Dock** restores the dashboard view and **Maximize** fills the window. Press
  Ctrl+Shift+Enter in the shell to switch between these layouts. Esc is
  sent to the guest. Exiting the shell closes its tab. Closing the last tab
  returns to the dashboard. If the connection drops, choose **Reconnect**.
  Shell output supports ANSI colors, the xterm 256-color palette and RGB
  foregrounds and backgrounds. Scroll up for up to 1,000 lines of history.
  Typing returns to live output.
  Close a tab to disconnect that client. **Reconnect** opens a fresh shell.
  **Copy CLI command** copies the command for a standalone terminal.
- **Files** browses the active guest from `/`. Select a directory to open it,
  or a regular UTF-8 text file up to 64 KiB to preview it. Use the up arrow
  for the parent directory. The browser is read-only and skips links and
  special files. Each tab keeps its own file view.
- Use **Templates** to build from an OCI image and check build status.
  **Snapshots** supports promotion of local snapshots. **Volumes** supports
  creation and mounting at an absolute path when launching a sandbox.
  **Nodes** shows health, load and sandbox counts. Available actions depend
  on the configured server and its routing support.

![Embedded terminal with sample color output](terminal.png)

## Sandbox workspace

The overview charts show CPU, memory and disk utilization over 15 minutes.
AENV supplies retained node-local samples when available. The dashboard
also collects current readings every 15 seconds. Missing readings and gaps
longer than 45 seconds break the line. A dash means data is unavailable.

Open a running sandbox and choose **Logs** to inspect the latest 200 entries
from AENV, newest first. Timestamps are in UTC. Filter by level or search
messages and structured fields within those entries. The view refreshes
every 15 seconds. **Pause updates** holds the current view while the sandbox
continues running. **Resume updates** fetches the latest entries immediately.

**Events** shows state changes and actions observed in this session. The
dashboard keeps up to 512 recent events across sandboxes. **Processes**
lists PIDs and commands managed by envd, excluding arguments and environment
variables. **Network** shows the reported domain, internet access and egress
rules. **Files** opens the guest's shell and read-only file browser.

![Sandbox workspace with simulated metrics](workspace.png)

## AENV service logs

Choose **Cluster → AENV logs** to read one node at a time. **Node / pod**
selects the source, and **All services** filters the returned entries by
service. The source label shows the reporting node and the service name.
In the bundled Kubernetes DaemonSet, the pod name is the node ID.
The dashboard does not collect other pods' stdout automatically.

The bundled Docker Compose deployment mirrors gateway and scheduler events
to separate rotating JSON files. Both nodes mount the same files read-only.
Selecting another node changes the node stream. The two control plane
streams are shared across nodes. The 200-entry window shares space across
services so a burst of node events keeps quieter services visible.

The node captures its own tracing events in a bounded in-memory buffer
(200 entries and 2 MiB),
so the view works in systemd, Docker and Kubernetes without host journal
access. To include other services, set `AENV_SERVICE_LOG_FILES` to
comma-separated `name=/path/to/file` entries and mount those files into the
node container or pod, for example
`gateway=/var/log/agentenv/gateway.log,scheduler=/var/log/agentenv/scheduler.log`.
The node reads the last 2 MiB across those files and accepts JSON lines
(tracing or zap) and plain-text lines. Only administrators can read these entries. Both log views support searching, filtering by level and
pausing updates. Drag over a message or field and press Ctrl+C or Cmd+C to
copy it.

## Cluster overview

Select **Cluster → Overview** to inspect nodes, view sandbox counts and
adjust timeouts for running sandboxes with five minutes or less remaining.
Running and paused totals include every team on ready and draining nodes,
independent of the selected team, page or filter. The card shows coverage when
some nodes cannot report both counts. Opening a node directly shows that node
only. Expiry warnings and timeout actions cover the active team's current page.
The overview flags nodes outside the ready state, incomplete capacity data,
and utilization or active allocations of at least 90%. Select **Inspect**
or a capacity row for CPU, memory, paused reservations and disk usage.

**Nodes** shows sortable CPU, memory, disk, running and paused columns.
Select a row for 15-minute utilization and sandbox charts, per-mount usage
and **View logs**. The browser samples every 15 seconds while Overview,
Nodes or unpaused AENV logs is open. History starts with the first sample
and resets when a node restarts. Missing readings leave gaps.

Cluster charts weight CPU by cores and memory and disk by bytes on ready
and draining nodes.
Creation failure rates use counter changes between consecutive readings
from the same node instance. An empty interval has no rate. Action latency
measures requests made by this dashboard, including transport
time. These statistics cover up to 15 minutes in the current session.

![Cluster overview with simulated alerts](cluster.png)

## Shortcuts and tests

With the list focused, press `/` to search, `N` to create a sandbox, or
`R` to refresh. Use the arrow keys to move between rows, `Enter` for details,
`Space` to toggle selection, and `T` to open a shell. `Esc` closes the active
panel or clears the selection and search. The sidebar includes a shortcut
reference. Input fields and the shell take precedence over list shortcuts.

`make clippy` builds missing assets because it checks all features. For
direct Cargo commands with all features enabled, run the bundle step first.
Set `CHROMIUM_PATH` to a Chromium executable or install Chromium with
Playwright as shown below.

```sh
make -C crates/aenv-dashboard bundle
crates/aenv-dashboard/node_modules/.bin/playwright install --with-deps --only-shell chromium
node --test crates/aenv-dashboard/tests/*.cjs
cargo test --locked -p aenv-dashboard-server --features embed
cargo test --locked -p agentenv --features dashboard --lib dashboard_preserves_node_and_guest_routes
```

`make -C crates/aenv-dashboard test` rebuilds the bundle and runs the browser
tests against loopback fixtures and the embedded assets. Backend tests can
run without a frontend build using `cargo test -p aenv-dashboard-server`.
