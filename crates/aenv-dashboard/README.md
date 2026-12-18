# AENV dashboard

Open `/dashboard/` on your AENV node. The node serves the app on its API
listener. Enter your AENV API key to connect. The key stays in memory by
default. **Remember on this browser** saves it in localStorage for this
origin, where scripts running on the same origin can read it. Use this
option only on trusted devices. **Sign out** clears the stored key.
For remote access, use HTTPS on a dedicated host, preserve the Host header
and forward WebSocket upgrades for `/dashboard/rpc`.

The browser saves the selected theme for the current origin. The terminal
keeps its dark background and ANSI colors in both themes.

## Building the browser dashboard

The GPUI frontend builds to WebAssembly in a separate Cargo workspace.
Install DejaVu fonts (`fonts-dejavu-core` on Ubuntu) and run these commands
from the repository root.

```sh
rustup toolchain install 1.100.0 --profile minimal --component rustfmt,clippy
rustup target add --toolchain 1.100.0 wasm32-unknown-unknown
make -C crates/aenv-dashboard bundle
make build-server
```

Commit the updated compressed assets in `crates/aenv-cli/src/dashboard/assets/`
with frontend changes. Ordinary node builds use the bundled files.

The build uses `wasm-bindgen` from your PATH when it matches `Cargo.lock`.
Otherwise Cargo installs the matching CLI under `crates/aenv-dashboard/target/tools`
and reuses it on subsequent builds. The first install and optimized web build
can take a few minutes. The build uses `gzip` to compress the browser assets.

The dashboard bundles [Inter](fonts/Inter-LICENSE.txt) for the interface. The web
build uses DejaVu Sans as a fallback and DejaVu Sans Mono for the terminal.
Set `AENV_FONT_DIR` if the DejaVu fonts are outside `/usr/share/fonts/truetype/dejavu`.

## Using the dashboard

![Sandboxes view with example data](sandboxes.png)

[Preview the white theme](sandboxes-light.png)

- In **Sandboxes**, search by name or ID, filter by state, or click a column
  heading to sort. The summary covers the entire loaded inventory. CPU and
  memory include only running sandboxes with samples. **Expires** shows the
  running timeout or the paused retention deadline. A dash means the value
  is unavailable. The active view refreshes every 15 seconds. A partial
  result warning means the counts omit unreachable nodes.
- **Sandboxes** shows disk usage alongside CPU and memory when space permits.
  When estimates are available, click **Reclaimable** to sort largest first.
  Open the sandbox overview for individual readings on narrow screens.
  At snapshot time, AENV estimates root disk space recoverable by TRIM from
  valid OverlayBD data minus used ext4 bytes, with a minimum of zero. Check
  each measurement's age. A dash means the current runtime has no sample.
  This estimate excludes attached volumes and does not guarantee host disk savings.
- Click a sandbox row, press Enter on the selected sandbox or choose
  **Open workspace** from **…**. **Back** or Esc returns to the filtered
  inventory. Click the ID to copy it, or **Shell** for direct terminal access.
- Select checkboxes to pause, resume, snapshot or delete in bulk. Shift-click
  another checkbox to select a range. The header checkbox selects all matching
  rows, including those outside the viewport. Review the IDs before confirming.
  Actions run one at a time. **Retry failed** asks you to confirm just the
  failed requests.
- Click the pencil beside a sandbox name, or select a row and
  press **F2**. **Enter** saves the display name, **Escape** cancels, and
  **Reset** restores the original name. The workspace and terminal tabs use
  the new name. Search accepts either name or the original ID.
  Names are local to the browser profile (local storage)
  and scoped to the endpoint. Everyone using that profile can see them.
  Templates always show the names returned by AENV.
- Click **Launch** on a template or distributed snapshot to start a sandbox
  immediately with a five-minute timeout. Local snapshots need promotion first.
  On **Sandboxes**, the launch button names the template it will use. It prefers
  `base`, otherwise the first available template alphabetically, and remembers
  the last template launched by ID during this session.
- Choose **Customize…**, press **N**, or use **Launch with options…** in a
  source's row menu to change the timeout, mount a volume, or open a terminal
  after creation. If no template is available, **New sandbox** opens the picker.
- **Shell** opens a maximized terminal with a tab for each sandbox. Connecting can resume a paused
  sandbox. Select a tab to switch sessions, drag the top edge to resize, or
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
  sent to the guest. Closing the last tab returns to the dashboard.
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

Choose **Cluster → AENV logs** to read the node's system journal for
`aenv.service`, `agentenv-gateway.service` and `agentenv-scheduler.service`.
Anyone with a valid node API key can read these entries. The node runs
`journalctl` with its service permissions. Each refresh reads up to
200 entries and 2 MiB. Both log views support searching, filtering by level and pausing updates.
Drag over a message or field and press Ctrl+C or Cmd+C to copy it.

## Cluster overview

Select **Cluster → Overview** to inspect nodes, view sandbox counts and
adjust timeouts for running sandboxes with five minutes or less remaining.
The overview flags nodes outside the ready state, incomplete capacity data,
and utilization or active allocations of at least 90%. Select **Inspect**
or a capacity row for CPU, memory, paused reservations and disk usage.

The dashboard samples nodes even while other pages are open. Charts weight
CPU by cores and memory and disk by bytes on ready and draining nodes.
Creation failure rates use counter changes between consecutive readings
from the same node instance. An empty interval has no rate. Action latency
measures requests made by this dashboard, including transport and polling
time. These statistics cover up to 15 minutes in the current session.

![Cluster overview with simulated alerts](cluster.png)

## Shortcuts and tests

With the list focused, press `/` to search, `N` to create a sandbox, or
`R` to refresh. Use the arrow keys to move between rows, `Enter` for details,
`Space` to toggle selection, and `T` to open a shell. `Esc` closes the active
panel or clears the selection and search. The sidebar includes a shortcut
reference. Input fields and the shell take precedence over list shortcuts.

Run `make -C crates/aenv-dashboard test` for the dashboard tests, formatting
check and Clippy. The tests use a loopback fixture. Run `cargo test -p aenv-cli --features dashboard`
separately for the CLI and shared client.
