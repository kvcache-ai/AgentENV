import { Teams, resetTeams, cancelTeamEdit, teamDialog } from "./teams"
import { Menu, MenuItem } from "nsh/base"
import { View, Text, windowSize, Image, List, Scroll, signal, computed } from "nsh"
import {
  Bar,
  GuestEditor,
  SnapshotEditor,
  Field,
  Search,
  SandboxMenu,
  Launch,
  SandboxActions,
  Button,
  Icon,
  Label,
  box,
  c,
  row,
} from "./ui"
import type { Tone } from "./ui"
import * as m from "./inventory"
import {
  page,
  tab,
  guestID,
  selectedGuest as guest,
  openPage,
  nodes,
  output,
  detail,
  bytes,
  level,
  logQuery,
  paused,
} from "./inventory"
import * as monitor from "./monitor"
import { cluster, time, percentage } from "./monitor"
import type { Row, History } from "./monitor"

type Controls = {
  show: (title: string, id?: string) => void
  copy: (id: string) => unknown
  customize: (id: string, snapshot: boolean, mount?: string) => void
}
const pct = (v?: number) => (v == null ? "—" : Math.round(v) + "%")
const usage = (a?: number, b?: number) => bytes(a) + " / " + bytes(b)
const text = (v: any): string =>
  v == null
    ? "—"
    : Array.isArray(v)
      ? v.map(text).join(", ")
      : typeof v === "object"
        ? JSON.stringify(v)
        : String(v)
function stamp(v: string) {
  const t = Date.parse(v)
  if (!v) return "—"
  return Number.isFinite(t) ? new Date(t).toISOString().slice(5, 23).replace("T", " ") + " UTC" : text(v)
}
function Note(p: { value: string; tone?: Tone }) {
  return <Text style={{ fontFamily: "Inter", fontSize: 13, color: c(p.tone || "dim") }}>{p.value}</Text>
}
function Facts(p: { data: Row }) {
  return (
    <View selectable class="gap-3 p-4" style={box()}>
      {Object.entries(p.data).map(([k, v]) => (
        <View class="flex-row gap-4">
          <View class="w-[166px]">
            <Label value={k} color="dim" />
          </View>
          <View class="flex-1">
            <Note value={text(v)} tone="text" />
          </View>
        </View>
      ))}
    </View>
  )
}
function chart(h: History | undefined, index: number, color: string, ceiling = 100, second?: string) {
  monitor.revision()
  const end = time(),
    start = end - monitor.windowSeconds
  const samples = [...(h ?? [])].sort(([a], [b]) => a - b)
  const line = (column: number, stroke: string) => {
    const xy = (x: number, y: number) => Math.round(x * 100) / 100 + " " + Math.round(y * 100) / 100
    let path = ""
    const points: { at: number; x: number; y: number }[] = []
    function flush() {
      if (!points.length) return
      const first = points[0]
      path += `M${xy(first.x, first.y)}`
      // A zero-length stroke with round caps keeps an isolated reading visible.
      if (points.length === 1) path += "h0"
      let tangent = 0
      for (let i = 1; i < points.length; i++) {
        const a = points[i - 1],
          b = points[i],
          next = points[i + 1]
        const dx = (b.x - a.x) / 3
        const slope = (b.y - a.y) / (b.x - a.x)
        const after = next ? (next.y - b.y) / (next.x - b.x) : slope
        // Use a shared tangent at each sample. Flatten peaks and bound both
        // control points to the measured range even with uneven timestamps.
        const nextTangent = slope * after > 0 ? (2 * slope * after) / (slope + after) : 0
        if (i === 1) tangent = slope
        path += `C${xy(a.x + dx, a.y + dx * tangent)} ${xy(b.x - dx, b.y - dx * nextTangent)} ${xy(b.x, b.y)}`
        tangent = nextTangent
      }
      points.length = 0
    }
    for (const [at, sample] of samples) {
      if (at < start || at > end) continue
      const v = sample[column]
      if (v == null || !Number.isFinite(v)) {
        flush()
        continue
      }
      if (points.length && at - points[points.length - 1].at > 45) flush()
      points.push({
        at,
        x: ((at - start) * 296) / monitor.windowSeconds + 2,
        y: 77 - Math.min(1, Math.max(v, 0) / ceiling) * 74,
      })
    }
    flush()
    return `<path d="${path}" fill="none" stroke="${stroke}" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" vector-effect="non-scaling-stroke"/>`
  }
  return (
    "data:image/svg+xml," +
    encodeURIComponent(
      '<svg xmlns="http://www.w3.org/2000/svg" width="300" height="80" viewBox="0 0 300 80" preserveAspectRatio="none"><path d="M0 3H300 M0 40H300 M0 77H300" stroke="' +
        c("line") +
        '"/>' +
        line(index, color) +
        (second ? line(index + 1, second) : "") +
        "</svg>",
    )
  )
}
const charts = [
  ["CPU", "cpu", "blue"],
  ["Memory", "memory", "lilac"],
  ["Disk", "disk", "green"],
] as const
function Charts(p: { cluster?: boolean; node?: Row }) {
  const summary = () => p.node?.readings ?? cluster()
  const history = () =>
    p.node
      ? monitor.nodeHistory.get(p.node.id)
      : p.cluster
        ? monitor.clusterHistory
        : monitor.series.get(guestID())
  const metric = () => guest()?.metrics
  const stats = () => (p.cluster || p.node ? summary().values : monitor.readings(metric()))
  const info = () =>
    p.cluster || p.node
      ? [
          summary().capacity[0] + " cores",
          usage(summary().usage[1], summary().capacity[1]),
          usage(summary().usage[2], summary().capacity[2]),
        ]
      : [
          text(guest()?.cpuCount) + " vCPUs",
          usage(metric()?.memUsed, metric()?.memTotal),
          usage(metric()?.diskUsed, metric()?.diskTotal),
        ]
  return (
    <View class="flex-row gap-3">
      {charts.map(([label, icon, tone], i) => (
        <View class="flex-1 p-4 gap-2" style={box()}>
          <View class={row + "gap-2"}>
            <Icon name={icon} tone={tone} />
            <Label value={label} bold flex />
            <Label value={pct(stats()[i])} color={tone} bold size={18} />
          </View>
          <Label color="dim" value={stats()[i] == null ? "No data" : info()[i]} />
          <Image
            style={{ width: "100%", height: 80, objectFit: "fill" }}
            fadeDuration={0}
            src={chart(history(), i, c(tone))}
          />
          <View class={row}>
            <Label color="dim" size={12} value="15 min ago" flex />
            <Label color="dim" size={12} value="Now" />
          </View>
        </View>
      ))}
    </View>
  )
}
function SandboxTrends(p: { node: Row }) {
  const history = () => monitor.nodeHistory.get(p.node.id)
  const ceiling = () => {
    monitor.revision()
    return Math.max(
      1,
      ...Array.from(history()?.values() ?? [], (point) => Math.max(point[3] ?? 0, point[4] ?? 0)),
    )
  }
  return (
    <View class="p-4 gap-2" style={box()}>
      <View class={row + "gap-4"}>
        <Label value="Sandboxes" bold flex />
        <Label value={text(p.node.sandboxCount) + " running"} color="blue" bold />
        <Label value={text(p.node.sandboxPausedCount) + " paused"} color="amber" bold />
      </View>
      <Image
        style={{ width: "100%", height: 80, objectFit: "fill" }}
        fadeDuration={0}
        src={chart(history(), 3, c("blue"), ceiling(), c("amber"))}
      />
      <View class={row}>
        <Label value="15 min ago" color="dim" size={12} flex />
        <Label value={"Scale 0–" + ceiling()} color="dim" size={12} />
        <View class="flex-1 items-end">
          <Label value="Now" color="dim" size={12} />
        </View>
      </View>
    </View>
  )
}
let search: any, list: any
function logTime(value: string) {
  if (!value) return "—"
  const ms = Date.parse(value)
  if (!Number.isFinite(ms)) return value
  // Date only stores milliseconds. Keep the original fractional seconds.
  const fraction = value.match(/\.\d+/)?.[0] || ""
  return new Date(ms).toISOString().slice(0, 19) + fraction + "Z"
}
function logLine(r: Row) {
  const { service, target, ...fields } = r.fields ?? {}
  const severity = String(r.level || "info").toUpperCase()
  const tone: Tone =
    severity === "ERROR" ? "red" : severity === "WARN" ? "amber" : severity === "INFO" ? "green" : "blue"
  const label = r.container
    ? "[" + r.container + "] "
    : service && service !== "node" && service !== target
      ? "[" + service + "] "
      : ""
  const source = label + (target ? target + ": " : "")
  const details = Object.entries(fields)
    .map(([k, v]) => " " + k + "=" + text(v))
    .join("")
  const message = text(r.message)
  const timestamp = logTime(r.timestamp)
  const search = [
    timestamp,
    severity,
    source + message + details,
    service && "service=" + service,
    target && "target=" + target,
  ]
    .join(" ")
    .toLowerCase()
  return {
    timestamp,
    severity,
    tone,
    source,
    message,
    details,
    search,
    at: Date.parse(r.timestamp),
  }
}
const logLines = computed(() =>
  output()
    .map(logLine)
    .sort((a, b) => b.at - a.at),
)
const logs = computed(() => {
  const query = logQuery().trim().toLowerCase()
  const filter = level().toUpperCase()
  return logLines().filter((r) => (filter === "ALL" || filter === r.severity) && r.search.includes(query))
})
function LogFilter(p: { label: string; value: string; options: string[]; select: (v: string) => void }) {
  return (
    <Menu
      presentation="popover"
      align="start"
      popupStyle={{ ...box(), padding: 5, width: 285, maxHeight: 320 }}
      trigger={
        <View
          accessibilityLabel={p.label}
          class={row + "px-3 gap-2 h-[34px]"}
          style={{ ...box(), cursor: "pointer", maxWidth: 300 }}
        >
          <Label value={p.value || p.label} />
          <Icon name="fold" />
        </View>
      }
    >
      {p.options.map((v) => (
        <MenuItem
          accessibilityLabel={v || p.label}
          onSelect={() => p.select(v)}
          class={row + "gap-2 px-3 h-[34px] rounded-md"}
          hoverStyle={{ backgroundColor: c("hover") }}
          focusStyle={{ backgroundColor: c("active") }}
        >
          <Label value={v || p.label} flex color={p.value === v ? "accent" : "text"} />
          {p.value === v && <Icon name="check" tone="accent" />}
        </MenuItem>
      ))}
    </Menu>
  )
}
function Logs() {
  return (
    <View class="flex-1 gap-3">
      <View class={row + "gap-2"}>
        <Search
          state={logQuery}
          placeholder="Search messages and fields"
          focus={(ref) => (search = ref)}
          fill
        />
        {["All", "Debug", "Info", "Warn", "Error"].map((name) => (
          <Button small title={name} primary={name === level()} act={() => level.set(name)} />
        ))}
        <Button
          title={paused() ? "Resume updates" : "Pause updates"}
          icon={paused() ? "play" : "pause"}
          act={() => {
            paused.set(!paused())
            if (!paused()) void m.loadContent()
          }}
        />
      </View>
      <View class="flex-1 overflow-hidden" style={box()}>
        <List
          class="flex-1"
          each={logs()}
          estimatedItemSize={36}
          empty={
            <View class="p-4">
              <Label color="dim" value={m.outputLoading() ? "Loading…" : "No matching log entries"} />
            </View>
          }
        >
          {(item) => (
            <View selectable class="px-3 py-1 border-b" style={{ borderColor: c("line") }}>
              <Text style={{ fontFamily: "monospace", fontSize: 13, lineHeight: 20, color: c("text") }}>
                <Text style={{ color: c("dim") }}>{item().timestamp + " "}</Text>
                <Text style={{ color: c(item().tone), fontWeight: "bold" }}>
                  {item().severity.padStart(5) + " "}
                </Text>
                <Text style={{ color: c("lilac") }}>{item().source}</Text>
                {item().message}
                <Text style={{ color: c("dim") }}>{item().details}</Text>
              </Text>
            </View>
          )}
        </List>
      </View>
      <Label
        value={logs().length + (logs().length === 1 ? " entry" : " entries") + " · Newest first"}
        color="dim"
      />
    </View>
  )
}
function Events() {
  const entries = () => monitor.events().filter((e) => e.id === guestID())
  return (
    <View class="gap-3 p-4" style={box()}>
      <Label bold value="Session events" size={15} />
      {entries()
        .slice(0, tab() === "Overview" ? 5 : 512)
        .map((e) => (
          <View class={row + "gap-4"}>
            <Label value={new Date(e.at * 1000).toISOString().slice(11, 19) + " UTC"} color="dim" />
            <Label value={e.description} />
          </View>
        ))}
    </View>
  )
}
function Workspace(p: { controls: Controls }) {
  const id = guestID
  const running = () => guest()?.state === "running"
  const net = () => output()[0] || {}
  return (
    <View class="flex-1 gap-4">
      <View class={row + "gap-2"}>
        <Button title="Back" icon="back" plain act={() => openPage("Sandboxes")} />
        {m.editing() === id() ? (
          <GuestEditor workspace />
        ) : (
          <>
            <Label value={guest() ? m.display(guest()!) : id()} size={21} bold />
            <Button
              title="Rename locally"
              icon="pencil"
              plain
              only
              act={() => p.controls.show("Rename locally", id())}
            />
          </>
        )}
        <Label color={running() ? "green" : "amber"} value={text(guest()?.state)} />
        <View class="flex-1" />
        {m.snapshotID() === id() && <SnapshotEditor />}
        <SandboxActions
          id={id()}
          state={guest()?.state || ""}
          snapshot={() => p.controls.show("Create snapshot", id())}
        />
        <SandboxMenu workspace id={id()} state={guest()?.state || ""} show={p.controls.show} />
        <Button title="Files" icon="folder" disabled={!running()} act={() => openPage("Files", id())} />
        <Button
          primary
          title="Shell"
          icon="terminal"
          disabled={!running()}
          act={() => openPage("Shell", id())}
        />
      </View>
      <View class={row + "gap-2"}>
        {["Overview", "Processes", "Network", "Events", "Logs"].map((name) => (
          <Button title={name} primary={tab() === name} act={() => m.selectTab(name)} />
        ))}
        <View class="flex-1" />
        <Button plain title={id()} icon="copy" act={() => p.controls.copy(id())} />
      </View>
      {!!m.outputError() && <Note tone="amber" value={m.outputError()} />}
      {!running() && !["Events", "Overview"].includes(tab()) ? (
        <Note value="Resume this sandbox to inspect live data." />
      ) : tab() === "Logs" ? (
        <Logs />
      ) : (
        <Scroll class="flex-1">
          <View class="gap-4 pb-5">
            {tab() === "Overview" && (
              <>
                <Charts />
                <Facts
                  data={{
                    Template: guest()?.templateID,
                    Started: stamp(guest()?.startedAt || ""),
                    [running() ? "Timeout" : "Retention expires"]: stamp(
                      (running() ? guest()?.endAt : guest()?.expiresAt) || "",
                    ),
                    "Memory limit": text(guest()?.memoryMB) + " MiB",
                    "Disk size": text(guest()?.diskSizeMB) + " MiB",
                  }}
                />
              </>
            )}
            {(tab() === "Overview" || tab() === "Events") && <Events />}
            {tab() === "Network" && (
              <Facts
                data={{
                  Domain: net().domain,
                  "Internet access": net().allowInternetAccess,
                  "Allowed destinations": net().allowOut,
                  "Denied destinations": net().denyOut,
                }}
              />
            )}
            {tab() === "Processes" && (
              <View class="gap-3 p-4" style={box()}>
                {!output().length && (
                  <Label value={m.outputLoading() ? "Loading…" : "No processes reported"} />
                )}
                {output().map((r) => (
                  <View selectable class={row + "gap-3"}>
                    <Label color="green" value={"PID " + r.pid} />
                    <Note value={text(r.command)} tone="text" />
                  </View>
                ))}
              </View>
            )}
          </View>
        </Scroll>
      )}
    </View>
  )
}
function Cluster() {
  const stats = computed(() => monitor.activity())
  const inspect = (id: string) => {
    openPage("Nodes")
    detail.set(id)
  }
  return (
    <Scroll class="flex-1">
      <View class="gap-4 pb-6">
        <Label value="Cluster overview" size={24} bold />
        <View class="flex-row gap-3">
          {["Ready nodes", "Running / paused", "Creation failures", "Action latency"].map((title, i) => (
            <View class="flex-1 gap-2 p-4" style={box()}>
              <Label value={title} color="dim" />
              <Label
                size={20}
                bold
                value={
                  [
                    cluster().ready + " / " + nodes().length,
                    cluster().reporting && !m.nodeError()
                      ? cluster().running + " / " + cluster().paused
                      : "—",
                    pct(percentage(stats().fail, stats().ok + stats().fail)),
                    stats().ms == null ? "—" : stats().ms + " ms",
                  ][i]
                }
              />
              <Label
                color="dim"
                size={12}
                value={
                  [
                    "Reporting nodes",
                    m.nodeError()
                      ? "Counts unavailable"
                      : !cluster().reporting
                        ? "No reporting nodes"
                        : cluster().reporting === nodes().length
                          ? "All teams · all nodes"
                          : "All teams · " + cluster().reporting + " of " + nodes().length + " nodes",
                    stats().ok + stats().fail + " attempts",
                    stats().count + " actions · " + stats().failed + " failed",
                  ][i]
                }
              />
            </View>
          ))}
        </View>
        <Charts cluster />
        <View class="gap-2 p-4" style={box()}>
          <Label value="Needs attention" bold size={16} />
          {!cluster().alerts.length && <Note value="No active alerts" />}
          {!!cluster().alerts.length && <Label value="Cluster alerts" color="dim" />}
          {cluster().alerts.map((a) => (
            <View class={row + "gap-3"}>
              <Icon name="info" tone="red" />
              <Label value={a.id + " · " + a.title} flex />
              <Button small title="Inspect" act={() => inspect(a.id)} />
            </View>
          ))}
        </View>
        <View class="p-4 gap-3" style={box()}>
          <Label value="Node capacity" bold size={16} />
          {nodes().map((n) => (
            <View
              class={row + "gap-3 py-2"}
              role="button"
              accessibilityLabel={"Inspect " + n.id}
              onPress={() => inspect(n.id)}
              hoverStyle={{ backgroundColor: c("hover") }}
            >
              <Icon name="node" tone="blue" />
              <Label value={n.id} flex bold />
              <Label value={n.status} color={n.status === "ready" ? "green" : "amber"} />
              <Label value={text(n.metrics?.allocatedCPU) + " / " + text(n.metrics?.cpuCount) + " vCPUs"} />
              <Label value={usage(n.metrics?.allocatedMemoryBytes, n.metrics?.memoryTotalBytes)} />
              <Label value={text(n.sandboxCount) + " running"} color="dim" />
            </View>
          ))}
        </View>
      </View>
    </Scroll>
  )
}
const needle = signal(""),
  cursor = signal(""),
  order = signal({ column: -1, desc: false }),
  dialog = signal(""),
  dialogToken = signal(0),
  first = signal(""),
  second = signal(""),
  problem = signal("")
const id = (r: Row) => r.volumeID || r.snapshotID || r.templateID || r.id
const name = (r: Row) => (r.readings ? r.id : r.name || m.sourceName(r) || r.version || id(r))
const status = (r: Row) => r.status || r.buildStatus || r.snapshotType
function fields(r: Row) {
  const extra: Record<string, any[]> = {
    Templates: [r.cpuCount, r.memoryMB],
    Volumes: [r.mode, r.sizeMB],
    Nodes: [...(r.readings?.values ?? []), r.sandboxCount, r.sandboxPausedCount],
  }
  return [name(r), status(r), ...(extra[page()] ?? [])]
}
const rows = computed(() => {
  const { column, desc } = order()
  const items = (page() === "Nodes" ? nodes() : m.resources()).filter((r) =>
    [id(r), ...fields(r)].some((v) => text(v).toLowerCase().includes(needle().trim().toLowerCase())),
  )
  if (column >= 0)
    items.sort((a, b) => {
      const x = fields(a)[column],
        y = fields(b)[column]
      if (x == null || y == null) return Number(x == null) - Number(y == null)
      const nx = typeof x === "number" ? x : x === "" ? NaN : Number(x),
        ny = typeof y === "number" ? y : y === "" ? NaN : Number(y)
      const cmp =
        Number.isFinite(nx) && Number.isFinite(ny)
          ? nx - ny
          : String(x).localeCompare(String(y), undefined, { numeric: true })
      return (desc ? -1 : 1) * cmp
    })
  return items
})
const selected = () => rows().find((r) => id(r) === detail())
function create(title: string) {
  m.host.aenvFold()
  problem.set("")
  first.set("")
  second.set(title === "New volume" ? "65536" : "")
  dialogToken.set(dialogToken() + 1)
  dialog.set(title)
}
function closeDialog() {
  dialogToken.set(dialogToken() + 1)
  dialog.set("")
}
async function save() {
  if (m.busy()) return
  const title = dialog(),
    token = dialogToken(),
    value = first().trim(),
    other = second().trim(),
    key = detail()
  const request =
    title === "Delete"
      ? { Delete: [page(), key] }
      : title === "Promote"
        ? { Promote: key }
        : title === "Build template"
          ? { Build: [value, other] }
          : { Volume: [value, Number(other)] }
  if (title === "New volume" && (!Number.isSafeInteger(Number(other)) || Number(other) < 1)) {
    problem.set("Enter a positive size in MiB")
    return
  }
  m.busy.set(true)
  try {
    const reply = await m.mutate(request)
    m.report("success", reply.notice || title + " completed")
    if (token === dialogToken() && dialog() === title) {
      closeDialog()
      detail.set("")
    }
    await m.refresh()
  } catch (e) {
    if (token === dialogToken() && dialog() === title) problem.set(String(e))
  } finally {
    m.busy.set(false)
  }
}
function ResourceDialog() {
  const build = () => dialog() === "Build template"
  return (
    <View class="absolute inset-0 items-center justify-center" style={{ backgroundColor: "#08091199" }}>
      <View role="dialog" class="gap-3 p-5 w-[400px]" style={box()}>
        <Label bold size={18} value={dialog()} />
        {["Delete", "Promote"].includes(dialog()) ? (
          <Note
            value={(dialog() === "Delete" ? "Permanently delete " : "Promote ") + detail() + "?"}
            tone="text"
          />
        ) : (
          <>
            <Field title="Name" state={first} />
            <Field title={build() ? "OCI image" : "Size (MiB)"} state={second} />
          </>
        )}
        {!!problem() && <Note value={problem()} tone="red" />}
        <View class={row + "justify-end gap-2"}>
          <Button title="Cancel" act={closeDialog} />
          <Button primary disabled={m.busy()} title={m.busy() ? "Working…" : "Confirm"} act={save} />
        </View>
      </View>
    </View>
  )
}
function Details(p: { controls: Controls }) {
  const r = () => selected() || {}
  const metrics = () => r().metrics ?? {}
  return (
    <Scroll class="flex-1">
      <View class="gap-4">
        <View class={row + "gap-2"}>
          <Button title="Back" icon="back" plain act={() => detail.set("")} />
          <Label flex value={text(name(r()))} bold size={20} />
          <Button title={detail()} icon="copy" plain act={() => p.controls.copy(detail())} />
        </View>
        {page() === "Nodes" ? (
          <>
            <Charts node={r()} />
            <SandboxTrends node={r()} />
            <View class={row + "gap-2"}>
              <Label value="Resource allocation" bold size={16} flex />
              <Button title="View logs" icon="logs" act={() => openPage("AENV logs", detail())} />
            </View>
            <Facts
              data={{
                Status: r().status,
                Version: r().version,
                "Running sandboxes": r().sandboxCount,
                "Paused sandboxes": r().sandboxPausedCount,
                "CPU usage": pct(metrics().cpuPercent),
                "CPU allocated": text(metrics().allocatedCPU) + " / " + text(metrics().cpuCount),
                "Memory usage": usage(metrics().memoryUsedBytes, metrics().memoryTotalBytes),
                "Memory allocated": usage(metrics().allocatedMemoryBytes, metrics().memoryTotalBytes),
                "Paused reservations":
                  text(metrics().pausedAllocatedCPU) +
                  " vCPUs · " +
                  bytes(metrics().pausedAllocatedMemoryBytes),
              }}
            />
            {(metrics().disks ?? []).map((disk: Row) => (
              <Facts
                data={{
                  Mount: disk.mountPoint,
                  Device: disk.device,
                  Used: usage(disk.usedBytes, disk.totalBytes),
                }}
              />
            ))}
          </>
        ) : (
          <>
            <View class={row + "gap-2"}>
              {m.usable(r()) && (
                <>
                  <Launch id={id(r())} name={name(r())} primary />
                  <Button
                    title="Launch with options…"
                    disabled={m.busy()}
                    act={() => p.controls.customize(detail(), page() === "Snapshots")}
                  />
                </>
              )}
              {page() === "Volumes" && (
                <Button title="Mount in new sandbox" act={() => p.controls.customize("", false, r().name)} />
              )}
              {r().snapshotType === "local" && <Button title="Promote" act={() => create("Promote")} />}
              <View class="flex-1" />
              <Button title="Delete" tone="red" icon="delete" act={() => create("Delete")} />
            </View>
            <Facts
              data={Object.fromEntries(
                Object.entries(r()).filter(([key]) =>
                  [
                    "name",
                    "names",
                    "aliases",
                    "templateID",
                    "buildID",
                    "snapshotID",
                    "sandboxID",
                    "volumeID",
                    "sizeMB",
                    "buildStatus",
                    "snapshotType",
                    "mode",
                    "status",
                    "createdAt",
                    "updatedAt",
                    "cpuCount",
                    "memoryMB",
                    "diskSizeMB",
                  ].includes(key),
                ),
              )}
            />
          </>
        )}
      </View>
    </Scroll>
  )
}
const createTitle = () =>
  page() === "Templates" ? "Build template" : page() === "Volumes" ? "New volume" : ""
function Utilization(p: { value?: number }) {
  const tone = () => ((p.value ?? 0) >= 90 ? "red" : (p.value ?? 0) >= 75 ? "amber" : "green")
  return (
    <View class="gap-1 pr-2">
      <Label value={pct(p.value)} color={p.value == null ? "dim" : "text"} />
      {p.value != null && <Bar fraction={p.value / 100} tone={tone()} />}
    </View>
  )
}
function Resources(p: { controls: Controls }) {
  const labels = () =>
    page() === "Templates"
      ? ["Template", "Status", "vCPUs", "MiB"]
      : page() === "Snapshots"
        ? ["Snapshot", "Type"]
        : page() === "Nodes"
          ? ["Node", "Status", "CPU", "Memory", "Disk", "Running", "Paused"]
          : ["Volume", "Status", "Mode", "MiB"]
  const columnWidth = () =>
    page() === "Nodes" ? Math.min(100, Math.max(64, Math.floor((windowSize().width - 310) / 6))) : 113
  const actionWidth = () => (page() === "Nodes" ? 36 : 152)
  const glyph = () =>
    page() === "Nodes"
      ? "node"
      : page() === "Templates"
        ? "templates"
        : page() === "Snapshots"
          ? "snap"
          : "disk"
  return (
    <View class="flex-1 gap-4">
      {selected() ? (
        <Details controls={p.controls} />
      ) : (
        <>
          <View class={row + "gap-2"}>
            <Label flex value={page()} size={24} bold />
            {!!createTitle() && (
              <Button primary title={createTitle()} icon="add" act={() => create(createTitle())} />
            )}
          </View>
          <View class={row + "gap-2"}>
            <Search state={needle} placeholder="Search by name or ID" focus={(ref) => (search = ref)} />
            <View class="flex-1" />
            <Label color="dim" value={rows().length + " shown"} />
          </View>
          <View
            class="flex-1 overflow-hidden"
            style={{
              ...box(),
              maxHeight: page() === "Nodes" ? 42 + 62 * Math.max(rows().length, 1) : undefined,
            }}
          >
            <View class={row + "px-4 h-10"} style={{ backgroundColor: c("head") }}>
              {labels().map((v, i) => (
                <View
                  role="button"
                  accessibilityLabel={"Sort " + v}
                  class={row + "gap-1"}
                  style={i ? { width: columnWidth() } : { flex: 1 }}
                  onPress={() => order.set({ column: i, desc: order().column === i && !order().desc })}
                >
                  <Label value={v} color="dim" bold />
                  <Icon name={order().column === i ? (order().desc ? "down" : "up") : "sort"} size={13} />
                </View>
              ))}
              <View style={{ width: actionWidth() }} />
            </View>
            <List
              class="flex-1"
              ref={(ref) => (list = ref)}
              each={rows()}
              keyExtractor={id}
              estimatedItemSize={62}
              empty={
                <View class="p-4">
                  <Label value="No resources found" color="dim" />
                </View>
              }
            >
              {(item) => (
                <View
                  class={row + "px-4 h-[62px] border-t"}
                  style={{
                    borderColor: c("line"),
                    backgroundColor: cursor() === id(item()) ? c("active") : c("panel"),
                  }}
                  hoverStyle={{ backgroundColor: c("hover") }}
                  onPress={() => detail.set(id(item()))}
                >
                  <View class={row + "flex-1 gap-3 pr-3"}>
                    <Icon name={glyph()} tone="blue" size={18} />
                    <View class="gap-1 flex-1">
                      <Label value={name(item())} size={14} bold />
                      <View
                        role="button"
                        accessibilityLabel={"Copy " + id(item())}
                        onPress={() => p.controls.copy(id(item()))}
                      >
                        <Label
                          value={
                            page() === "Nodes"
                              ? [item().version, item().commit].filter(Boolean).join(" · ")
                              : id(item())
                          }
                          color="dim"
                        />
                      </View>
                    </View>
                  </View>
                  {labels().map(
                    (_, i) =>
                      i > 0 && (
                        <View style={{ width: columnWidth() }} class="pr-3">
                          {page() === "Nodes" && i >= 2 && i <= 4 ? (
                            <Utilization value={fields(item())[i]} />
                          ) : (
                            <Label
                              color={
                                i !== 1
                                  ? "text"
                                  : page() === "Nodes" && item().status !== "ready"
                                    ? "amber"
                                    : "green"
                              }
                              value={text(fields(item())[i])}
                            />
                          )}
                        </View>
                      ),
                  )}
                  <View class={row + "justify-end gap-2"} style={{ width: actionWidth() }}>
                    {m.usable(item()) && <Launch id={id(item())} name={name(item())} />}
                    {item().snapshotType === "local" && (
                      <Button
                        title="Promote"
                        act={() => {
                          detail.set(id(item()))
                          create("Promote")
                        }}
                      />
                    )}
                    <Button
                      title={"Inspect " + id(item())}
                      icon="info"
                      plain
                      only
                      act={() => detail.set(id(item()))}
                    />
                  </View>
                </View>
              )}
            </List>
          </View>
        </>
      )}
    </View>
  )
}
export function resourceShortcut(k: string) {
  if (page() === "Teams") {
    if (k !== "escape" || !teamDialog()) return false
    cancelTeamEdit()
    return true
  }
  if (dialog()) {
    if (k === "escape") closeDialog()
    return true
  }
  if (k === "escape") {
    needle.set("")
    logQuery.set("")
    search?.blur()
    return true
  }
  if (k === "/" && (tab() === "Logs" || !["Overview", "Workspace"].includes(page()))) search?.focus()
  else if (k === "n" && createTitle()) create(createTitle())
  else if (!["Overview", "Workspace", "AENV logs"].includes(page()) && rows().length) {
    const pos = rows().findIndex((r) => id(r) === cursor())
    if (k === "enter" && pos >= 0) detail.set(cursor())
    else if (k === "arrowdown" || k === "arrowup") {
      const i = Math.min(rows().length - 1, Math.max(0, pos + (k === "arrowdown" ? 1 : -1)))
      cursor.set(id(rows()[i]))
      list?.scrollToIndex({ index: i, animated: false, viewPosition: 0.5 })
    } else return false
  } else return false
  return true
}
export function resetPage() {
  resetTeams()
  needle.set("")
  cursor.set("")
  order.set({ column: -1, desc: false })
  closeDialog()
}
export const inDialog = () => !!dialog() || (page() === "Teams" && teamDialog())
export function Content(p: Controls) {
  const status = () =>
    (m.editing() && m.editError()) ||
    m.resourceError() ||
    m.error() ||
    m.notice() ||
    (page() === "Nodes" || page() === "Overview" ? m.nodeError() : "") ||
    m.message()
  return (
    <View class="flex-1">
      <View class="flex-1 p-6 gap-4">
        {page() === "Workspace" ? (
          <Workspace controls={p} />
        ) : page() === "Teams" && m.session().admin ? (
          <Teams />
        ) : page() === "Overview" ? (
          <Cluster />
        ) : page() === "AENV logs" ? (
          <>
            <View class={row + "gap-3"}>
              <Label value="AENV logs" bold size={24} flex />
              <Label value="Container" color="dim" />
              <LogFilter
                label="Select container"
                value={m.logSource()}
                options={[...new Set([...nodes().map((n) => n.id), ...m.logFiles()])]}
                select={m.chooseLogSource}
              />
            </View>
            {!!m.outputError() && <Note value={m.outputError()} tone="amber" />}
            <Logs />
          </>
        ) : (
          <Resources controls={p} />
        )}
        <Label
          size={12}
          color={status() ? "amber" : "dim"}
          value={status() || (paused() ? "Updates paused" : "Auto-refresh every 15s")}
        />
      </View>
      {dialog() && <ResourceDialog />}
    </View>
  )
}
