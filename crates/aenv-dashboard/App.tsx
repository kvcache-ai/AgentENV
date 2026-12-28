import { mount, View, List, Scroll, windowSize, signal, computed } from "nsh"
import { Input } from "nsh/base"
import * as model from "./inventory"
import type { Guest, Action, Job, Source } from "./inventory"
import {
  row,
  c,
  box,
  Label,
  Icon,
  Button,
  fill,
  SandboxMenu,
  Launch,
  SandboxActions,
  Field,
  Feedback,
  Hint,
} from "./ui"
import type { Tone } from "./ui"
import { Content, resourceShortcut, inDialog, resetPage } from "./pages"
import { page, guestID, panelHeight } from "./inventory"

const {
  host,
  light,
  loggedIn,
  busy,
  refreshing,
  notice,
  error,
  message,
  endpoint,
  guests,
  query,
  filter,
  selection,
  cursor,
  retry,
  order,
  visible,
  display,
  bytes,
  ratio,
  quick,
  openPage,
} = model
const collapsed = signal(false),
  compact = () => collapsed() || windowSize().width < 1060
const room = () => windowSize().width - (compact() ? 64 : 204)
const disk = () => room() >= 870,
  wide = () => room() >= (disk() ? 960 : 900)
const nav = [
  ["Sandboxes", "box"],
  ["Templates", "templates"],
  ["Snapshots", "snap"],
  ["Volumes", "disk"],
  ["Overview", "pulse"],
  ["Nodes", "node"],
  ["AENV logs", "logs"],
  ["Teams", "teams"],
]
const current = () => (page() === "Workspace" ? "Sandboxes" : page())
function Sidebar() {
  return (
    <View
      class="pt-6 pb-5 px-3"
      style={{
        width: compact() ? 64 : 204,
        backgroundColor: c("side"),
        borderRightWidth: 1,
        borderColor: c("line"),
      }}
    >
      <View class={row + "gap-3 pl-1 mb-3"}>
        <Icon name="brand" size={25} tone="accent" />
        {!compact() && <Label value="AENV" size={18} bold />}
      </View>
      <View class="h-9 px-1 justify-center">
        <Label
          value={compact() ? "#" + model.session().teamID : "Team · " + model.session().slug}
          color="accent"
          bold
        />
      </View>
      {nav.slice(0, model.session().admin ? nav.length : 4).map(([title, icon], i) => (
        <View>
          {(i === 0 || i === 4) && (
            <View class="h-10 px-2 justify-center">
              {!compact() && <Label value={i ? "Cluster" : "Workspace"} size={12} color="dim" bold />}
            </View>
          )}
          <View
            role="button"
            accessibilityLabel={title}
            tooltip={compact() ? <Hint text={title} /> : undefined}
            class={row + "rounded-md gap-3 px-[10px] h-[39px] mb-[3px]"}
            style={{ backgroundColor: current() === title ? c("active") : "transparent" }}
            hoverStyle={{ backgroundColor: c("hover") }}
            onPress={() => {
              resetPage()
              if (i === 0 && page() === "Sandboxes") clear()
              else openPage(title)
            }}
          >
            <Icon name={icon} size={18} tone={current() !== title ? "dim" : "accent"} />
            {!compact() && <Label value={title} size={14} color={current() !== title ? "text" : "accent"} />}
          </View>
        </View>
      ))}
      <View class="flex-1" />
      <View class="items-start gap-2">
        <Button
          title={light() ? "Dark theme" : "White theme"}
          icon={light() ? "moon" : "sun"}
          plain
          small
          only={compact()}
          tone="dim"
          act={model.theme}
        />
        <Button
          title="Keyboard shortcuts"
          plain
          small
          only={compact()}
          icon="keyboard"
          tone="dim"
          act={() => show("Shortcuts")}
        />
      </View>
    </View>
  )
}
const stats = computed(() => {
  const all = guests(),
    running = all.filter((g) => g.state === "running"),
    paused = all.filter((g) => g.state === "paused")
  let used = 0,
    total = 0,
    cpu = 0,
    samples = 0
  for (const g of running) {
    const m = g.metrics
    if (m?.cpuUsedPct != null) {
      cpu += m.cpuUsedPct
      samples++
    }
    if (m?.memUsed != null && m.memTotal) {
      used += m.memUsed
      total += m.memTotal
    }
  }
  return [
    [String(running.length), ratio(running.length, all.length)],
    [String(paused.length), ratio(paused.length, all.length)],
    [samples ? Math.round(cpu / samples) + "%" : "—", ratio(cpu, 100 * samples)],
    [total ? bytes(used) : "—", ratio(used, total)],
  ] as const
})
const cards = [
  ["Running", "play", "green"],
  ["Paused", "pause", "amber"],
  ["Avg. CPU", "cpu", "blue"],
  ["Memory used", "memory", "lilac"],
] as const
function Bar(p: { fraction: number; tone: Tone }) {
  return (
    <View class="h-1 rounded-full overflow-hidden" style={{ backgroundColor: c("tab") }}>
      <View
        class="h-1 rounded-full"
        style={{ backgroundColor: c(p.tone), width: `${Math.min(100, Math.max(0, p.fraction * 100))}%` }}
      />
    </View>
  )
}
function Summary() {
  return (
    <View class={row + "gap-3"}>
      {cards.map(([name, icon, color], i) => (
        <View class="flex-1 h-[94px] justify-between p-[14px]" style={box()}>
          <View class={row + "gap-2"}>
            <Icon name={icon} tone={color} />
            <Label value={name} color="dim" bold />
          </View>
          <View class={row + "justify-between"}>
            <Label value={stats()[i][0]} size={23} bold />
            <View style={{ width: room() > 900 ? 72 : 35 }}>
              <Bar tone={color} fraction={stats()[i][1]} />
            </View>
          </View>
        </View>
      ))}
    </View>
  )
}
function clear() {
  query.set("")
  model.changePage(0, model.pageSize(), "All", false)
  model.selectNone()
  cursor.set("")
  message.set("")
}
let list: any
function Checkbox(p: { checked: boolean; title: string; act: (shift: boolean) => void }) {
  return (
    <View
      role="checkbox"
      accessibilityLabel={p.title}
      accessibilityState={{ checked: p.checked }}
      class="w-7 h-9 justify-center"
      onPress={(e) => p.act(!!e.modifiers?.shift)}
    >
      <View
        class="w-[15px] h-[15px] items-center justify-center rounded-[4px] border"
        style={{
          backgroundColor: p.checked ? fill : "transparent",
          borderColor: p.checked ? fill : "#767884",
        }}
      >
        {p.checked && <Icon name="check" white size={12} />}
      </View>
    </View>
  )
}
const widths = () => (wide() ? [0, 102, 105, 128, 80, 122] : [0, 96, 68, 84, 68, 86])
const actionWidth = () => (room() < 790 ? 152 : 204)
const columns = ["Sandbox", "Status", "CPU", "Memory", "Expires", "Disk used"]
const allSelected = () => visible().length > 0 && selection().size === visible().length
function Header() {
  return (
    <View
      class={row + "px-3 h-[39px] border-b"}
      style={{ backgroundColor: c("head"), borderColor: c("line") }}
    >
      <Checkbox
        title="Select all"
        checked={allSelected()}
        act={() => {
          if (allSelected()) model.selectNone()
          else {
            const rows = visible()
            model.resetSelection(rows.map((g) => g.sandboxID))
            if (rows.length) model.cursor.set(rows[0].sandboxID)
          }
        }}
      />
      {columns.map(
        (title, i) =>
          (i !== 5 || disk()) && (
            <View
              role="button"
              accessibilityLabel={"Sort " + title}
              class={row + "gap-1 h-full"}
              style={i ? { width: widths()[i] } : { flex: 1 }}
              onPress={() => model.sort(i)}
            >
              <Label value={title} bold color={order().column === i ? "accent" : "dim"} />
              <Icon name={order().column === i ? (order().desc ? "down" : "up") : "sort"} size={13} />
            </View>
          ),
      )}
      <View style={{ width: actionWidth() }} />
    </View>
  )
}
function Metric(p: { column: number; value: string; fraction: number; tone: Tone }) {
  return (
    <View class={row + "gap-2"} style={{ width: widths()[p.column] }}>
      {wide() && (
        <View class="w-[34px]">
          <Bar fraction={p.fraction} tone={p.tone} />
        </View>
      )}
      <Label value={p.value} />
    </View>
  )
}
async function copy(id: string) {
  try {
    if (!(await host.aenvCopy(id))) throw Error("Copy unavailable")
    message.set("ID copied")
  } catch {
    show("Copy ID", id)
  }
}
function GuestRow(p: { guest: Guest }) {
  const id = () => p.guest.sandboxID,
    paused = () => p.guest.state === "paused",
    m = () => p.guest.metrics || {}
  const checked = () => selection().has(id())
  return (
    <View
      class={row + "px-3 h-[60px] border-b"}
      style={{
        borderColor: c("line"),
        backgroundColor: checked() ? c("active") : cursor() === id() ? c("hover") : c("panel"),
      }}
      hoverStyle={{ backgroundColor: c("hover") }}
      onPress={() => openPage("Workspace", id())}
    >
      <Checkbox title={"Select " + id()} checked={checked()} act={(shift) => model.toggle(id(), shift)} />
      <View class={row + "flex-1 gap-3 pr-2"}>
        <View
          class="items-center justify-center rounded-md w-8 h-8"
          style={{ backgroundColor: paused() ? c("paused") : c("running") }}
        >
          <Icon name="box" tone={paused() ? "amber" : "green"} size={18} />
        </View>
        <View class="flex-1 gap-[3px]">
          <View class={row + "gap-1"}>
            <Label value={display(p.guest)} bold size={14} />
            <View
              role="button"
              accessibilityLabel={"Rename " + id()}
              class="px-1"
              onPress={() => show("Rename locally", id())}
            >
              <Icon name="pencil" size={13} />
            </View>
          </View>
          <View selectable role="button" accessibilityLabel={"Copy " + id()} onPress={() => copy(id())}>
            <Label value={id()} color="dim" />
          </View>
        </View>
      </View>
      <View style={{ width: widths()[1] }} class="items-start">
        <View
          class={row + "px-2 gap-[6px] h-[23px] rounded-full"}
          style={{ backgroundColor: paused() ? c("paused") : c("running") }}
        >
          <View
            class="w-[7px] h-[7px] rounded-full"
            style={{ backgroundColor: paused() ? c("amber") : c("green") }}
          />
          <Label
            value={paused() ? "Paused" : "Running"}
            bold
            color={paused() ? "amber" : "green"}
            size={12}
          />
        </View>
      </View>
      <Metric
        column={2}
        value={m().cpuUsedPct == null ? "—" : m().cpuUsedPct!.toFixed(1) + "%"}
        fraction={model.ratio(m().cpuUsedPct, 100)}
        tone="blue"
      />
      <Metric
        column={3}
        value={bytes(m().memUsed)}
        fraction={ratio(m().memUsed, m().memTotal)}
        tone="lilac"
      />
      <View style={{ width: widths()[4] }}>
        <Label
          value={model.expiry(p.guest)}
          color={(model.deadline(p.guest) ?? Infinity) - Date.now() < 300000 ? "amber" : "dim"}
        />
      </View>
      {disk() && (
        <Metric
          column={5}
          value={bytes(m().diskUsed)}
          fraction={ratio(m().diskUsed, m().diskTotal)}
          tone="green"
        />
      )}
      <View class={row + "justify-end gap-[6px]"} style={{ width: actionWidth() }}>
        {p.guest.state === "running" && (
          <Button title="Shell" icon="terminal" only={room() < 790} act={() => openPage("Shell", id())} />
        )}
        <SandboxActions
          id={id()}
          state={p.guest.state}
          compact
          snapshot={() => show("Create snapshot", id())}
        />
        <SandboxMenu id={id()} state={p.guest.state} show={show} />
      </View>
    </View>
  )
}

const modal = signal(""),
  target = signal(""),
  draft = signal(""),
  seconds = signal("300"),
  volume = signal(""),
  path = signal(""),
  attach = signal(false)
const pending = signal<Job[]>([]),
  problem = signal(""),
  snapshots = signal<Source[]>([]),
  snapshot = signal(false)
const active = () => model.findGuest(target())
let search: any,
  editor: any,
  snapshotTicket = 0,
  dialogVersion = 0
function closeModal() {
  dialogVersion++
  modal.set("")
}
function show(title: string, id = ""): void {
  if (title === "Delete") return review([{ id, request: { Delete: ["Sandboxes", id] } }], "Delete")
  snapshotTicket++
  dialogVersion++
  host.aenvFold()
  target.set(id)
  problem.set("")
  modal.set(title)
  draft.set(
    title === "Rename locally" && active()
      ? display(active()!)
      : title === "New sandbox" && quick()
        ? model.sourceId(quick())
        : "",
  )
  seconds.set(title === "Set timeout" ? "1800" : "300")
  volume.set("")
  path.set("")
  attach.set(false)
  snapshot.set(false)
  if (title === "New sandbox") {
    snapshots.set([])
    const ticket = snapshotTicket
    void model
      .rpc<Source>({ List: "Snapshots" })
      .then((r) => {
        if (ticket === snapshotTicket && modal() === "New sandbox") snapshots.set(r.rows.filter(model.usable))
      })
      .catch((e) => {
        if (ticket === snapshotTicket && modal() === "New sandbox") problem.set(String(e))
      })
  }
  if (["Rename locally", "Create snapshot", "Set timeout"].includes(title))
    host.setTimeout(() => editor?.focus(), 40)
}
function customize(id: string, isSnapshot: boolean, mount = "") {
  show("New sandbox")
  if (id) draft.set(id)
  snapshot.set(isSnapshot)
  volume.set(mount)
}
function review(items: Job[], action: string) {
  pending.set(items)
  show("Confirm " + action.toLowerCase())
}
async function submit(reset = false) {
  if (busy()) return
  const id = target(),
    title = modal(),
    version = dialogVersion
  problem.set("")
  try {
    if (title === "Rename locally") {
      if (!active()) throw Error("Sandbox no longer listed")
      model.rename(id, reset ? null : draft())
    } else if (title === "New sandbox")
      await model.launch(draft().trim(), Number(seconds()), volume().trim(), path().trim(), attach())
    else if (title === "Set timeout" || title === "Create snapshot") {
      const timeout = Number(seconds())
      if (!Number.isInteger(timeout) || timeout < 1 || timeout > 4294967295)
        throw Error("Enter a positive timeout")
      void model.execute([
        {
          id,
          request: title === "Set timeout" ? { Timeout: [id, timeout] } : { Capture: [id, draft().trim()] },
        },
      ])
    } else if (title.startsWith("Confirm")) void model.execute(pending())
    if (version === dialogVersion && modal() === title) closeModal()
  } catch (e) {
    if (version === dialogVersion && modal() === title) problem.set(String(e))
  }
}
function Create() {
  const choices = () => (snapshot() ? snapshots() : model.templates())
  return (
    <View class="gap-3">
      <View class={row + "gap-2"}>
        {["Templates", "Snapshots"].map((name, i) => (
          <Button
            title={name}
            primary={snapshot() === !!i}
            act={() => {
              snapshot.set(!!i)
              draft.set(choices().length ? model.sourceId(choices()[0]) : "")
            }}
          />
        ))}
      </View>
      <List each={choices()} estimatedItemSize={34} style={{ height: 102 }} keyExtractor={model.sourceId}>
        {(item) => (
          <View
            role="button"
            accessibilityLabel={"Choose " + model.sourceName(item())}
            onPress={() => draft.set(model.sourceId(item()))}
            class={row + "px-2 rounded-md h-[34px] gap-2"}
            style={{ backgroundColor: draft() === model.sourceId(item()) ? c("active") : c("bg") }}
          >
            <Icon name={snapshot() ? "snap" : "box"} tone="accent" />
            <Label value={model.sourceName(item())} bold />
            <Label color="dim" value={model.sourceId(item())} />
          </View>
        )}
      </List>
      <Field title="Template or snapshot ID" state={draft} />
      <Field title="Timeout (seconds)" state={seconds} />
      <Field title="Volume (optional)" state={volume} />
      <Field title="Mount path" state={path} />
      <View class={row}>
        <Checkbox title="Open shell" checked={attach()} act={() => attach.set(!attach())} />
        <Label value="Open shell after launch" />
      </View>
    </View>
  )
}
function Dialog() {
  const confirm = () => modal().startsWith("Confirm")
  return (
    <View class="absolute inset-0 items-center justify-center" style={{ backgroundColor: "#08091199" }}>
      <View class="absolute inset-0" onPress={closeModal} />
      <View
        role="dialog"
        class="p-5 gap-3"
        style={{
          ...box(),
          width: Math.min(440, windowSize().width - 16),
          maxHeight: windowSize().height - 24,
        }}
      >
        <View class={row}>
          <Label value={modal()} size={19} bold flex />
          <Button title="Close" plain only icon="close" act={closeModal} />
        </View>
        {target() !== "" && (
          <View selectable>
            <Label value={target()} color="dim" />
          </View>
        )}
        {modal() === "Shortcuts" &&
          [
            "/    Search",
            "↑ ↓    Move between rows",
            "Space    Toggle selection",
            "Enter    Open workspace",
            "T    Open shell",
            "F2    Rename locally",
            "N    Customize launch",
            "R    Refresh",
            "Ctrl / Cmd + B    Toggle sidebar",
            "Esc    Close or clear selection",
          ].map((line) => <Label value={line} />)}
        {modal() === "Rename locally" && (
          <Field title="Display name in this browser" state={draft} focus={(ref) => (editor = ref)} />
        )}
        {modal() === "Set timeout" && (
          <Field title="Seconds from now" state={seconds} focus={(ref) => (editor = ref)} />
        )}
        {modal() === "Create snapshot" && (
          <Field title="Name (optional)" state={draft} focus={(ref) => (editor = ref)} />
        )}
        {modal() === "New sandbox" && (
          <Scroll style={{ height: Math.min(466, windowSize().height - 205) }}>
            <Create />
          </Scroll>
        )}
        {confirm() && (
          <View class="gap-2">
            <Label
              value={
                pending().length +
                (pending().length === 1 ? " sandbox" : " sandboxes") +
                (pending().some((job) => "Delete" in job.request) ? " · Deletion is permanent" : "")
              }
              bold
            />
            <Scroll style={{ height: Math.min(pending().length * 24, 220) }}>
              {pending().map((job) => (
                <View class="h-6">
                  <Label value={job.id} />
                </View>
              ))}
            </Scroll>
          </View>
        )}
        {!!problem() && <Label value={problem()} color="red" />}
        {!["Shortcuts", "Copy ID"].includes(modal()) && (
          <View class={row + "justify-end gap-2"}>
            {modal() === "Rename locally" && <Button title="Reset" plain act={() => submit(true)} />}
            <Button title="Cancel" act={closeModal} />
            <Button
              title={
                busy()
                  ? "Working…"
                  : confirm()
                    ? "Confirm"
                    : modal() === "New sandbox"
                      ? "Launch"
                      : modal() === "Create snapshot"
                        ? "Create snapshot"
                        : "Save"
              }
              primary
              disabled={busy()}
              act={() => submit()}
            />
          </View>
        )}
      </View>
    </View>
  )
}
const actions: Action[] = ["Pause", "Resume", "Snapshot", "Delete"]
function Toolbar() {
  return (
    <View class={row + "gap-2"}>
      <View class={row + "gap-2 px-2 h-[34px]"} style={{ ...box(), width: 250 }}>
        <Icon name="search" />
        <Input
          ref={(ref) => (search = ref)}
          placeholder="Filter this page or enter ID"
          value={query()}
          onChange={(e) => {
            query.set(e.value)
            model.prune()
          }}
          style={{ flex: 1, color: c("text"), fontSize: 14 }}
        />
      </View>
      {!!query().trim() && (
        <Button
          title="Open ID"
          hint="Open an exact sandbox ID across pages"
          disabled={busy()}
          act={() => model.openById(query().trim())}
        />
      )}
      <View class={row + "p-[3px] gap-1"} style={box()}>
        {["All", "Running", "Paused"].map((title) => (
          <View
            class="rounded-md h-[26px] justify-center px-3"
            role="button"
            accessibilityLabel={"Filter " + title}
            onPress={() => {
              model.changePage(0, model.pageSize(), title)
            }}
            style={{ backgroundColor: filter() === title ? c("tab") : "transparent" }}
            hoverStyle={{ backgroundColor: c("hover") }}
          >
            <Label value={title} color={filter() === title ? "text" : "dim"} />
          </View>
        ))}
      </View>
      <View class="flex-1" />
      <Button
        title={model.oldest() ? "Oldest first" : "Newest first"}
        disabled={busy()}
        act={() => model.changePage(0, model.pageSize(), filter(), !model.oldest())}
      />
      <Label color="dim" value={visible().length + " shown"} />
    </View>
  )
}
function Inventory() {
  return (
    <View class="flex-1">
      <View class={row + "h-[52px] border-b px-4 gap-3"} style={{ borderColor: c("line") }}>
        <Button plain only title="Toggle sidebar" icon="side" act={() => collapsed.set(!collapsed())} />
        <Label value="Workspace   ›" color="dim" size={14} />
        <Label value="Sandboxes" size={14} />
        <View class="flex-1" />
        <View
          class="w-[7px] h-[7px] rounded-full"
          style={{ backgroundColor: error() ? c("red") : c("green") }}
        />
        <Label color="dim" value={model.session().slug + "  ·  " + endpoint()} />
        <Button title="Sign out" act={model.logout} />
      </View>
      <View class="flex-1 p-6 gap-4">
        <View class={row + "gap-2"}>
          <Label value="Sandboxes" bold size={24} />
          {model.totalRunning() != null && room() > 870 && (
            <Label value={model.totalRunning() + " running · team on this node"} color="dim" />
          )}
          <View class="flex-1" />
          <Button
            icon="refresh"
            title={refreshing() ? "Refreshing…" : "Refresh"}
            act={() => model.refresh()}
          />
          {quick() && (
            <Button
              icon="add"
              title="Customize…"
              disabled={busy()}
              hint="Choose a source, timeout, volume and shell"
              act={() => show("New sandbox")}
            />
          )}
          {quick() ? (
            <Launch id={model.sourceId(quick())} name={model.sourceName(quick())} primary quick />
          ) : (
            <Button
              title="New sandbox"
              icon="add"
              primary
              disabled={busy()}
              act={() => show("New sandbox")}
            />
          )}
        </View>
        {windowSize().width > 910 && windowSize().height - panelHeight() > 600 && <Summary />}
        <Toolbar />
        {selection().size > 0 && (
          <View class={row + "gap-2"}>
            <Label color="green" value={selection().size + " selected"} />
            <Button title="Clear selection" only plain icon="close" act={() => model.selectNone()} />
            <View class="flex-1" />
            {actions.map(
              (action) =>
                model.jobs(action).length > 0 && (
                  <Button
                    title={action + " (" + model.jobs(action).length + ")"}
                    tone={action === "Delete" ? "red" : "text"}
                    disabled={busy()}
                    act={() => review(model.jobs(action), action)}
                  />
                ),
            )}
          </View>
        )}
        <View class="flex-1 overflow-hidden" style={box()}>
          <Header />
          <List
            ref={(ref) => (list = ref)}
            each={visible()}
            keyExtractor={(g) => g.sandboxID}
            estimatedItemSize={60}
            class="flex-1"
            empty={
              <View class="items-center p-6">
                <Label
                  value={refreshing() ? "Loading…" : guests().length ? "No matches" : "No sandboxes"}
                  color="dim"
                />
              </View>
            }
          >
            {(item) => <GuestRow guest={item()} />}
          </List>
        </View>
        <View class={row + "gap-2"}>
          <Label value="Rows" color="dim" />
          {[25, 50, 100].map((n) => (
            <Button
              title={String(n)}
              label={n + " rows per page"}
              small
              primary={model.pageSize() === n}
              disabled={busy()}
              act={() => model.changePage(0, n)}
            />
          ))}
          <View class="flex-1" />
          <Button
            small
            title="Previous"
            disabled={busy() || model.pageTokens().length === 1}
            act={() => model.changePage(-1)}
          />
          <Label value={"Page " + model.pageTokens().length} />
          <Button
            small
            title="Next"
            disabled={busy() || !model.nextToken()}
            act={() => model.changePage(1)}
          />
        </View>
        <View class={row + "gap-3"}>
          {room() > 740 && (
            <Label value="Summary and column sorting apply to this page" color="dim" size={12} />
          )}
          {!model.feedback() && <View class="flex-1" />}
          <Label
            size={12}
            color={error() || retry().length ? "red" : notice() ? "amber" : "dim"}
            value={
              error() ||
              notice() ||
              message() ||
              (busy() ? "Working…" : "Auto-refresh · list 30s · metrics 10s")
            }
          />
          {retry().length > 0 && <Button title="Retry failed" small act={() => review(retry(), "Retry")} />}
        </View>
      </View>
    </View>
  )
}
const key = signal(""),
  remember = signal(false)
function signIn() {
  void model.login(key(), remember()).then(() => {
    if (loggedIn()) key.set("")
  })
}
function Login() {
  return (
    <View class="flex-1 items-center justify-center">
      <View style={{ ...box(), width: 380 }} class="p-6 gap-4">
        <View class={row + "gap-3"}>
          <Icon name="brand" tone="accent" size={25} />
          <Label bold value="AENV Dashboard" size={20} />
        </View>
        <Field title="API key" state={key} secret />
        <View class={row}>
          <Checkbox title="Remember key" checked={remember()} act={() => remember.set(!remember())} />
          <Label value="Remember on this browser" />
        </View>
        {!!error() && <Label color="red" value={error()} />}
        <Button primary title={busy() ? "Connecting…" : "Connect"} act={signIn} />
      </View>
    </View>
  )
}
function shortcut(e: any) {
  if (e.altKey || e.isComposing || e.target.closest("#shells") || host.document.querySelector("[role=menu]"))
    return
  const k = e.key.toLowerCase()
  if (!loggedIn()) {
    if (k === "enter" && e.target.closest("input")) signIn()
    return
  }
  if (inDialog()) {
    if (k === "escape") resourceShortcut(k)
    return
  }
  if (
    (k === "enter" || k === " ") &&
    e.target.closest("[role=button],[role=checkbox],[role=menuitem]") &&
    e.target.matches(":focus-visible")
  )
    return
  if (k === "escape") {
    if (modal()) closeModal()
    else if (model.detail()) model.detail.set("")
    else if (page() === "Workspace") openPage("Sandboxes")
    else if (page() !== "Sandboxes") resourceShortcut(k)
    else {
      model.selectNone()
      query.set("")
      search?.blur()
    }
  } else if (modal()) {
    if (k !== "enter" || !["Rename locally", "Set timeout", "Create snapshot"].includes(modal())) return
    void submit()
  } else if (e.target.closest("input,textarea,[contenteditable=true]")) return
  else if (e.ctrlKey || e.metaKey) {
    if (k !== "b") return
    collapsed.set(!collapsed())
  } else if (k === "f2" && page() === "Workspace") show("Rename locally", guestID())
  else if (k === "r") void model.refresh()
  else if (page() !== "Sandboxes") {
    if (!resourceShortcut(k)) return
  } else if (k === "/") search?.focus()
  else if (k === "n") show("New sandbox")
  else if (visible().length) {
    const at = visible().findIndex((g) => g.sandboxID === cursor())
    if (k === "arrowdown" || k === "arrowup") {
      const i = Math.max(0, Math.min(visible().length - 1, at + (k === "arrowdown" ? 1 : -1)))
      cursor.set(visible()[i].sandboxID)
      list?.scrollToIndex({ index: i, animated: false, viewPosition: 0.5 })
    } else if (at < 0) return
    else if (k === "f2") show("Rename locally", cursor())
    else if (k === " ") model.toggle(cursor(), e.shiftKey)
    else if (k === "enter") openPage("Workspace", cursor())
    else if (k === "t" && visible()[at].state === "running") openPage("Shell", cursor())
    else return
  } else return
  e.preventDefault()
  e.stopImmediatePropagation()
}
function App() {
  host.addEventListener("keydown", shortcut, true)
  host.addEventListener("shell-height", (e: any) => panelHeight.set(e.detail))
  const live = () => loggedIn() && !busy() && !refreshing() && !host.document.hidden
  let tick = 0
  host.setInterval(() => {
    tick++
    if (!live()) return
    if (page() === "Sandboxes") {
      if (tick % 6 === 0) void model.refresh(false)
      else if (tick % 2 === 0) void model.refreshMetrics()
    } else if (tick % 3 === 0) void model.refresh(false)
  }, 5000)
  host.document.addEventListener("visibilitychange", () => {
    if (live()) void model.refresh(false)
  })
  void model.login()
  return (
    <View class="flex-1 flex-row" style={{ backgroundColor: c("bg"), marginBottom: panelHeight() }}>
      {loggedIn() ? (
        <>
          <Sidebar />
          {page() === "Sandboxes" ? (
            <Inventory />
          ) : (
            <Content
              show={show}
              copy={copy}
              customize={customize}
              toggle={() => collapsed.set(!collapsed())}
            />
          )}
        </>
      ) : (
        <Login />
      )}
      {model.feedback() && !modal() && !inDialog() && <Feedback />}
      {!!modal() && <Dialog />}
    </View>
  )
}
mount(App)
