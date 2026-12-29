import * as monitor from "./monitor"
import type { Row } from "./monitor"
import { signal, computed } from "nsh"

export type Guest = {
  sandboxID: string
  templateID: string
  alias?: string
  metadata?: { name?: string }
  state: string
  cpuCount?: number
  diskSizeMB?: number
  memoryMB?: number
  startedAt?: string
  endAt?: string
  expiresAt?: string
  metrics?: {
    timestampUnix?: number
    cpuUsedPct?: number
    memUsed?: number
    memTotal?: number
    diskUsed?: number
    diskTotal?: number
  }
}
export type Source = {
  templateID?: string
  snapshotID?: string
  buildStatus?: string
  snapshotType?: string
  names?: string[]
  aliases?: string[]
}
type Reply<T> = {
  rows: T[]
  endpoint: string
  notice: string
  created_id?: string
  unreachable?: number
  next_token?: string
  total_running?: number
  log_sources?: string[]
}
export type Action = "Pause" | "Resume" | "Snapshot" | "Delete"
export type Job = { id: string; request: object }

export const host = (globalThis as any).parent
const storageKey = "aenv.dashboard.api-key"
function stored(key: string) {
  try {
    return host.localStorage.getItem(key)
  } catch {
    return null
  }
}
export const light = signal(stored("aenv-dashboard-theme") === "light")

export function theme() {
  light.set(!light())
  try {
    host.localStorage.setItem("aenv-dashboard-theme", light() ? "light" : "dark")
  } catch {}
}
type Session = { teamID: string; slug: string; admin: boolean }
export const session = signal<Session>({ teamID: "", slug: "", admin: false })
let credential = ""
export const loggedIn = signal(false),
  busy = signal(false),
  refreshing = signal(false)
export const notice = signal(""),
  error = signal(""),
  message = signal(""),
  endpoint = signal("")
export const guests = signal<Guest[]>([]),
  query = signal(""),
  filter = signal("All")
export const selection = signal(new Set<string>()),
  cursor = signal(""),
  retry = signal<Job[]>([])
export const order = signal({ column: -1, desc: false }),
  labels = signal<Record<string, string>>({})
export const templates = signal<Source[]>([]),
  preferred = signal("")
let anchor = ""
export function logout() {
  credential = ""
  try {
    host.localStorage.removeItem(storageKey)
  } catch {}
  host.location.reload()
}
async function authenticate(key: string, teamID?: string): Promise<Session> {
  const response = await host.fetch("./session", {
    method: "POST",
    headers: { "X-API-Key": key, ...(teamID ? { "X-Team-ID": teamID } : {}) },
    redirect: "error",
  })
  if (!response.ok) {
    if (response.status === 401 && !teamID) {
      try {
        host.localStorage.removeItem(storageKey)
      } catch {}
    }
    throw Error(
      response.status === 401
        ? "API key or team rejected"
        : response.status === 403
          ? "Team access denied"
          : "Session check failed",
    )
  }
  return response.json()
}
export async function switchTeam(id: string) {
  if (busy() || !session().admin) return
  busy.set(true)
  try {
    const next = await authenticate(credential, id)
    if (!next.admin || next.teamID !== id) throw Error("Team access denied")
    // Invalidate pending reads before resetting every team-specific view.
    nodeVersion++
    nodes.set([])
    nodeError.set("")
    host.aenvCloseShells()
    monitor.reset()
    resetPaging()
    workspace.set(undefined)
    templates.set([])
    preferred.set("")
    templatesAt = 0
    labels.set({})
    query.set("")
    order.set({ column: -1, desc: false })
    feedback.set(null)
    lastLaunch = 0
    session.set(next)
    openPage("Sandboxes")
  } finally {
    busy.set(false)
  }
}
export async function login(key = stored(storageKey) || "", remember = true) {
  if (!key.trim() || busy()) return
  busy.set(true)
  try {
    session.set(await authenticate(key.trim()))
    credential = key.trim()
    try {
      if (remember) host.localStorage.setItem(storageKey, credential)
      else host.localStorage.removeItem(storageKey)
    } catch {}
    loggedIn.set(true)
    void refresh()
  } catch (e) {
    error.set(String(e))
  } finally {
    busy.set(false)
  }
}
export async function rpc<T = Guest>(
  request: object | string,
  cancel?: AbortSignal,
  targetNode = "",
): Promise<Reply<T>> {
  const current = session()
  const res = await host.fetch(targetNode ? "./rpc?log_node=" + encodeURIComponent(targetNode) : "./rpc", {
    method: "POST",
    redirect: "error",
    headers: {
      "Content-Type": "application/json",
      "X-API-Key": credential,
      "X-Team-ID": current.teamID,
    },
    body: JSON.stringify(request),
    signal: cancel
      ? host.AbortSignal.any([cancel, host.AbortSignal.timeout(125000)])
      : host.AbortSignal.timeout(125000),
  })
  if (current !== session()) throw Error("Team changed")
  if (res.status === 401 || res.status === 403) logout()
  if (!res.ok) throw Error("Dashboard request failed (HTTP " + res.status + ")")
  // A direct node has no gateway response header and only lists itself.
  const source = res.headers.get("X-Agentenv-Node-Id")
  if (targetNode && (source || nodes().length > 1) && source !== targetNode)
    throw Error("The gateway did not confirm the requested log source")
  const data = await res.json()
  if (!data.Ok) throw Error(data.Err || "Empty response")
  return data.Ok
}
export const original = (g: Guest) => g.metadata?.name || g.alias || g.templateID || g.sandboxID
export const display = (g: Guest) => labels()["sandboxID:" + g.sandboxID] || original(g)
const labelKey = () => "aenv.dashboard.names." + endpoint() + "." + session().teamID
function readLabels() {
  const data = JSON.parse(stored(labelKey()) || "{}")
  if (
    !data ||
    Array.isArray(data) ||
    typeof data !== "object" ||
    Object.values(data).some((v) => typeof v !== "string")
  )
    throw Error("Invalid local names")
  return data as Record<string, string>
}
export const editing = signal(""),
  editValue = signal(""),
  editError = signal(""),
  snapshotID = signal(""),
  snapshotName = signal("")
export function cancelEdit() {
  editing.set("")
  snapshotID.set("")
  editError.set("")
}
export function editGuest(id: string) {
  const guest = findGuest(id)
  if (!guest) return
  cancelEdit()
  editValue.set(display(guest))
  editing.set(id)
}
export function startSnapshot(id: string) {
  cancelEdit()
  snapshotName.set("")
  snapshotID.set(id)
}
export function saveSnapshot() {
  const id = snapshotID()
  if (!id || busy()) return
  if (findGuest(id)?.state !== "running") {
    cancelEdit()
    message.set("Only running sandboxes can be snapshotted")
    return
  }
  cancelEdit()
  void execute([{ id, request: { Capture: [id, snapshotName().trim()] } }])
}
export function saveGuestEdit(reset = false) {
  const id = editing()
  if (!id || busy()) return
  try {
    if (!findGuest(id)) throw Error("Sandbox no longer listed")
    rename(id, reset ? null : editValue())
    cancelEdit()
  } catch (e) {
    editError.set(String(e))
  }
}
function rename(id: string, value: string | null) {
  const next = readLabels()
  if (value === null) delete next["sandboxID:" + id]
  else {
    const name = value.trim()
    if (!name || [...name].length > 128 || /[\x00-\x1F\x7F-\x9f]/.test(name))
      throw Error("Enter a single line of 1–128 characters")
    next["sandboxID:" + id] = name
  }
  host.localStorage.setItem(labelKey(), JSON.stringify(next))
  labels.set(next)
  const guest = findGuest(id)
  if (guest) host.aenvTabName(id, display(guest))
  prune()
}
export const sourceName = (s: Source) => s.names?.join(", ") || s.aliases?.join(", ") || sourceId(s)
export const sourceId = (s: Source) => s.snapshotID || s.templateID || ""
export const usable = (s: Source) =>
  s.templateID && !s.snapshotID
    ? !s.buildStatus || s.buildStatus === "ready"
    : !!s.snapshotID && (!s.snapshotType || s.snapshotType === "distributed")
export const quick = computed(
  () =>
    templates().find((s) => sourceId(s) === preferred()) ||
    templates().find((s) =>
      [...(s.names || []), ...(s.aliases || [])].some((name) => name.split("/").pop() === "base"),
    ) ||
    templates()[0],
)
const defaultPageSize = 100
export const pageSize = signal(defaultPageSize),
  oldest = signal(false),
  nextToken = signal(""),
  pageTokens = signal<string[]>([""]),
  totalRunning = signal<number | undefined>(undefined)
const workspace = signal<Guest | undefined>(undefined)
export const findGuest = (id: string) =>
  workspace()?.sandboxID === id ? workspace() : guests().find((g) => g.sandboxID === id)
// List and metrics reads are mutually exclusive. A new page cancels either one.
let activeRead: AbortController | undefined
let templatesAt = 0
function cancelReads() {
  activeRead?.abort()
  activeRead = undefined
  refreshing.set(false)
}
function resetPaging(tokens = [""], size = defaultPageSize, state = "All", asc = false) {
  cancelEdit()
  pageTokens.set(tokens)
  nextToken.set("")
  pageSize.set(size)
  oldest.set(asc)
  filter.set(state)
  totalRunning.set(undefined)
  guests.set([])
  selectNone()
  cursor.set("")
  retry.set([])
  message.set("")
  notice.set("")
  error.set("")
}
export function changePage(direction: number, size = pageSize(), state = filter(), asc = oldest()) {
  if (busy()) return
  let tokens = pageTokens()
  if (direction > 0) {
    if (!nextToken()) return
    tokens = [...tokens, nextToken()]
  } else if (direction < 0) {
    if (tokens.length === 1) return
    tokens = tokens.slice(0, -1)
  } else {
    tokens = [""]
    order.set({ column: -1, desc: false })
  }
  resetPaging(tokens, size, state, asc)
  void refresh(false)
}
function refreshTemplates(force: boolean) {
  if (!force && Date.now() - templatesAt < 60000) return
  const current = session()
  templatesAt = Date.now()
  void rpc<Source>({ List: "Templates" })
    .then((data) => {
      if (session() === current)
        templates.set(data.rows.filter(usable).sort((a, b) => sourceName(a).localeCompare(sourceName(b))))
    })
    .catch(() => {
      if (session() === current) templatesAt = 0
    })
}
export async function refresh(force = true) {
  const view = page()
  monitor.time.set(monitor.now())
  if (view === "Overview" || view === "Nodes") void loadNodes()
  if (view !== "Sandboxes" && view !== "Overview" && view !== "Workspace") {
    void loadResources()
    void loadContent()
    return
  }
  if (view === "Sandboxes") refreshTemplates(force)
  cancelReads()
  const read: AbortController = new host.AbortController()
  activeRead = read
  refreshing.set(true)
  try {
    const data = await rpc(
      view === "Workspace"
        ? { Sandbox: guestID() }
        : {
            Sandboxes: {
              limit: pageSize(),
              cursor: pageTokens().at(-1) || null,
              state: filter() === "All" ? null : filter().toLowerCase(),
              oldest: oldest(),
            },
          },
      read.signal,
    )
    if (read.signal.aborted) return
    endpoint.set(data.endpoint)
    try {
      labels.set(readLabels())
    } catch {
      labels.set({})
    }
    notice.set(
      data.notice || (data.unreachable ? "Partial results · " + data.unreachable + " unreachable" : ""),
    )
    error.set("")
    if (view === "Workspace") {
      if (data.rows.length) {
        workspace.set(data.rows[0])
        monitor.observe(data.rows)
        void loadContent()
      } else if (!data.unreachable) {
        openPage("Sandboxes")
        message.set("Sandbox is no longer listed")
      }
      return
    }
    if (data.next_token && pageTokens().includes(data.next_token)) throw Error("Repeated page cursor")
    nextToken.set(data.next_token || "")
    totalRunning.set(data.total_running)
    guests.set(data.rows)
    monitor.observe(data.rows)
    if (!data.unreachable) prune()
  } catch (e) {
    if (!read.signal.aborted) error.set("Refresh failed · " + String(e))
  } finally {
    if (activeRead === read) {
      activeRead = undefined
      refreshing.set(false)
    }
  }
}

export async function refreshMetrics() {
  if (page() !== "Sandboxes" || activeRead) return
  const ids = guests()
    .filter((g) => g.state === "running")
    .map((g) => g.sandboxID)
  if (!ids.length) return
  const read: AbortController = new host.AbortController()
  activeRead = read
  try {
    const result = await rpc({ Metrics: ids }, read.signal)
    if (read.signal.aborted) return
    if (result.notice) {
      message.set(result.notice)
      return
    }
    if (message().startsWith("Metrics unavailable")) message.set("")
    const samples = new Map(result.rows.map((g) => [g.sandboxID, g.metrics]))
    guests.set(guests().map((g) => ({ ...g, metrics: samples.get(g.sandboxID) })))
    monitor.observe(guests())
  } catch (e) {
    if (!read.signal.aborted) message.set("Metrics unavailable · " + String(e))
  } finally {
    if (activeRead === read) activeRead = undefined
  }
}

export async function openById(id: string) {
  if (!id || busy()) return
  const current = session()
  const view = page()
  busy.set(true)
  try {
    const result = await rpc({ Sandbox: id })
    if (session() !== current || page() !== view) return
    if (!result.rows[0]) throw Error("Sandbox not found")
    workspace.set(result.rows[0])
    monitor.observe(result.rows)
    openPage("Workspace", id)
  } catch (e) {
    if (session() === current && page() === view) message.set(String(e))
  } finally {
    busy.set(false)
  }
}

export function deadline(g: Guest) {
  const at = Date.parse((g.state === "paused" ? g.expiresAt : g.endAt) || "")
  return Number.isFinite(at) ? at : undefined
}
export function expiry(g: Guest) {
  const at = deadline(g)
  if (at == null) return "—"
  const minutes = Math.floor((at - Date.now()) / 60000)
  if (at <= Date.now()) return "Due"
  if (!minutes) return "<1m"
  if (minutes < 60) return minutes + "m"
  if (minutes < 1440) return Math.floor(minutes / 60) + "h " + (minutes % 60) + "m"
  return Math.floor(minutes / 1440) + "d " + Math.floor((minutes % 1440) / 60) + "h"
}
export const bytes = (n?: number) =>
  n == null ? "—" : n >= 1073741824 ? (n / 1073741824).toFixed(1) + " GiB" : Math.round(n / 1048576) + " MiB"
export const ratio = (a?: number, b?: number) => (a != null && b && b > 0 ? a / b : 0)
const field = (g: Guest, c: number) =>
  [display(g), g.state, g.metrics?.cpuUsedPct, g.metrics?.memUsed, deadline(g), g.metrics?.diskUsed][c]
export const visible = computed(() => {
  const needle = query().trim().toLowerCase(),
    { column, desc } = order()
  const rows = guests().filter(
    (g) =>
      (filter() === "All" || filter().toLowerCase() === g.state) &&
      [display(g), original(g), g.sandboxID, g.templateID, g.state].some((s) =>
        s?.toLowerCase().includes(needle),
      ),
  )
  if (column >= 0)
    rows.sort((a, b) => {
      const x = field(a, column),
        y = field(b, column)
      if (x == null || y == null) return Number(x == null) - Number(y == null)
      return (desc ? -1 : 1) * (typeof x === "number" ? x - Number(y) : x.localeCompare(String(y)))
    })
  return rows
})
export function sort(column: number) {
  order.set({ column, desc: order().column === column ? !order().desc : [2, 3, 5].includes(column) })
}
export function resetSelection(ids: Iterable<string> = []) {
  selection.set(new Set(ids))
  anchor = ""
}
export function selectNone() {
  resetSelection()
}
export function prune() {
  const ids = new Set(visible().map((g) => g.sandboxID))
  selection.set(new Set([...selection()].filter((id) => ids.has(id))))
  const active = editing() || snapshotID()
  if (page() === "Sandboxes" && active && !ids.has(active)) cancelEdit()
  if (!ids.has(cursor())) cursor.set("")
  if (!ids.has(anchor)) anchor = ""
}
export function toggle(id: string, shift = false) {
  const next = new Set(selection()),
    ids = visible().map((g) => g.sandboxID)
  const start = ids.indexOf(anchor),
    end = ids.indexOf(id)
  if (end < 0) return
  if (shift && start >= 0)
    ids.slice(Math.min(start, end), Math.max(start, end) + 1).forEach((key) => next.add(key))
  else if (next.has(id)) next.delete(id)
  else next.add(id)
  selection.set(next)
  anchor = id
  cursor.set(id)
}
export function jobs(action: Action): Job[] {
  return visible()
    .filter(
      (g) =>
        selection().has(g.sandboxID) &&
        (action === "Delete" || g.state === (action === "Resume" ? "paused" : "running")),
    )
    .map((g) => {
      const id = g.sandboxID
      return {
        id,
        request:
          action === "Delete"
            ? { Delete: ["Sandboxes", id] }
            : action === "Snapshot"
              ? { Capture: [id, ""] }
              : { [action]: id },
      }
    })
}
type Feedback = { kind: "pending" | "success" | "failure"; text: string; sandbox?: string }
export const feedback = signal<Feedback | null>(null)
export const working = signal<{ action: string; id: string } | null>(null)
export function report(kind: Feedback["kind"], text: string, sandbox?: string) {
  const item = { kind, text, sandbox }
  feedback.set(item)
  if (kind === "success")
    host.setTimeout(
      () => {
        if (feedback() === item) feedback.set(null)
      },
      sandbox ? 12000 : 6000,
    )
}
const verbs: Record<string, [string, string]> = {
  Pause: ["Pausing", "Paused"],
  Resume: ["Resuming", "Resumed"],
  Capture: ["Creating snapshot of", "Created snapshot of"],
  Delete: ["Deleting", "Deleted"],
  Timeout: ["Updating timeout for", "Updated timeout for"],
}
export async function execute(queue: Job[]) {
  if (busy() || !queue.length) return
  busy.set(true)
  retry.set([])
  message.set("")
  const failed: Job[] = []
  let last = "",
    result = ""
  const action = Object.keys(queue[0].request)[0]
  const [progress, done] = verbs[action]
  try {
    for (const [index, job] of queue.entries()) {
      working.set({ action, id: job.id })
      report(
        "pending",
        progress +
          " " +
          job.id +
          "…" +
          (queue.length > 1 ? " (" + (index + 1) + " of " + queue.length + ")" : ""),
      )
      try {
        const response = await mutate(job.request)
        result = response.notice || done + " " + job.id
      } catch (e) {
        last = String(e)
        failed.push(job)
      }
    }
    retry.set(failed)
    resetSelection(failed.map((j) => j.id))
    if (failed.length)
      report(
        "failure",
        (failed.length === 1 ? action + " failed for " + failed[0].id : failed.length + " actions failed") +
          " · " +
          last,
      )
    else report("success", queue.length === 1 ? result : done + " " + queue.length + " sandboxes")
    await refresh()
  } finally {
    working.set(null)
    busy.set(false)
  }
}
let lastLaunch = 0,
  lastSource = ""
export async function launch(template: string, timeout = 300, volume = "", path = "", shell = false) {
  if (busy()) return
  if (Date.now() - lastLaunch < 350 && template === lastSource && !volume && !shell && timeout === 300) return
  if (!template.trim() || !Number.isInteger(timeout) || timeout < 1 || timeout > 4294967295)
    throw Error("Choose a source and a positive timeout")
  if ((volume || path) && (!volume || !path.startsWith("/")))
    throw Error("Use a volume and an absolute mount path")
  busy.set(true)
  try {
    const name = templates().find((s) => sourceId(s) === template)
    working.set({ action: "Start", id: template })
    report("pending", "Launching sandbox from " + (name ? sourceName(name) : template) + "…")
    lastLaunch = Date.now()
    lastSource = template
    const result = await mutate({ Start: { template, timeout, volume, path } })
    if (templates().some((s) => sourceId(s) === template)) preferred.set(template)
    report(
      "success",
      result.created_id ? "Started " + result.created_id : result.notice || "Sandbox started",
      result.created_id,
    )
    cancelReads()
    resetPaging([""], pageSize())
    query.set("")
    order.set({ column: -1, desc: false })
    if (page() === "Sandboxes") await refresh(false)
    if (shell && result.created_id) {
      const id = result.created_id
      try {
        const guest = findGuest(id) || (await rpc({ Sandbox: id })).rows[0]
        shellFor(id, false, guest)
      } catch (e) {
        message.set("Unable to open shell · " + String(e))
      }
    }
  } catch (e) {
    lastLaunch = 0
    report("failure", "Launch failed · " + String(e))
    throw e
  } finally {
    working.set(null)
    busy.set(false)
  }
}

export const page = signal("Sandboxes"),
  guestID = signal(""),
  tab = signal("Overview")
export const nodes = signal<Row[]>([]),
  nodeError = signal(""),
  resources = signal<Row[]>([]),
  detail = signal(""),
  resourceError = signal("")
export const logQuery = signal(""),
  logSource = signal(""),
  logFiles = signal<string[]>([]),
  level = signal("All"),
  paused = signal(false)
export const selectedGuest = computed(() => findGuest(guestID()))
export const output = signal<Row[]>([]),
  outputError = signal(""),
  outputLoading = signal(false)
export const panelHeight = signal(0)
let contentVersion = 0,
  listVersion = 0,
  nodeVersion = 0
export async function mutate(request: object) {
  const start = Date.now()
  try {
    const result = await rpc(request)
    monitor.record(request, Date.now() - start, false, result.created_id)
    return result
  } catch (e) {
    monitor.record(request, Date.now() - start, true)
    throw e
  }
}
function shellFor(id: string, files: boolean, g = findGuest(id)) {
  if (!g || g.state !== "running") {
    message.set("Resume this sandbox to open a shell")
    return
  }
  monitor.event(id, "Terminal requested")
  host
    .aenvShell(id, credential, display(g), rpc, files, session().teamID)
    .catch((e: Error) => message.set(String(e)))
}
export function openPage(next: string, id = "") {
  if (next === "Shell" || next === "Files") {
    shellFor(id, next === "Files")
    return
  }
  cancelReads()
  cancelEdit()
  workspace.set(next === "Workspace" ? findGuest(id) : undefined)
  message.set("")
  if (feedback()?.kind === "success") feedback.set(null)
  listVersion++
  resources.set([])
  detail.set("")
  resourceError.set("")
  logSource.set(next === "AENV logs" ? id : "")
  logFiles.set([])
  page.set(next)
  guestID.set(id)
  selectTab(next === "AENV logs" ? "Logs" : "Overview")
  if (next === "Sandboxes" || next === "Overview" || next === "Nodes") void refresh(false)
  else void loadResources()
}
export function selectTab(name: string) {
  contentVersion++
  tab.set(name)
  output.set([])
  outputError.set("")
  outputLoading.set(false)
  logQuery.set("")
  level.set("All")
  paused.set(false)
  void loadContent()
}
export function chooseLogSource(id: string) {
  logSource.set(id)
  selectTab("Logs")
}
export async function loadContent() {
  const service = page() === "AENV logs"
  if (!service && (page() !== "Workspace" || tab() === "Events")) return
  if (paused()) return
  const kind = tab() === "Overview" ? "History" : tab()
  if (!service && kind !== "History" && selectedGuest()?.state === "paused") return
  const id = guestID(),
    ticket = ++contentVersion
  outputLoading.set(true)
  try {
    let node = ""
    if (service) {
      await loadNodes()
      if (ticket !== contentVersion || paused()) return
      if (nodeError()) throw Error(nodeError())
      const ready = nodes().find((n) => n.status === "ready")?.id || nodes()[0]?.id || ""
      if (!logSource()) logSource.set(ready)
      // Shared files are mounted on every runtime. Read just one copy.
      node = logFiles().includes(logSource()) ? ready : logSource()
      if (!node || !nodes().some((n) => n.id === node))
        throw Error("Log source unavailable. Select a reporting node.")
    }
    const reply = service ? await rpc<Row>("ServiceLogs", undefined, node) : await rpc<Row>({ [kind]: id })
    if (ticket !== contentVersion || paused()) return
    if (kind === "History") monitor.history(id, reply.rows)
    else if (service) {
      const source = (r: Row) => r.fields?.service || "node"
      const files = reply.log_sources ?? reply.rows.map(source)
      logFiles.set([...new Set(files.filter((name) => name !== "node"))])
      const container = (r: Row) => (source(r) === "node" ? node : source(r))
      output.set(
        reply.rows.filter((r) => container(r) === logSource()).map((r) => ({ ...r, container: logSource() })),
      )
    } else output.set(reply.rows)
    outputError.set(reply.notice)
  } catch (e) {
    if (ticket === contentVersion && !paused()) {
      if (service) output.set([])
      outputError.set(String(e))
    }
  } finally {
    if (ticket === contentVersion) outputLoading.set(false)
  }
}
export async function loadResources() {
  const kind = page()
  if (!["Templates", "Volumes", "Snapshots", "Teams"].includes(kind)) return
  const ticket = ++listVersion
  try {
    const data = await rpc<Row>(kind === "Teams" ? { Admin: "Teams" } : { List: kind })
    if (ticket !== listVersion) return
    resources.set(data.rows)
    resourceError.set(data.notice)
  } catch (e) {
    if (ticket === listVersion) resourceError.set(String(e))
  }
}
async function loadNodes() {
  if (!session().admin) return
  const ticket = ++nodeVersion
  try {
    // Use the browser's deployment prefix for the admin node overview.
    const response = await host.fetch("../nodes", {
      headers: { "X-API-Key": credential },
      redirect: "error",
      cache: "no-store",
      signal: host.AbortSignal.timeout(12000),
    })
    if (ticket !== nodeVersion) return
    if (response.status === 401 || response.status === 403) return logout()
    if (!response.ok) throw Error("Node request failed (HTTP " + response.status + ")")
    const rows: Row[] = await response.json()
    if (ticket !== nodeVersion) return
    if (!Array.isArray(rows)) throw Error("Invalid node response")
    nodes.set(monitor.observeNodes(rows))
    nodeError.set("")
  } catch (e) {
    if (ticket === nodeVersion) nodeError.set(String(e))
  }
}
