import { signal } from "nsh"
import type { Guest } from "./inventory"

export type Row = Record<string, any>
export type Reading = (number | undefined)[]
export type History = Map<number, Reading>
export const now = () => Math.floor(Date.now() / 1000)
export const windowSeconds = 900
export const time = signal(now())
export const percentage = (used?: number, total?: number) =>
  used != null && used >= 0 && total && total > 0 ? (100 * used) / total : undefined
export const readings = (m?: Row): Reading => [
  m?.cpuUsedPct,
  percentage(m?.memUsed, m?.memTotal),
  percentage(m?.diskUsed, m?.diskTotal),
]
export const series = new Map<string, History>()
export const clusterHistory: History = new Map()
export const nodeHistory = new Map<string, History>()
export const revision = signal(0)
export const events = signal<{ at: number; id: string; description: string }[]>([])
const states = new Map<string, string>()
let previous = new Map<string, Row>()
let previousTime = 0
const counts: { at: number; ok: number; fail: number }[] = []
const actions: { at: number; ms: number; failed: boolean }[] = []
export function event(id: string, description: string) {
  events.set([{ id, description, at: now() }, ...events()].slice(0, 512))
}
export function record(request: Row, ms: number, failed: boolean, created?: string) {
  const [action, value] = Object.entries(request)[0]
  const id =
    action === "Start"
      ? created
      : action === "Delete"
        ? value[0] === "Sandboxes" && value[1]
        : ["Timeout", "Capture"].includes(action)
          ? value[0]
          : ["Pause", "Resume"].includes(action) && value
  if (id) event(id, action + (failed ? " failed" : " completed") + " · " + ms + " ms")
  actions.unshift({ at: now(), ms, failed })
  if (actions.length > 4096) actions.pop()
  revision.set(revision() + 1)
}
export function activity() {
  revision()
  const cutoff = time() - windowSeconds
  const samples = actions.filter((x) => x.at >= cutoff)
  const totals = counts
    .filter((x) => x.at >= cutoff)
    .reduce((a, x) => ({ ok: a.ok + x.ok, fail: a.fail + x.fail }), { ok: 0, fail: 0 })
  return {
    ...totals,
    failed: samples.filter((x) => x.failed).length,
    count: samples.length,
    ms: samples.length ? Math.round(samples.reduce((n, x) => n + x.ms, 0) / samples.length) : undefined,
  }
}
function trim(history: History, at: number) {
  for (const t of history.keys()) if (t < at - windowSeconds || t > at) history.delete(t)
}
function insert(id: string, m: Row | undefined, at: number) {
  const stamp = m?.timestampUnix ?? at
  if (stamp < at - windowSeconds || stamp > at) return
  const h = series.get(id) ?? new Map()
  h.set(stamp, readings(m))
  series.set(id, h)
}
export function history(id: string, rows: Row[]) {
  const at = now()
  for (const m of rows) if (Number.isInteger(m.timestampUnix)) insert(id, m, at)
  revision.set(revision() + 1)
}
export function observe(guests: Guest[]) {
  const at = now()
  time.set(at)
  for (const [key, h] of series) {
    trim(h, at)
    if (!h.size) {
      series.delete(key)
      states.delete(key)
    }
  }
  const changes = []
  for (const g of guests) {
    const id = g.sandboxID,
      old = states.get(id)
    if (old !== g.state)
      changes.push({
        id,
        at,
        description: old ? "State changed · " + old + " → " + g.state : "First observed · " + g.state,
      })
    states.set(id, g.state)
    insert(id, g.metrics, at)
  }
  if (changes.length) events.set([...changes.reverse(), ...events()].slice(0, 512))
  revision.set(revision() + 1)
}
export function summarize(nodes: Row[]) {
  const alerts: { id: string; title: string }[] = []
  let ready = 0,
    running = 0,
    paused = 0,
    reporting = 0
  const usage = [0, 0, 0],
    capacity = [0, 0, 0]
  for (const n of nodes) {
    const m = n.metrics ?? {}
    const alert = (title: string) => alerts.push({ id: n.id, title })
    if (n.status === "ready") ready++
    else alert("Node status · " + n.status)
    if (!["ready", "draining"].includes(n.status)) continue
    if (Number.isSafeInteger(n.sandboxCount) && Number.isSafeInteger(n.sandboxPausedCount)) {
      running += n.sandboxCount
      paused += n.sandboxPausedCount
      reporting++
    } else alert("Incomplete sandbox counts")
    function check(label: string, p?: number) {
      if (p != null && p >= 90) alert(label + " · " + Math.round(p) + "%")
    }
    function add(i: number, label: string, used: number, total: number) {
      const pct = percentage(used, total)
      if (pct == null || !Number.isFinite(pct)) return false
      check(label, pct)
      usage[i] += used
      capacity[i] += total
      return true
    }
    const cpu = add(0, "CPU", m.cpuPercent == null ? NaN : (m.cpuPercent * m.cpuCount) / 100, m.cpuCount)
    const ram = add(1, "Memory", m.memoryUsedBytes, m.memoryTotalBytes)
    if (!cpu || !ram) alert("Incomplete capacity data")
    check("CPU allocated", percentage(m.allocatedCPU, m.cpuCount))
    check("Memory allocated", percentage(m.allocatedMemoryBytes, m.memoryTotalBytes))
    const seen = new Set()
    for (const disk of m.disks ?? []) {
      if (disk.device && seen.has(disk.device)) continue
      seen.add(disk.device)
      add(2, "Disk " + disk.mountPoint, disk.usedBytes, disk.totalBytes)
    }
  }
  return {
    alerts,
    ready,
    running,
    paused,
    reporting,
    usage,
    capacity,
    values: usage.map((v, i) => percentage(v, capacity[i])),
  }
}
export const cluster = signal(summarize([]))
export function observeNodes(nodes: Row[]) {
  const at = now(),
    data = summarize(nodes)
  let ok = 0,
    fail = 0
  const next = new Map<string, Row>()
  const samples = nodes.map((n) => {
    const old = previous.get(n.id)
    const readings = summarize([n])
    const history = nodeHistory.get(n.id) ?? new Map<number, Reading>()
    if (old && old.serviceInstanceID !== n.serviceInstanceID) history.clear()
    trim(history, at)
    history.set(at, [
      ...readings.values,
      readings.reporting ? n.sandboxCount : undefined,
      readings.reporting ? n.sandboxPausedCount : undefined,
    ])
    nodeHistory.set(n.id, history)
    next.set(n.id, n)
    if (
      n.createSuccesses != null &&
      n.createFails != null &&
      old &&
      old.serviceInstanceID === n.serviceInstanceID &&
      at >= previousTime &&
      at - previousTime <= 45 &&
      n.createSuccesses >= old.createSuccesses &&
      n.createFails >= old.createFails
    ) {
      ok += n.createSuccesses - old.createSuccesses
      fail += n.createFails - old.createFails
    }
    return { ...n, readings }
  })
  for (const id of nodeHistory.keys()) if (!next.has(id)) nodeHistory.delete(id)
  previous = next
  previousTime = at
  while (counts.length && counts[0].at < at - windowSeconds) counts.shift()
  if (ok + fail) counts.push({ at, ok, fail })
  trim(clusterHistory, at)
  clusterHistory.set(at, data.values)
  cluster.set(data)
  time.set(at)
  revision.set(revision() + 1)
  return samples
}

export function reset() {
  series.clear()
  clusterHistory.clear()
  nodeHistory.clear()
  states.clear()
  previous.clear()
  previousTime = 0
  actions.length = 0
  counts.length = 0
  events.set([])
  cluster.set(summarize([]))
  revision.set(revision() + 1)
}
