const fs = require("node:fs"),
  http = require("node:http"),
  path = require("node:path"),
  z = require("node:zlib")
const fixture = () =>
  Array.from({ length: 100 }, (_, i) => ({
    sandboxID: "sb-" + String(i).padStart(3, "0"),
    templateID: "python",
    metadata: {
      name: ["python-lab", "evaluation", "api-tests", "notebook", "training", "data-prep", "worker"][i % 7],
    },
    state: i % 5 === 4 ? "paused" : "running",
    endAt: new Date(Date.now() + 60000 * (i === 2 ? 4 : 30 + i)).toISOString(),
    cpuCount: 2,
    memoryMB: 1024,
    diskSizeMB: 2048,
    startedAt: new Date(Date.now() - 180000).toISOString(),
    metrics: {
      cpuUsedPct: (3 * i) % 100,
      memUsed: (56 + (i % 90)) * 1048576,
      memTotal: 1073741824,
      diskUsed: (i + 1) * 1048576,
      diskTotal: 2147483648,
    },
  }))
const site = async (options = {}) => {
  const guests = options.guests ?? fixture(),
    failures = new Set(),
    prefix = options.prefix ?? "/dashboard/"
  let unreachable = options.unreachable ?? 0
  const nodes = options.nodes ?? [
    {
      id: "node-east",
      version: "1.0",
      status: "ready",
      sandboxCount: 145,
      sandboxPausedCount: 18,
      metrics: {
        cpuPercent: 33,
        cpuCount: 16,
        allocatedCPU: 12,
        memoryUsedBytes: 14 * 2 ** 30,
        memoryTotalBytes: 32 * 2 ** 30,
        allocatedMemoryBytes: 18 * 2 ** 30,
        pausedAllocatedCPU: 2,
        pausedAllocatedMemoryBytes: 2 ** 30,
        disks: [
          { device: "sda", mountPoint: "/", usedBytes: 93 * 2 ** 30, totalBytes: 100 * 2 ** 30 },
          { device: "sda", mountPoint: "/other", usedBytes: 93 * 2 ** 30, totalBytes: 100 * 2 ** 30 },
        ],
      },
    },
    {
      id: "node-west",
      version: "1.0",
      status: "draining",
      sandboxCount: 35,
      sandboxPausedCount: 14,
      metrics: {
        cpuPercent: 81,
        cpuCount: 8,
        allocatedCPU: 8,
        memoryUsedBytes: 8 * 2 ** 30,
        memoryTotalBytes: 16 * 2 ** 30,
        allocatedMemoryBytes: 11 * 2 ** 30,
      },
    },
  ]
  const volumes = options.volumes ?? [
    { name: "shared", volumeID: "v1", sizeMB: 2048, mode: "rw", status: "ready" },
  ]
  const templates = options.templates ?? [
    { templateID: "tpl-base", names: ["base"] },
    { templateID: "tpl-dev", names: ["dev"] },
    { templateID: "tpl-pending", buildStatus: "building", names: ["pending"] },
  ]
  const snapshots = [
    { snapshotID: "snap-1", names: ["backup"], snapshotType: "distributed" },
    { snapshotID: "snap-2", snapshotType: "local" },
  ]
  const teams = [
    { id: "1", name: "Operations", slug: "admin", email: "", isAdmin: true },
    { id: "2", name: "Research", slug: "lab", email: "research@example.org", isAdmin: false },
  ]
  const keys = (options.keys || []).map((name, i) => ({
    name,
    id: String(i + 1),
    mask: { maskedValuePrefix: "aenv_", maskedValueSuffix: ["9b3a", "f82c", "e13f"][i] },
  }))
  const limits = { maxVcpu: 4, maxRamMb: 4096, maxLengthHours: 2 }
  const root = path.join(__dirname, "../dist/AENV"),
    assets = new Map(),
    calls = []
  const server = http.createServer(async (req, res) => {
    const url = new URL(req.url, "http://localhost"),
      rest = url.pathname.startsWith(prefix)
        ? url.pathname.slice(prefix.length)
        : url.pathname.replace(/^\/(dashboard\/)?/, ""),
      file = decodeURIComponent(rest) || "index.html"
    res.setHeader("Cache-Control", "no-store")
    res.setHeader("X-Frame-Options", "DENY")
    res.setHeader("X-Content-Type-Options", "nosniff")
    if (url.pathname === new URL("../nodes", "http://localhost" + prefix).pathname) {
      calls.push({ List: "Nodes", team: req.headers["x-team-id"] })
      if (req.headers["x-api-key"] !== "fixture" || options.admin === false) {
        res.writeHead(403)
        return res.end()
      }
      res.setHeader("Content-Type", "application/json")
      return res.end(JSON.stringify(nodes))
    }
    if (["session", "rpc"].includes(file) && req.headers["x-api-key"] !== "fixture") {
      res.writeHead(401)
      return res.end()
    }
    if (file === "session") {
      const teamID = req.headers["x-team-id"] || "1"
      return res.end(
        JSON.stringify({ teamID, admin: options.admin ?? true, slug: teamID === "1" ? "admin" : "lab" }),
      )
    }
    if (file === "rpc") {
      let body = ""
      for await (let part of req) body += part
      let query = JSON.parse(body)
      if (query === "ServiceLogs") {
        const node = url.searchParams.get("log_node")
        if (node) res.setHeader("X-Agentenv-Node-Id", node)
      }
      calls.push(query)
      res.setHeader("Content-Type", "application/json")
      if (failures.delete(JSON.stringify(query))) return res.end(JSON.stringify({ Err: "test failure" }))
      const guest = guests.find((g) => g.sandboxID === (query.Pause || query.Resume || query.Delete?.[1]))
      if (guest && query.Delete) guests.splice(guests.indexOf(guest), 1)
      else if (guest) guest.state = query.Pause ? "paused" : "running"
      let created_id = query.Start ? "sb-" + guests.length : null
      if (created_id)
        guests.unshift({ sandboxID: created_id, templateID: query.Start.template, state: "running" })
      let rows =
        {
          Templates: templates,
          Snapshots: snapshots,
          Volumes: volumes,
        }[query.List] || []
      let next_token, total_running
      if (query.Sandboxes) {
        const { limit, cursor, state, oldest } = query.Sandboxes
        const start = Number(cursor || 0)
        const filtered = guests.filter((g) => !state || state === g.state)
        if (oldest) filtered.reverse()
        rows = filtered.slice(start, start + limit)
        if (start + limit < filtered.length) next_token = String(start + limit)
        if (!unreachable && state !== "paused")
          total_running = filtered.filter((g) => g.state === "running").length
      }
      if (query.Sandbox) rows = guests.filter((g) => g.sandboxID === query.Sandbox)
      if (query.Metrics) rows = guests.filter((g) => query.Metrics.includes(g.sandboxID))
      if (query.Admin) {
        const a = query.Admin
        if (a === "Teams") rows = teams
        if (a.Team) rows = [{ team: teams.find((t) => t.id === a.Team), keys, limits }]
        if (a.CreateTeam) {
          created_id = String(teams.length + 1)
          teams.push({ ...a.CreateTeam, id: created_id, isAdmin: false })
        }
        if (a.UpdateTeam)
          Object.assign(
            teams.find((t) => t.id === a.UpdateTeam.id),
            a.UpdateTeam,
          )
        if (a.SetAdmin) teams.find((t) => t.id === a.SetAdmin[0]).isAdmin = a.SetAdmin[1]
        if (a.Limits) {
          for (const [k, field] of Object.entries({
            cpu: "maxVcpu",
            ram: "maxRamMb",
            hours: "maxLengthHours",
          }))
            if (k in a.Limits) limits[field] = a.Limits[k]
        }
        if (a.CreateKey) {
          keys.push({
            id: "kid",
            name: a.CreateKey[1],
            mask: { maskedValuePrefix: "abc", maskedValueSuffix: "xyz" },
          })
          rows = [{ key: "one-time-test-value" }]
        }
        if (a.RevokeKey) keys.splice(0, 1)
      }
      if (query.History)
        rows =
          (typeof options.history === "function" ? options.history() : options.history) ??
          Array.from({ length: 60 }, (_, i) => ({
            timestampUnix: Math.floor(Date.now() / 1000) - (60 - i) * 15,
            cpuUsedPct: (Math.sin(i / 5) + 1) * 24 + 8 + (i % 7),
            memUsed: (20 + i / 2) * 1048576,
            memTotal: 128 * 1048576,
            diskUsed: 100 + i,
            diskTotal: 900,
          }))
      if (query.Processes) rows = [{ pid: 50, command: "python3" }]
      if (query.Network) rows = [{ domain: "lab.example", allowInternetAccess: true, denyOut: ["private"] }]
      if (query === "ServiceLogs" || query.Logs)
        rows = options.logs ?? [
          {
            timestamp: new Date().toISOString(),
            level: "info",
            message: query.Logs ? "guest alive" : "node alive",
            fields: { component: "watcher" },
          },
          { level: "error", message: "test error", fields: { code: 503 } },
        ]
      if (query.Files)
        rows =
          query.Files.path === "/"
            ? [{ name: "home", kind: "dir" }]
            : query.Files.preview
              ? []
              : [{ name: "sample.txt", kind: "file" }]
      return res.end(
        JSON.stringify({
          Ok: {
            endpoint: "fixture",
            log_sources: query === "ServiceLogs" ? options.logSources : undefined,
            notice: query.Files?.preview ? "sample text" : "",
            rows,
            created_id,
            next_token,
            total_running,
            unreachable: query.Sandboxes || query.Sandbox ? unreachable : 0,
          },
        }),
      )
    }
    if (!assets.has(file)) {
      const p = path.resolve(root, file)
      if (!p.startsWith(root + "/") || !fs.existsSync(p) || !fs.statSync(p).isFile()) {
        res.writeHead(404)
        return res.end()
      }
      assets.set(file, z.gzipSync(fs.readFileSync(p), { level: 6 }))
    }
    let bytes = assets.get(file)
    res.writeHead(200, {
      "Content-Type":
        {
          js: "text/javascript",
          mjs: "text/javascript",
          wasm: "application/wasm",
          html: "text/html",
          json: "application/json",
          css: "text/css",
        }[file.split(".").pop()] || "application/octet-stream",
      "Content-Encoding": "gzip",
      "Content-Length": bytes.length,
    })
    res.end(bytes)
  })
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve))
  return {
    base: "http://127.0.0.1:" + server.address().port + prefix,
    server,
    calls,
    assets,
    failures,
    nodes,
    guests,
    volumes,
    get unreachable() {
      return unreachable
    },
    set unreachable(value) {
      unreachable = value
    },
  }
}
const launch = () => require("playwright").chromium.launch({ executablePath: process.env.CHROMIUM_PATH })
if (require.main === module) site().then((s) => console.log(s.base, "  API key = fixture"))
module.exports = { site, launch, setup }

async function setup(t, { height = 900, login = true, ...options } = {}) {
  const s = await site(options)
  t.after(() => s.server.close())
  const b = await launch()
  t.after(() => b.close())
  const p = await b.newPage({ viewport: { width: 1280, height } })
  p.setDefaultTimeout(4500)
  if (login) await p.addInitScript(() => localStorage.setItem("aenv.dashboard.api-key", "fixture"))
  const errors = []
  p.on("pageerror", (e) => errors.push(String(e)))
  const click = (name, options) =>
    p
      .locator('[role=button][aria-label="' + name + '"],[role=checkbox][aria-label="' + name + '"]')
      .filter({ visible: true })
      .last()
      .click(options)
  const wait = (text) => p.getByText(text, { exact: true }).first().waitFor()
  const waitCall = async (predicate, after = 0) => {
    for (let i = 0; i < 100; i++) {
      if (s.calls.slice(after).some(predicate)) return
      await p.waitForTimeout(50)
    }
    throw Error("Missing RPC " + predicate)
  }
  const openWorkspace = async (id) => {
    await click("Actions " + id)
    await p.getByRole("menuitem", { name: "Open workspace", exact: true }).click()
    await wait("Session events")
  }
  return { s, p, click, wait, waitCall, openWorkspace, errors }
}
