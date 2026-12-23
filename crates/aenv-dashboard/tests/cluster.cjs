const test = require("node:test")
const assert = require("node:assert/strict")
const { site, launch } = require("./fixture.js")
const GiB = 2 ** 30

test("Cluster overview weights capacity, deduplicates disks and reports alerts", async (t) => {
  const s = await site({
    nodes: [
      {
        id: "node-a",
        status: "ready",
        sandboxCount: 3,
        serviceInstanceID: "a1",
        createSuccesses: 10,
        createFails: 0,
        metrics: {
          cpuPercent: 50,
          cpuCount: 4,
          allocatedCPU: 2,
          memoryUsedBytes: 4 * GiB,
          memoryTotalBytes: 8 * GiB,
          allocatedMemoryBytes: 6 * GiB,
          disks: [
            { device: "sda", mountPoint: "/", usedBytes: 90 * GiB, totalBytes: 100 * GiB },
            { device: "sda", mountPoint: "/duplicate", usedBytes: 90 * GiB, totalBytes: 100 * GiB },
          ],
        },
      },
      {
        id: "node-b",
        status: "ready",
        sandboxCount: 2,
        serviceInstanceID: "b1",
        createSuccesses: 5,
        createFails: 5,
        metrics: {
          cpuPercent: 100,
          cpuCount: 1,
          allocatedCPU: 0,
          memoryUsedBytes: 1 * GiB,
          memoryTotalBytes: 1 * GiB,
          allocatedMemoryBytes: 0,
          disks: [{ device: "sdb", mountPoint: "/data", usedBytes: 10 * GiB, totalBytes: 20 * GiB }],
        },
      },
      {
        id: "node-c",
        status: "draining",
        sandboxCount: 1,
        serviceInstanceID: "c1",
        metrics: {
          cpuPercent: 80,
          cpuCount: 5,
          allocatedCPU: 1,
          memoryUsedBytes: 2 * GiB,
          memoryTotalBytes: 10 * GiB,
          allocatedMemoryBytes: 1 * GiB,
        },
      },
      {
        id: "node-d",
        status: "notready",
        sandboxCount: 0,
        serviceInstanceID: "d1",
        metrics: {
          cpuPercent: 100,
          cpuCount: 8,
          allocatedCPU: 8,
          memoryUsedBytes: 8 * GiB,
          memoryTotalBytes: 8 * GiB,
          allocatedMemoryBytes: 8 * GiB,
        },
      },
      {
        id: "node-e",
        status: "ready",
        sandboxCount: 0,
        serviceInstanceID: "e1",
        metrics: { cpuPercent: 0, cpuCount: 2, allocatedCPU: 0 },
      },
    ],
  })
  t.after(() => s.server.close())
  const b = await launch()
  t.after(() => b.close())
  const p = await b.newPage({ viewport: { width: 1280, height: 900 } })
  const errors = []
  p.on("pageerror", (e) => errors.push(String(e)))
  p.setDefaultTimeout(4000)
  const waitCall = async (predicate, after = 0) => {
    for (let i = 0; i < 80; i++) {
      if (s.calls.slice(after).some(predicate)) return
      await p.waitForTimeout(50)
    }
    throw Error("Missing RPC " + predicate)
  }
  const text = (value) => p.getByText(value, { exact: true }).first().waitFor()
  await p.addInitScript(() => localStorage.setItem("aenv.dashboard.api-key", "fixture"))
  await p.goto(s.base)
  await p.getByRole("button", { name: "Overview", exact: true }).click()
  await text("Cluster overview")

  // Ready count excludes non-ready nodes; weighted usage includes draining nodes
  // and skips node-d while node-e still contributes its CPU capacity.
  await text("3 / 5")
  await text("58%")
  await text("37%")
  await text("83%")
  await text("12 cores")
  await text("7.0 GiB / 19.0 GiB")
  await text("100.0 GiB / 120.0 GiB")

  for (const alert of [
    "node-a · Disk / · 90%",
    "node-b · CPU · 100%",
    "node-b · Memory · 100%",
    "node-c · Node status · draining",
    "node-d · Node status · notready",
    "node-e · Incomplete capacity data",
  ]) {
    await text(alert)
  }
  assert(!(await p.locator("body").innerText()).includes("Disk /duplicate"))
  await text("0 attempts")

  // Counter deltas between consecutive readings from the same node instance
  // drive the creation failure rate.
  let before = s.calls.length
  s.nodes[0].createSuccesses = 12
  s.nodes[0].createFails = 1
  await p.getByRole("button", { name: "Refresh", exact: true }).click()
  await waitCall((q) => q.List === "Nodes", before)
  await text("3 attempts")
  await text("33%")

  // A new service instance resets counters instead of producing a negative or
  // cross-instance delta.
  before = s.calls.length
  s.nodes[0].serviceInstanceID = "a2"
  s.nodes[0].createSuccesses = 20
  s.nodes[0].createFails = 20
  await p.getByRole("button", { name: "Refresh", exact: true }).click()
  await waitCall((q) => q.List === "Nodes", before)
  await p.waitForTimeout(150)
  await text("3 attempts")
  await text("33%")
  assert.deepEqual(errors, [])
})

test("Partial cluster listings warn and keep the open workspace", async (t) => {
  const s = await site()
  t.after(() => s.server.close())
  const b = await launch()
  t.after(() => b.close())
  const p = await b.newPage({ viewport: { width: 1280, height: 800 } })
  p.setDefaultTimeout(4000)
  const waitCall = async (predicate, after = 0) => {
    for (let i = 0; i < 80; i++) {
      if (s.calls.slice(after).some(predicate)) return
      await p.waitForTimeout(50)
    }
    throw Error("Missing RPC " + predicate)
  }
  const text = (value) => p.getByText(value, { exact: true }).first().waitFor()
  await p.addInitScript(() => localStorage.setItem("aenv.dashboard.api-key", "fixture"))
  await p.goto(s.base)
  await text("100 shown")
  await p.locator("input").first().fill("sb-003")
  await text("1 shown")
  await p.mouse.click(600, 355)
  await text("Session events")

  // A partial refresh must not treat an absent sandbox as deleted.
  const index = s.guests.findIndex((g) => g.sandboxID === "sb-003")
  s.guests.splice(index, 1)
  s.unreachable = 2
  let before = s.calls.length
  await p.getByRole("button", { name: "Refresh", exact: true }).click()
  await waitCall((q) => q.List === "Sandboxes", before)
  await text("Partial results · 2 unreachable")
  assert(await p.getByText("Session events", { exact: true }).isVisible())

  // A complete refresh can now report that the sandbox is gone.
  s.unreachable = 0
  before = s.calls.length
  await p.getByRole("button", { name: "Refresh", exact: true }).click()
  await waitCall((q) => q.List === "Sandboxes", before)
  await text("Sandbox is no longer listed")
  await p.getByRole("button", { name: "Sandboxes", exact: true }).waitFor()
})
