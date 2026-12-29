const test = require("node:test")
const assert = require("node:assert/strict")
const { setup } = require("./fixture.js")
const GiB = 2 ** 30

test("Cluster overview weights capacity, deduplicates disks and reports alerts", async (t) => {
  const {
    s,
    p,
    wait: text,
    waitCall,
    errors,
  } = await setup(t, {
    nodes: [
      {
        id: "node-a",
        status: "ready",
        sandboxCount: 3,
        sandboxPausedCount: 4,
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
        sandboxPausedCount: 1,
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
        sandboxPausedCount: 2,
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
        status: "unhealthy",
        sandboxCount: 99,
        sandboxPausedCount: 99,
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
        sandboxPausedCount: 0,
        serviceInstanceID: "e1",
        metrics: { cpuPercent: 0, cpuCount: 2, allocatedCPU: 0 },
      },
    ],
  })
  await p.goto(s.base)
  await p.getByRole("button", { name: "Overview", exact: true }).click()
  await text("Cluster overview")

  // Ready count excludes non-ready nodes; weighted usage includes draining nodes
  // and skips node-d while node-e still contributes its CPU capacity.
  await text("3 / 5")
  await text("6 / 7")
  await text("All teams · 4 of 5 nodes")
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
    "node-d · Node status · unhealthy",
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
  s.nodes[0].sandboxCount = 100000
  s.nodes[0].serviceInstanceID = "a2"
  s.nodes[0].createSuccesses = 20
  s.nodes[0].createFails = 20
  await p.getByRole("button", { name: "Refresh", exact: true }).click()
  await waitCall((q) => q.List === "Nodes", before)
  await text("100003 / 7")
  await text("3 attempts")
  await text("33%")
  assert.deepEqual(errors, [])
})

test("Partial cluster listings warn and keep the open workspace", async (t) => {
  const { s, p, wait: text, waitCall } = await setup(t, { height: 800 })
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
  await waitCall((q) => q.Sandbox === "sb-003", before)
  await text("Partial results · 2 unreachable")
  assert(await p.getByText("Session events", { exact: true }).isVisible())

  // A complete refresh can now report that the sandbox is gone.
  s.unreachable = 0
  before = s.calls.length
  await p.getByRole("button", { name: "Refresh", exact: true }).click()
  await waitCall((q) => q.Sandbox === "sb-003", before)
  await text("Sandbox is no longer listed")
  await p.getByRole("button", { name: "Sandboxes", exact: true }).waitFor()
})

test("Cluster totals span teams and ignore the active inventory filter", async (t) => {
  const { s, p, click, wait, errors } = await setup(t, { prefix: "/agentenv/dashboard/" })
  await p.goto(s.base)
  await wait("100 shown")
  await click("Teams")
  await click("Switch to Research")
  await wait("Team · lab")
  await click("Filter Paused")
  await wait("20 shown")
  await click("Overview")
  await wait("180 / 32")
  await wait("All teams · all nodes")
  assert.equal(s.calls.find((q) => q.List === "Nodes").team, undefined)
  s.nodes.length = 0
  await click("Refresh")
  await wait("No reporting nodes")
  assert.equal(await p.getByText("180 / 32").count(), 0)
  assert.deepEqual(errors, [])
})

test("Nodes show capacity, selected history and logs for the requested node", async (t) => {
  const { s, p, wait, click, errors } = await setup(t, { prefix: "/cluster/dashboard/" })
  const shots = __dirname + "/../target/screens/"
  require("node:fs").mkdirSync(shots, { recursive: true })
  const capture = (name) => p.screenshot({ path: shots + name + ".png" })
  await p.goto(s.base)
  await wait("100 shown")
  await click("Nodes")
  for (const label of ["44%", "93%", "50%", "18", "14", "Running", "Paused"]) await wait(label)
  await click("Sort Memory")
  await capture("nodes")
  await click("Inspect node-east")
  await wait("Scale 0–145")
  await wait("93.0 GiB / 100.0 GiB")
  await wait("145 running")
  // Move the sample clock forward without triggering any extra background polling.
  await p.clock.setFixedTime(new Date(Date.now() + 20000))
  s.nodes[0].sandboxCount = 120
  await click("Refresh")
  await wait("120 running")
  await wait("Scale 0–145")
  await capture("node-detail")
  s.nodes[0].sandboxCount = 45
  s.nodes[0].serviceInstanceID = "restarted"
  await click("Refresh")
  await wait("Scale 0–45")
  await click("View logs")
  await wait("[node-east / node]")
  await click("Select node")
  await p.getByRole("menuitem", { name: "node-west" }).click()
  await wait("[node-west / node]")
  await capture("node-logs")
  assert.equal(await p.getByText("[node-east / node]").count(), 0)
  s.nodes.pop()
  await click("Refresh")
  await wait("Error: Log source unavailable. Select a reporting node.")
  assert.deepEqual(errors, [])
})
