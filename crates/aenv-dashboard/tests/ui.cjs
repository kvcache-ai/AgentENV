const { site, launch } = require("./fixture.js")
const assert = require("node:assert/strict")
const test = require("node:test")

const setup = async (t, options) => {
  const s = await site(options)
  t.after(() => s.server.close())
  const b = await launch()
  t.after(() => b.close())
  const p = await b.newPage({ viewport: { width: 1280, height: 900 } })
  p.setDefaultTimeout(4500)
  await p.addInitScript(() => localStorage.setItem("aenv.dashboard.api-key", "fixture"))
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

test("Clear selection resets the shift-select anchor and retried deletions warn", async (t) => {
  const { s, p, click, wait, waitCall, errors } = await setup(t)
  await p.goto(s.base)
  await wait("50 shown")
  await click("Select sb-000")
  await click("Clear selection")
  await click("Select sb-003", { modifiers: ["Shift"] })
  await wait("1 selected")

  await p.locator("input").first().fill("sb-003")
  await wait("1 shown")
  s.failures.add(JSON.stringify({ Delete: ["Sandboxes", "sb-003"] }))
  await click("Delete (1)")
  await click("Confirm")
  await wait("Retry failed")
  const before = s.calls.length
  await click("Retry failed")
  const dialog = p.getByRole("dialog")
  await dialog.getByText(/Deletion is permanent/).waitFor()
  await click("Cancel")
  assert.equal(s.calls.slice(before).filter((q) => q.Delete).length, 0)
  assert.deepEqual(errors, [])
})

test("Keyboard activation on focused controls does not trigger row shortcuts", async (t) => {
  const { s, p, wait, waitCall, errors } = await setup(t)
  await p.goto(s.base)
  await wait("50 shown")
  await p.keyboard.press("ArrowDown")
  const refresh = p.getByRole("button", { name: "Refresh", exact: true }).first()
  await refresh.focus()
  const before = s.calls.length
  await p.keyboard.press("Enter")
  await waitCall((q) => q.Sandboxes, before)
  await wait("50 shown")
  assert.equal(await p.getByText("Session events", { exact: true }).count(), 0)
  assert.deepEqual(errors, [])
})

test("Partial refreshes keep selection; complete refreshes prune it", async (t) => {
  const { s, p, click, wait, waitCall, errors } = await setup(t)
  await p.goto(s.base)
  await wait("50 shown")
  await p.locator("input").first().fill("sb-003")
  await wait("1 shown")
  await click("Select sb-003")
  await wait("1 selected")
  const index = s.guests.findIndex((g) => g.sandboxID === "sb-003")
  s.guests.splice(index, 1)
  s.unreachable = 1
  let before = s.calls.length
  await click("Refresh")
  await waitCall((q) => q.Sandboxes, before)
  await wait("Partial results · 1 unreachable")
  await wait("1 selected")
  s.unreachable = 0
  before = s.calls.length
  await click("Refresh")
  await waitCall((q) => q.Sandboxes, before)
  await wait("No matches")
  await p.waitForFunction(() => !document.body.innerText.includes("1 selected"))
  assert.deepEqual(errors, [])
})

test("Resuming reloads live tabs and paused sandboxes disable shell and files", async (t) => {
  const { s, p, click, wait, waitCall, openWorkspace, errors } = await setup(t)
  await p.goto(s.base)
  await wait("50 shown")
  await openWorkspace("sb-000")
  await click("Processes")
  await wait("python3")
  await click("Pause")
  await wait("Paused sb-000")
  await wait("Resume this sandbox to inspect live data.")
  const before = s.calls.length
  await click("Resume")
  await wait("Resumed sb-000")
  await waitCall((q) => q.Processes === "sb-000", before)
  await wait("python3")

  await click("Back")
  await p.locator("input").first().fill("sb-004")
  await wait("1 shown")
  await openWorkspace("sb-004")
  for (const name of ["Shell", "Files"]) {
    const button = p.getByRole("button", { name, exact: true })
    assert.equal(await button.getAttribute("aria-disabled"), "true")
  }
  assert.equal(await p.locator("#shells").count(), 0)
  assert.deepEqual(errors, [])
})

test("Charts keep every point and break on gaps; numeric columns sort decimals", async (t) => {
  const history = () => {
    const now = Math.floor(Date.now() / 1000)
    const point = (offset) => ({
      timestampUnix: now + offset,
      cpuUsedPct: 50,
      memUsed: 64 * 1048576,
      memTotal: 128 * 1048576,
      diskUsed: 400,
      diskTotal: 900,
    })
    return [
      ...Array.from({ length: 5 }, (_, i) => point(-300 + i * 15)),
      ...Array.from({ length: 5 }, (_, i) => point(-100 + i * 15)),
    ]
  }
  const volumes = [
    { name: "decimal-high", volumeID: "v9", sizeMB: 9.5, mode: "rw", status: "ready" },
    { name: "decimal-low", volumeID: "v10", sizeMB: 9.25, mode: "rw", status: "ready" },
    { name: "ten", volumeID: "v2", sizeMB: 10, mode: "rw", status: "ready" },
  ]
  const { s, p, click, wait, openWorkspace, errors } = await setup(t, { history, volumes })
  await p.goto(s.base)
  await wait("50 shown")
  await openWorkspace("sb-000")
  const charts = await p.locator("img").evaluateAll((images) =>
    images
      .map((image) => image.src)
      .filter((src) => src.startsWith("data:image/svg+xml,"))
      .map((src) => decodeURIComponent(src.slice("data:image/svg+xml,".length)))
      .filter((svg) => svg.includes('width="300" height="80"')),
  )
  assert.equal(charts.length, 3)
  for (const svg of charts) {
    const circles = (svg.match(/<circle/g) || []).length
    assert(circles >= 10 && circles <= 12, svg)
    const path = svg.match(/<path d="([^"]+)" fill="none"/)[1]
    assert((path.match(/M/g) || []).length >= 2, path)
  }
  await click("Back")
  await click("Volumes")
  await wait("decimal-low")
  await click("Sort MiB")
  const order = await p
    .locator('[role=button][aria-label^="Inspect v"]')
    .evaluateAll((items) => items.map((item) => item.ariaLabel))
  assert.deepEqual(order, ["Inspect v10", "Inspect v9", "Inspect v2"])
  assert.deepEqual(errors, [])
})

test("Log lines preserve microseconds, target and searchable fields", async (t) => {
  const { s, p, click, wait, errors } = await setup(t, {
    logs: [
      {
        timestamp: "2026-12-23T00:44:44.131833+00:00",
        level: "info",
        message: "image cache maintenance pass complete",
        fields: {
          service: "node",
          target: "agentenv::image::cache::service",
          reclaimed: 0,
          freed_bytes: 0,
          retained: 44,
        },
      },
      { level: "WARN", message: "retrying", fields: { service: "gateway" } },
    ],
  })
  await p.goto(s.base)
  await click("AENV logs")
  const line =
    "2026-12-23T00:44:44.131833Z  INFO agentenv::image::cache::service: " +
    "image cache maintenance pass complete reclaimed=0 freed_bytes=0 retained=44"
  await p.getByLabel(line, { exact: true }).waitFor()
  await wait("[gateway]")
  const search = p.getByRole("textbox").first()
  await search.fill("target=agentenv")
  await wait("1 entry · Newest first")
  await wait("image cache maintenance pass complete")
  await search.fill("retained=44")
  await click("Warn")
  await wait("No matching log entries")
  await search.fill("")
  await p.getByText("retrying", { exact: true }).filter({ visible: true }).waitFor()
  assert.deepEqual(errors, [])
})

test("Terminal connects under the deployment prefix, reconnects after a drop and closes on shell exit", async (t) => {
  const { s, p, click, wait, openWorkspace, errors } = await setup(t, {
    prefix: "/agentenv/dashboard/",
  })
  const urls = []
  let socket
  await p.routeWebSocket("**/agentenv/dashboard/rpc", (ws) => {
    socket = ws
    urls.push(ws.url())
    ws.onMessage((data) => {
      if (typeof data === "string" && data.includes("Terminal")) ws.send(Buffer.from("ready $ "))
    })
  })
  await p.goto(s.base)
  await wait("50 shown")
  await openWorkspace("sb-000")
  await click("Shell")
  await p.locator("#shells").getByText("Connected").waitFor()
  await p.waitForFunction(() => document.querySelector("#shells .xterm-rows")?.textContent.includes("ready"))
  assert.equal(urls.length, 1)
  assert(urls[0].endsWith("/agentenv/dashboard/rpc"))
  const panel = p.locator("#shells")
  const statusColor = () => panel.locator(".status").evaluate((el) => getComputedStyle(el).color)
  assert.equal(await statusColor(), "rgb(112, 214, 166)")
  await socket.close({ code: 1011, reason: "connection lost" })
  await panel.getByText("Disconnected").waitFor()
  assert.equal(await statusColor(), "rgb(255, 148, 143)")
  await panel.getByRole("button", { name: "Reconnect" }).click()
  await panel.getByText("Connected").waitFor()
  assert.equal(urls.length, 2)
  await p.keyboard.type("exit")
  await p.keyboard.press("Enter")
  // Only the guest knows whether this was the outermost shell.
  assert(await panel.isVisible())
  await socket.close({ code: 1000, reason: "shell exited" })
  await panel.waitFor({ state: "hidden" })
  await wait("Session events")
  assert.deepEqual(errors, [])
})

test("Cancelling a pending launch does not close a newly opened dialog", async (t) => {
  const { s, p, click, wait, waitCall, errors } = await setup(t)
  let release
  const gate = new Promise((resolve) => (release = resolve))
  await p.route("**/dashboard/rpc", async (route) => {
    if (route.request().postDataJSON()?.Start) await gate
    await route.continue()
  })
  await p.goto(s.base)
  await wait("50 shown")
  await p.keyboard.press("n")
  await p.getByRole("dialog").getByText("New sandbox", { exact: true }).waitFor()
  await p.getByRole("dialog").getByRole("button", { name: "Launch", exact: true }).click()
  await wait("Launching…")
  await click("Cancel")
  await p.keyboard.press("n")
  await p.getByRole("dialog").getByText("New sandbox", { exact: true }).waitFor()
  const before = s.calls.length
  release()
  await waitCall((q) => q.Start, 0)
  await waitCall((q) => q.Sandboxes, before)
  await p.waitForTimeout(200)
  assert(await p.getByRole("dialog").isVisible())
  await click("Cancel")
  await wait("Started sb-100")
  assert.deepEqual(errors, [])
})

test("Ordinary teams only load their workspace and launch the scoped base template", async (t) => {
  const { s, p, click, wait, waitCall, errors } = await setup(t, {
    admin: false,
    templates: [
      { templateID: "aa", names: ["lab/aaa"] },
      { templateID: "base-id", names: ["lab/base"] },
    ],
  })
  await p.goto(s.base)
  await wait("50 shown")
  for (const name of ["Overview", "Nodes", "AENV logs", "Teams"])
    assert.equal(await p.getByRole("button", { name, exact: true }).count(), 0)
  assert.ok(!s.calls.some((q) => q.List === "Nodes" || q.Admin))
  await click("Launch lab/base")
  await waitCall((q) => q.Start?.template === "base-id")
  assert.deepEqual(errors, [])
})

test("Team management changes quotas, shows keys once and confirms revocation", async (t) => {
  const { s, p, click, wait, waitCall, errors } = await setup(t)
  await p.goto(s.base)
  await wait("50 shown")
  await click("Teams")
  await click("Create team")
  const fill = (label, value) =>
    p
      .locator("input")
      .and(p.getByLabel(label, { exact: true }))
      .fill(value)
  await fill("Permanent slug", "qa")
  await fill("Team name", "Quality")
  await click("Create")
  await wait("qa  ·  #3")
  await fill("Team name", "Testing")
  await click("Save details")
  await wait("Team details saved")
  await fill("vCPUs", "0")
  await click("Save quotas")
  await wait("Quotas saved")
  assert.deepEqual(s.calls.find((q) => q.Admin?.Limits).Admin.Limits, { id: "3", cpu: 0 })
  await click("Grant admin access")
  await click("Confirm")
  await wait("Remove admin access")
  await fill("Key name", "ci")
  await click("Create key")
  await wait("one-time-test-value")
  await click("Done")
  assert.equal(await p.getByText("one-time-test-value").count(), 0)
  assert.ok(!JSON.stringify(await p.evaluate(() => ({ ...localStorage }))).includes("one-time-test-value"))
  await click("Revoke ci")
  await click("Cancel")
  assert.ok(!s.calls.some((q) => q.Admin?.RevokeKey))
  await click("Revoke ci")
  await click("Confirm")
  await waitCall((q) => q.Admin?.RevokeKey?.[1] === "kid")
  await click("All teams")
  await wait("Testing  ·  #3")
  assert.deepEqual(errors, [])
})

test("Switching teams clears selection and scopes requests and new terminals", async (t) => {
  const { s, p, click, wait, errors } = await setup(t)
  const calls = [],
    terminals = []
  p.on("request", (r) => {
    if (r.url().endsWith("/rpc")) calls.push(r.headers()["x-team-id"])
  })
  await p.routeWebSocket("**/dashboard/rpc", (socket) =>
    socket.onMessage((data) => {
      if (typeof data === "string" && data.includes("Terminal")) {
        terminals.push(JSON.parse(data)[2])
        socket.send(Buffer.from("ready $ "))
      }
    }),
  )
  await p.goto(s.base)
  await wait("50 shown")
  await click("Select sb-000")
  await wait("1 selected")
  await click("Teams")
  await click("Switch to Research")
  await wait("Team · lab")
  await wait("50 shown")
  assert.equal(await p.getByText("1 selected", { exact: true }).count(), 0)
  assert.equal(calls.at(-1), "2")
  await click("Shell")
  await p.locator("#shells .xterm-rows").getByText("ready", { exact: false }).first().waitFor()
  assert.deepEqual(terminals, ["2"])
  await p.locator("#shells [title='Collapse']").first().click()
  await click("Teams")
  await click("Switch to Operations")
  await wait("Team · admin")
  await p.locator("#shells").waitFor({ state: "hidden" })
  assert.deepEqual(errors, [])
})

test("Cursor navigation, page-scoped selection, refresh and exact lookup", async (t) => {
  const { s, p, click, wait, errors } = await setup(t)
  const reads = () => s.calls.filter((q) => q.Sandboxes).map((q) => q.Sandboxes)
  await p.goto(s.base)
  await wait("50 shown")
  assert.equal(reads().length, 1)
  await wait("80 running · team on this node")
  await click("Select all")
  await wait("50 selected")
  await click("Next")
  await wait("Page 2")
  await wait("50 shown")
  assert.equal(reads().at(-1).cursor, "50")
  assert.equal(await p.getByText("50 selected").count(), 0)
  await click("Refresh")
  await wait("sb-050")
  assert.equal(reads().at(-1).cursor, "50")
  await click("Previous")
  await wait("sb-000")
  await click("25 rows per page")
  await wait("25 shown")
  await click("Next")
  await wait("sb-025")
  await click("Newest first")
  await wait("Page 1")
  await wait("sb-099")
  await click("Filter Paused")
  await wait("20 shown")
  assert.equal(reads().at(-1).state, "paused")
  assert.equal(reads().at(-1).cursor, null)
  await p.locator("input").first().fill("sb-001")
  await wait("No matches")
  const before = reads().length
  await click("Open ID")
  await wait("Session events")
  assert.equal(reads().length, before)
  assert(s.calls.some((q) => q.Sandbox === "sb-001"))
  await click("Refresh")
  await wait("Session events")
  assert.equal(reads().length, before)
  assert.deepEqual(errors, [])
})
