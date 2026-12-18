const { site, launch } = require("./fixture.js")
const fs = require("node:fs"),
  assert = require("node:assert/strict")
const out = __dirname + "/../target/screens"
fs.mkdirSync(out, { recursive: true })
require("node:test")("Dashboard workflows and PTY input", async () => {
  const s = await site(),
    b = await launch(),
    p = await b.newPage({ viewport: { width: 1280, height: 800 } })
  const errors = [],
    terminals = [],
    keys = []
  p.on("pageerror", (e) => errors.push(String(e)))
  p.on("console", (m) => {
    if (m.type() === "error" && !m.text().includes("401")) console.error(m.text().slice(0, 160))
  })
  p.setDefaultTimeout(3500)
  const click = (name, options) =>
    p
      .locator('[role=button][aria-label="' + name + '"],[role=checkbox][aria-label="' + name + '"]')
      .filter({ visible: true })
      .last()
      .click(options)
  const wait = (t) => p.waitForFunction((t) => document.body.innerText.includes(t), t)
  const press = (k) => p.keyboard.press(k)
  const field = (i) => p.locator("input").nth(i)
  const capture = (name) => p.screenshot({ path: out + "/" + name + ".png" })
  const waitCall = async (predicate) => {
    for (let i = 0; i < 80; i++) {
      if (s.calls.some(predicate)) return
      await p.waitForTimeout(50)
    }
    throw Error("Missing RPC " + predicate)
  }
  try {
    await p.routeWebSocket("**/dashboard/rpc", (ws) =>
      ws.onMessage((data) => {
        if (Buffer.isBuffer(data)) keys.push(data.toString())
        if (typeof data === "string" && data.includes("Terminal")) {
          const [key, query] = JSON.parse(data)
          if (key === "fixture") terminals.push(query.Terminal)
          ws.send(
            Buffer.from(
              "\x1b[?2004h\x1b[32maenv\x1b[0m in \x1b[34m/workspace\x1b[0m $ ls\r\n\x1b[36mdata   models   notebooks\x1b[0m   README.md   train.py\r\n\x1b[32maenv\x1b[0m in \x1b[34m/workspace\x1b[0m $ ",
            ),
          )
        }
      }),
    )
    await p.goto(s.base)
    await field(0).fill("bad")
    assert.equal(await field(0).getAttribute("type"), "password")
    await click("Connect")
    await wait("rejected")
    await field(0).fill("fixture")
    await press("Enter")
    await wait("100 shown")
    await p.mouse.move(1, 1)
    assert.equal(await p.evaluate(() => localStorage.getItem("aenv.dashboard.api-key")), null)
    assert(!s.assets.has("xterm.mjs"))
    await capture("sandboxes")
    const lowerAction = p.getByRole("button", { name: "Actions sb-006", exact: true })
    await lowerAction.click()
    const menu = p.getByRole("menu")
    await menu.waitFor()
    assert.equal(await p.getByRole("dialog").count(), 0)
    const bounds = await menu.boundingBox()
    assert(bounds.y >= 0 && bounds.y + bounds.height <= (await lowerAction.boundingBox()).y)
    await p.mouse.click(530, 88)
    await menu.waitFor({ state: "hidden" })
    assert(!s.calls.some((q) => q.History))
    await click("White theme")
    await wait("Dark theme")
    await p.mouse.move(1, 1)
    await capture("light")
    await click("Dark theme")
    await wait("White theme")
    await press("/")
    await p.keyboard.type("sb-003")
    await wait("1 shown")
    await press("Escape")
    await wait("100 shown")
    await press("ArrowDown")
    await press("F2")
    await field(1).fill("Training")
    await press("Enter")
    await wait("Training")
    assert.equal(
      JSON.parse(await p.evaluate(() => localStorage.getItem("aenv.dashboard.names.fixture")))[
        "sandboxID:sb-000"
      ],
      "Training",
    )
    s.failures.add(JSON.stringify({ List: "Sandboxes" }))
    await click("Refresh")
    await wait("Refresh failed")
    await wait("Training")
    await click("Refresh")
    await wait("Auto-refresh")
    await click("Rename sb-000")
    await click("Reset")
    await click("Select sb-000")
    await click("Select sb-003", { modifiers: ["Shift"] })
    await wait("4 selected")
    await click("Filter Paused")
    await wait("20 shown")
    assert(!(await p.locator("body").innerText()).includes("4 selected"))
    await click("Filter All")
    await click("Select all")
    await wait("100 selected")
    await click("Clear selection")
    await click("Sort Disk used")
    await wait("sb-099")
    await click("Sort Disk used")
    await wait("sb-000")
    await click("Select sb-000")
    await click("Select sb-001")
    await click("Pause (2)")
    assert(!s.calls.some((q) => q.Pause))
    s.failures.add(JSON.stringify({ Pause: "sb-001" }))
    await click("Confirm")
    await wait("Retry failed")
    await click("Retry failed")
    await click("Confirm")
    await wait("Paused sb-001")
    assert.deepEqual(
      s.calls.filter((q) => q.Pause).map((q) => q.Pause),
      ["sb-000", "sb-001", "sb-001"],
    )
    const actions = p.getByRole("button", { name: "Actions sb-000", exact: true })
    await actions.focus()
    await press("Enter")
    await p.getByRole("menuitem", { name: "Resume" }).waitFor()
    assert.equal(await p.getByRole("menuitem", { name: "Pause" }).count(), 0)
    await press("Escape")
    await p.getByRole("menu").waitFor({ state: "hidden" })
    await actions.click()
    await p.getByRole("menuitem", { name: "Delete", exact: true }).click()
    const confirmation = p.getByRole("dialog")
    await confirmation.getByText("sb-000", { exact: true }).waitFor()
    await click("Cancel")
    assert(!s.calls.some((q) => q.Delete))
    await click("Launch base")
    await wait("101 shown")
    await wait("Started sb-100")
    assert.deepEqual(s.calls.find((q) => q.Start).Start, {
      template: "tpl-base",
      timeout: 300,
      path: "",
      volume: "",
    })
    await press("n")
    const launchDialog = p.getByRole("dialog")
    await launchDialog.getByRole("button", { name: "Snapshots", exact: true }).click()
    await wait("snap-1")
    assert(!(await p.locator("body").innerText()).includes("snap-2"))
    await field(2).fill("600")
    await field(3).fill("vol")
    await field(4).fill("/mnt")
    await launchDialog.getByRole("button", { name: "Launch", exact: true }).click()
    await wait("102 shown")
    await wait("Started sb-101")
    assert.deepEqual(s.calls.filter((q) => q.Start).at(-1).Start, {
      template: "snap-1",
      timeout: 600,
      path: "/mnt",
      volume: "vol",
    })
    await field(0).fill("sb-003")
    await wait("1 shown")
    await p.mouse.click(600, 355)
    await waitCall((q) => q.History === "sb-003")
    await wait("Session events")
    await capture("workspace")
    await click("Processes")
    await wait("python3")
    await click("Network")
    await wait("lab.example")
    await click("Events")
    await wait("First observed")
    await click("Logs")
    await wait("guest alive")
    await click("Error")
    await wait("1 entry")
    await click("Pause updates")
    await click("Resume updates")
    await click("Back")
    await wait("1 shown")
    await click("Shell")
    const terminal = p.locator("#shells")
    const control = (label) => terminal.locator('[aria-label="' + label + '"]').click()
    await terminal.getByText("Connected").waitFor()
    await p.waitForFunction(() => document.querySelector(".xterm-rows")?.textContent.includes("train.py"))
    assert.deepEqual(terminals, ["sb-003"])
    assert.equal(await p.locator("#shells .files").isVisible(), false)
    await capture("terminal")
    await p.keyboard.type("ec")
    await press("Tab")
    await press("Shift+Tab")
    await press("z")
    for (let i = 0; i < 40 && !keys.join("").includes("z"); i++) await p.waitForTimeout(50)
    assert.equal(keys.join(""), "ec\t\x1b[Zz")
    await p.evaluate(() => window.aenvCopy("echo test"))
    await press("Control+v")
    for (let i = 0; i < 40 && !keys.join("").includes("echo test"); i++) await p.waitForTimeout(50)
    assert(keys.join("").includes("\x1b[200~echo test\x1b[201~"))
    await press("Control+=")
    await terminal.getByText("16 px").waitFor()
    await control("Files")
    await control("home")
    await control("sample.txt")
    await wait("sample text")
    await control("Dock")
    await control("Collapse")
    await field(0).fill("sb-005")
    await wait("sb-005")
    await click("Shell")
    await terminal.getByText("Connected").waitFor()
    assert.deepEqual(terminals, ["sb-003", "sb-005"])
    await control("Switch to sb-003")
    await wait("sample text")
    await control("Close sb-005")
    await control("Close sb-003")
    await click("AENV logs")
    await wait("node alive")
    await field(0).fill("503")
    await wait("1 entry")
    await click("Overview")
    await wait("Node capacity")
    await wait("49%")
    await capture("cluster")
    await click("Set timeout")
    await click("Save")
    await waitCall((q) => q.Timeout?.[0] === "sb-002" && q.Timeout[1] === 1800)
    await click("Inspect node-east")
    await wait("Paused reservations")
    await click("Templates")
    await click("Build template")
    await field(1).fill("new-template")
    await field(2).fill("alpine")
    await click("Confirm")
    await waitCall((q) => q.Build?.[0] === "new-template" && q.Build[1] === "alpine")
    await click("Inspect tpl-dev")
    await click("Launch")
    await waitCall((q) => q.Start?.template === "tpl-dev")
    await click("Snapshots")
    await p.getByRole("button", { name: "Inspect snap-1", exact: true }).waitFor()
    assert.deepEqual(
      await p
        .getByRole("button", { name: /^Sort / })
        .evaluateAll((items) => items.map((item) => item.ariaLabel)),
      ["Sort Snapshot", "Sort Type"],
    )
    await click("Sort Type")
    await click("Promote")
    await click("Confirm")
    await waitCall((q) => q.Promote === "snap-2")
    await click("Volumes")
    await click("New volume")
    await field(1).fill("cache")
    await click("Confirm")
    await waitCall((q) => q.Volume?.[0] === "cache" && q.Volume[1] === 65536)
    await click("Inspect v1")
    await click("Mount in new sandbox")
    await p.locator("input").nth(2).waitFor()
    assert.equal(await field(2).inputValue(), "shared")
    await click("Cancel")
    await click("Sandboxes")
    await wait("Launch dev")
    assert.equal(await p.evaluate(() => localStorage.getItem("aenv.dashboard.api-key")), null)
    await click("Sign out")
    await wait("API key")
    await field(0).fill("fixture")
    await click("Remember key")
    await click("Connect")
    await wait("shown")
    await p.reload()
    await wait("shown")
    await click("Sign out")
    await wait("API key")
    assert.equal(await p.evaluate(() => localStorage.getItem("aenv.dashboard.api-key")), null)
    assert.deepEqual(errors, [])
    console.log("PASS inventory, launch, retry, workspace and terminal")
  } catch (e) {
    console.error(
      e.message.slice(0, 460),
      e.stack.split("\n").slice(-2),
      errors.slice(0, 2),
      s.calls.slice(-4),
    )
    console.error(
      await p.evaluate(() => [
        document.body.innerText.slice(-160),
        Array.from(document.querySelectorAll("[aria-label]"))
          .filter((el) => el.ariaLabel.includes("Select") || el.ariaLabel === "Connect")
          .slice(0, 2)
          .map((el) => el.outerHTML.slice(0, 175)),
      ]),
    )
    await capture("failure")
    throw e
  } finally {
    await b.close()
    s.server.close()
  }
})
