const test = require("node:test")
const assert = require("node:assert/strict")
const fs = require("node:fs")
const path = require("node:path")
const { gunzipSync } = require("node:zlib")
const { launch } = require("./fixture.js")

test("Embedded assets support HTTP sign-in, fallback clipboard and shell paste", async (t) => {
  const browser = await launch()
  t.after(() => browser.close())
  const page = await browser.newPage()
  page.setDefaultTimeout(5000)
  const root = path.join(__dirname, "../../dashboard-server/src/assets")
  const bytes = fs.readFileSync(path.join(root, "web.bin"))
  const entries = require(path.join(root, "web.json"))
  const files = new Map()
  for (const [name, type, offset, size] of entries) {
    const body = gunzipSync(bytes.subarray(offset, offset + size))
    files.set(name, { contentType: type, body })
    assert(
      body.equals(fs.readFileSync(path.join(__dirname, "../dist/AENV", name))),
      "Stale embedded " + name + ". Run make bundle.",
    )
  }
  const calls = [],
    keys = []
  const html = files.get("index.html").body.toString()
  const app = JSON.parse(html.match(/id="nsh-app">(.*?)<\/script>/)[1])
  assert(files.has(app.wasm) && files.has(app.code))
  assert(![...files.keys()].some((name) => /^nsh-(syntaxes|math)\./.test(name)))
  assert(!app.data?.syntaxes && !app.data?.math)
  const missing = []
  await page.routeWebSocket("**/dashboard/rpc", (socket) =>
    socket.onMessage((data) => {
      if (typeof data === "string" && data.includes("Terminal")) socket.send(Buffer.from("ready $ "))
      if (Buffer.isBuffer(data)) keys.push(data.toString())
    }),
  )
  await page.route("**/*", (route) => {
    const request = route.request()
    const file = new URL(request.url()).pathname.slice("/dashboard/".length) || "index.html"
    if (file === "session") return route.fulfill({ json: { teamID: "2", slug: "lab", admin: false } })
    if (file === "rpc") {
      const query = request.postDataJSON()
      calls.push(query)
      const rows =
        query.List === "Sandboxes" ? [{ sandboxID: "sb-http", templateID: "base", state: "running" }] : []
      return route.fulfill({ json: { Ok: { rows, endpoint: "fixture", notice: "" } } })
    }
    const f = files.get(file)
    if (!f) missing.push(file)
    return route.fulfill(
      f
        ? { ...f, headers: { "X-Frame-Options": "DENY", "X-Content-Type-Options": "nosniff" } }
        : { status: 404 },
    )
  })
  await page.addInitScript(() => localStorage.setItem("aenv.dashboard.api-key", "fixture"))
  await page.goto("http://dashboard.test/dashboard/")
  assert.equal(await page.evaluate(() => isSecureContext), false)
  await page.getByRole("button", { name: "Copy sb-http", exact: true }).click()
  await page.getByText("ID copied", { exact: true }).waitFor()
  await page.getByRole("button", { name: "Shell", exact: true }).click()
  await page.locator("#shells .xterm-rows").getByText("ready", { exact: false }).first().waitFor()
  await page.keyboard.press("Control+v")
  await page.keyboard.press("Control+Shift+v")
  for (let i = 0; i < 40 && keys.length < 2; i++) await page.waitForTimeout(50)
  assert.equal(keys.join(""), "sb-httpsb-http")
  assert(!calls.some((q) => q.History))
  assert.deepEqual(missing, [])
})
