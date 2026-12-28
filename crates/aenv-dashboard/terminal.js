// The PTY stays connected while the NSH view changes or the panel is folded.
;(() => {
  let active,
    mode = "max",
    height = 330,
    fontSize = 15
  const tabs = new Map()
  const panel = document.createElement("section")
  panel.id = "shells"
  panel.hidden = true
  panel.innerHTML =
    '<div class="handle"></div><header><nav></nav><span class="status"></span><div class="controls"></div></header><main><aside class="files" hidden><header></header><div class="listing"></div></aside></main>'
  const find = (selector) => panel.querySelector(selector)
  const main = find("main"),
    files = find(".files"),
    handle = find(".handle")
  function button(parent, title, fn, label = title) {
    const b = document.createElement("button")
    b.textContent = title
    b.title = label
    b.setAttribute("aria-label", label)
    b.onclick = fn
    parent.append(b)
    return b
  }
  function fit() {
    if (!active || mode === "fold") return
    const size = active.fit.proposeDimensions()
    if (size)
      active.term.resize(Math.max(10, Math.min(size.cols, 400)), Math.max(2, Math.min(size.rows, 160)))
  }
  function layout(focus = true) {
    panel.hidden = !active
    handle.hidden = mode !== "dock"
    main.hidden = mode === "fold"
    const h = mode === "max" ? innerHeight : mode === "fold" ? 48 : Math.min(height, innerHeight - 110)
    panel.style.height = h + "px"
    window.dispatchEvent(new CustomEvent("shell-height", { detail: active && mode !== "max" ? h : 0 }))
    if (!active) return
    const nav = find("nav"),
      controls = find(".controls")
    nav.replaceChildren()
    controls.replaceChildren()
    for (const tab of tabs.values()) {
      tab.surface.hidden = tab !== active
      button(nav, "›_ " + tab.name, () => select(tab), "Switch to " + tab.id).setAttribute(
        "aria-pressed",
        String(tab === active),
      )
      button(nav, "×", () => close(tab), "Close " + tab.id)
    }
    nav.querySelector('[aria-pressed="true"]')?.scrollIntoView({ block: "nearest", inline: "nearest" })
    const status = find(".status")
    status.title = status.textContent = active.status
    status.dataset.state = active.status
    const tool = (title, fn, label) => button(controls, title, fn, label)
    if (mode !== "fold") {
      tool("Files", () => {
        active.show = !active.show
        layout()
        if (active.show && !active.fileData) browse(active, "/")
      }).setAttribute("aria-pressed", String(active.show))
      tool("Copy CLI command", async () => {
        const command = "aenv connect " + active.id
        if (!(await window.aenvCopy(command))) window.prompt("Copy CLI command", command)
      })
      tool("−", () => zoom(-1), "Zoom out")
      tool(fontSize + " px", () => zoom(0), "Reset zoom")
      tool("+", () => zoom(1), "Zoom in")
      if (active.closed) tool("Reconnect", () => connect(active))
    }
    tool(mode === "max" ? "Dock" : "Maximize", toggle)
    tool(mode === "fold" ? "Expand" : "Collapse", () => {
      mode = mode === "fold" ? "dock" : "fold"
      layout()
    })
    files.hidden = !active.show
    if (active.show) drawFiles(active)
    fit()
    if (focus && mode !== "fold") active.term.focus()
  }
  function toggle() {
    mode = mode === "max" ? "dock" : "max"
    layout()
  }
  function zoom(delta) {
    fontSize = delta ? Math.min(30, Math.max(10, fontSize + delta)) : 15
    for (const t of tabs.values()) t.term.options.fontSize = fontSize
    layout()
  }
  function select(tab) {
    active = tab
    if (mode === "fold") mode = "dock"
    layout()
  }
  function close(tab) {
    tabs.delete(tab.id)
    tab.socket?.close()
    tab.term.dispose()
    tab.surface.remove()
    if (active === tab) active = Array.from(tabs.values()).at(-1)
    layout()
  }
  handle.onpointerdown = (e) => handle.setPointerCapture(e.pointerId)
  handle.onpointermove = (e) => {
    if (!handle.hasPointerCapture(e.pointerId)) return
    height = Math.max(160, innerHeight - e.clientY)
    layout(false)
  }
  window.addEventListener("resize", () => {
    if (active) layout(false)
  })
  function drawFiles(tab) {
    const title = find(".files header"),
      list = find(".listing")
    title.replaceChildren()
    list.replaceChildren()
    button(
      title,
      "↑",
      () => browse(tab, tab.path.slice(0, tab.path.lastIndexOf("/")) || "/"),
      "Parent directory",
    )
    const path = document.createElement("span")
    path.textContent = path.title = tab.path
    title.append(path)
    const data = tab.fileData
    if (!data) {
      list.textContent = "Loading…"
      return
    }
    if (data.notice || tab.preview) {
      const pre = document.createElement("pre")
      pre.textContent = data.notice || "Empty file"
      list.append(pre)
    }
    for (const item of data.rows) {
      const dir = item.kind === "dir"
      const next = (tab.path === "/" ? "" : tab.path) + "/" + item.name
      button(list, (dir ? "▸  " : "    ") + item.name, () => browse(tab, next, !dir), item.name).disabled =
        !dir && item.kind !== "file"
    }
  }
  async function browse(tab, path, preview = false) {
    const ticket = ++tab.ticket
    Object.assign(tab, { path, preview, fileData: null })
    drawFiles(tab)
    const data = await tab
      .rpc({ Files: { id: tab.id, path, preview } })
      .catch((e) => ({ rows: [], notice: String(e) }))
    if (ticket !== tab.ticket) return
    tab.fileData = data
    if (active === tab) drawFiles(tab)
  }
  function resize(t) {
    if (t.socket?.readyState === WebSocket.OPEN)
      t.socket.send(JSON.stringify({ cols: t.term.cols, rows: t.term.rows }))
  }
  function connect(t) {
    const endpoint = new URL("./rpc", location.href)
    endpoint.protocol = endpoint.protocol === "https:" ? "wss:" : "ws:"
    const ws = (t.socket = new WebSocket(endpoint))
    ws.binaryType = "arraybuffer"
    t.closed = false
    t.status = "Connecting…"
    t.term.reset()
    ws.onopen = () => {
      ws.send(JSON.stringify([t.key, { Terminal: t.id }, t.teamID]))
      resize(t)
      t.status = "Connected"
      if (active === t) layout(false)
    }
    ws.onmessage = (e) => {
      if (typeof e.data === "string") {
        t.status = e.data
        t.term.writeln("\r\n" + e.data.replace(/[\x00-\x1f\x7f]/g, " "))
      } else t.term.write(new Uint8Array(e.data))
    }
    ws.onclose = (event) => {
      if (t.socket !== ws || tabs.get(t.id) !== t) return
      if (event.code === 1000 && event.reason === "shell exited") return close(t)
      t.closed = true
      t.status = "Disconnected"
      if (active === t) layout(false)
    }
    layout()
  }
  window.aenvCopy = async (value) => {
    try {
      await navigator.clipboard.writeText(value)
      return true
    } catch {}
    const focused = document.activeElement
    const field = document.createElement("textarea")
    field.value = value
    field.style.position = "fixed"
    field.style.left = "-9999px"
    document.body.append(field)
    field.select()
    try {
      return document.execCommand("copy")
    } catch {
      return false
    } finally {
      field.remove()
      focused?.focus()
    }
  }
  function keyboard(term, e) {
    if (e.type !== "keydown") return true
    const k = e.key.toLowerCase()
    if (e.ctrlKey || e.metaKey) {
      if (k === "v") return false // Let the browser deliver its trusted paste event, including over HTTP.
      if (k === "c" && (term.hasSelection() || e.shiftKey || e.metaKey)) {
        if (term.hasSelection()) void window.aenvCopy(term.getSelection())
        e.preventDefault()
        return false
      }
      if (k === "enter" && e.shiftKey) toggle()
      else if (["=", "+", "-", "0"].includes(k)) zoom(k === "0" ? 0 : k === "-" ? -1 : 1)
      else return true
      e.preventDefault()
      return false
    }
    if (e.shiftKey && ["ArrowLeft", "ArrowRight", "ArrowUp", "ArrowDown", "Home", "End"].includes(e.key)) {
      const b = term.buffer.active,
        cols = term.cols
      const head = (b.baseY + b.cursorY) * cols + b.cursorX
      const old = term.getSelectionPosition()
      const from = old ? old.start.y * cols + old.start.x : head
      const to = old ? old.end.y * cols + old.end.x : head
      const moving = from === head ? to : from
      const offset = {
        ArrowLeft: -1,
        ArrowRight: 1,
        ArrowUp: -cols,
        ArrowDown: cols,
        Home: -(moving % cols),
        End: cols - (moving % cols),
      }[e.key]
      const next = Math.max(0, Math.min(b.length * cols, moving + offset)),
        start = Math.min(next, head)
      if (next === head) term.clearSelection()
      else term.select(start % cols, Math.floor(start / cols), Math.abs(head - next))
      e.preventDefault()
      return false
    }
    return true
  }
  window.aenvFold = () => {
    if (active && mode === "dock") {
      mode = "fold"
      layout(false)
    }
  }
  window.aenvTabName = (id, name) => {
    const t = tabs.get(id)
    if (t && t.name !== name) {
      t.name = name
      layout(false)
    }
  }
  let generation = 0
  window.aenvCloseShells = () => {
    generation++
    for (const tab of tabs.values()) close(tab)
  }
  window.aenvShell = async (id, key, name, rpc, show, teamID) => {
    const current = generation
    const [{ Terminal }, { FitAddon }] = await Promise.all([import("./xterm.mjs"), import("./addon-fit.mjs")])
    if (current !== generation) return
    if (!panel.isConnected) document.body.append(panel)
    mode = "max"
    let t = tabs.get(id)
    if (t) {
      t.show = !!show
      select(t)
      if (t.closed) connect(t)
    } else {
      const surface = document.createElement("div")
      surface.className = "surface"
      main.prepend(surface)
      const term = new Terminal({
        fontSize,
        fontFamily: "monospace",
        cursorBlink: true,
        scrollback: 1000,
        theme: {
          background: "#101115",
          foreground: "#e9eaf0",
          cursor: "#b2a3eb",
          selectionBackground: "#49618c",
        },
      })
      const fit = new FitAddon()
      term.loadAddon(fit)
      t = {
        id,
        name,
        key,
        teamID,
        rpc,
        term,
        fit,
        surface,
        show: !!show,
        ticket: 0,
        path: "/",
        status: "Connecting…",
      }
      tabs.set(id, t)
      panel.hidden = false
      main.hidden = false
      term.open(surface)
      term.attachCustomKeyEventHandler((e) => keyboard(term, e))
      term.onData((data) => {
        if (t.socket?.readyState !== WebSocket.OPEN) return
        const bytes = new TextEncoder().encode(data)
        for (let i = 0; i < bytes.length; i += 16384) t.socket.send(bytes.subarray(i, i + 16384))
      })
      term.onBinary((data) => {
        if (t.socket?.readyState !== WebSocket.OPEN) return
        const bytes = Uint8Array.from(data, (char) => char.charCodeAt(0) & 255)
        for (let i = 0; i < bytes.length; i += 16384) t.socket.send(bytes.subarray(i, i + 16384))
      })
      term.onResize(() => resize(t))
      active = t
      connect(t)
    }
    if (show && !t.fileData) void browse(t, "/")
  }
})()
