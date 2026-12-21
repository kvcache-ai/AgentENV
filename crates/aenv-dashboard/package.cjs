// Prepare the NSH site for preview and for embedding in the node.
const fs = require("node:fs")
const path = require("node:path")
const { gzipSync } = require("node:zlib")
const web = "dist/AENV"
const output = "../dashboard-server/src/assets"
if (!process.argv.includes("--embed")) {
  const index = web + "/index.html"
  const html = fs.readFileSync(index, "utf8")
  if (!html.includes("</head>")) throw Error("Missing NSH head")
  // NSH includes optional TextView data even though the dashboard uses plain Text.
  const config = /id="nsh-app">(.*?)<\/script>/.exec(html)
  if (!config) throw Error("Missing NSH app config")
  const app = JSON.parse(config[1])
  for (const key of ["syntaxes", "math"]) {
    const file = app.data?.[key]
    if (!file) continue
    if (!/^nsh-(syntaxes|math)\.[a-f0-9]+\.bin$/.test(file)) throw Error("Unexpected NSH data file " + file)
    for (const suffix of ["", ".br", ".gz"]) fs.rmSync(path.join(web, file + suffix), { force: true })
    delete app.data[key]
  }
  fs.writeFileSync(
    index,
    html.replace(config[1], () => JSON.stringify(app)).replace(
      "</head>",
      '<link rel="stylesheet" href="./terminal.css"><script src="./terminal.js"></script></head>',
    ),
  )
  for (const [src, name] of [
    ["terminal.js", "terminal.js"],
    ["NSH-LICENSE.txt", "NSH-LICENSE.txt"],
    ["fonts/Inter-Regular.ttf", "Inter-Regular.ttf"],
    ["fonts/Inter-LICENSE.txt", "Inter-LICENSE.txt"],
    ["node_modules/@xterm/xterm/lib/xterm.mjs", "xterm.mjs"],
    ["node_modules/@xterm/addon-fit/lib/addon-fit.mjs", "addon-fit.mjs"],
    ["node_modules/@xterm/xterm/LICENSE", "xterm-LICENSE.txt"],
    ["node_modules/@xterm/addon-fit/LICENSE", "fit-LICENSE.txt"],
  ])
    fs.copyFileSync(src, path.join(web, name))
  fs.writeFileSync(
    web + "/terminal.css",
    ["node_modules/@xterm/xterm/css/xterm.css", "terminal.css"]
      .map((f) => fs.readFileSync(f, "utf8"))
      .join("\n"),
  )
  // NSH precompresses index.html before the host references are inserted.
  for (const suffix of [".br", ".gz"]) if (fs.existsSync(index + suffix)) fs.unlinkSync(index + suffix)
  return
}
const mime = {
  js: "text/javascript",
  mjs: "text/javascript",
  css: "text/css",
  html: "text/html",
  wasm: "application/wasm",
  webmanifest: "application/manifest+json",
  ttf: "font/ttf",
  bin: "application/octet-stream",
  txt: "text/plain",
}
const chunks = [],
  entries = []
let offset = 0
function visit(dir) {
  for (const name of fs.readdirSync(path.join(web, dir)).sort()) {
    const file = path.posix.join(dir, name)
    const src = path.join(web, file)
    if (fs.statSync(src).isDirectory()) {
      visit(file)
      continue
    }
    if (/\.(br|gz)$/.test(file)) continue
    const kind = mime[path.extname(name).slice(1)]
    if (!kind) throw Error("Missing MIME type for " + file)
    const bytes = gzipSync(fs.readFileSync(src), { level: 9 })
    entries.push([file, kind, offset, bytes.length])
    offset += bytes.length
    chunks.push(bytes)
  }
}
visit("")
fs.mkdirSync(output, { recursive: true })
fs.writeFileSync(output + "/web.bin", Buffer.concat(chunks))
fs.writeFileSync(
  output + "/web.json",
  "[\n" + entries.map((e) => "  " + JSON.stringify(e)).join(",\n") + "\n]\n",
)
console.log(entries.length + " assets, " + offset + " bytes embedded")
