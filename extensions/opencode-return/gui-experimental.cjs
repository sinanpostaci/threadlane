const { createHash } = require("node:crypto")
const fs = require("node:fs")
const { request } = require("node:http")
const { Schema } = require("effect")
const { createEffect } = require("solid-js")
const { Ipc, Plugin, TitlebarItem } = require("@opencode/plugin/gui")

const Selection = Schema.Struct({
  instance: Schema.String,
  sessionId: Schema.String,
  project: Schema.String,
  url: Schema.String,
  process: Schema.String,
})
const Check = Ipc.define({
  id: "opencode-return.check",
  methods: { selected: { output: Schema.NullOr(Selection) } },
})
const MAX_REPLY = 64 * 1024

function canonical(path) {
  if (typeof path !== "string" || !path.startsWith("/") || fs.realpathSync(path) !== path) {
    throw new Error("Unverified path")
  }
  return path
}

function readScope(path) {
  const fd = fs.openSync(canonical(path), fs.constants.O_RDONLY | fs.constants.O_NOFOLLOW | fs.constants.O_NONBLOCK)
  try {
    const info = fs.fstatSync(fd)
    if (!info.isFile() || info.uid !== process.getuid() || (info.mode & 0o777) !== 0o600) {
      throw new Error("Scope must be a private local file")
    }
    const bytes = Buffer.alloc(8193)
    const length = fs.readSync(fd, bytes)
    if (length === bytes.length || length !== info.size) throw new Error("Scope size exceeded")
    const scope = JSON.parse(bytes.toString("utf8", 0, length))
    if (
      !Number.isSafeInteger(scope.pid) || scope.pid <= 1 ||
      !/^[0-9]+$/.test(scope.start_ticks) ||
      !/^[a-f0-9]{64}$/.test(scope.instance) ||
      !/^ses_[A-Za-z0-9]{10,64}$/.test(scope.session_id)
    ) throw new Error("Unverified target")
    return scope
  } finally {
    fs.closeSync(fd)
  }
}

function proveProcess(ctx, scope, endpoint) {
  const url = new URL(scope.url)
  const port = Number(url.port)
  if (!Number.isInteger(port) || port < 1 || port > 65535 ||
      scope.url !== "http://127.0.0.1:" + port ||
      !endpoint?.sameMachine || endpoint.url.replace(/\/$/, "") !== scope.url ||
      ctx.cli.version !== "2.4.2" ||
      fs.readFileSync("/proc/sys/kernel/random/boot_id", "utf8").trim() !== scope.boot_id) {
    throw new Error("Unverified local sidecar")
  }
  const proc = "/proc/" + scope.pid
  const stat = fs.readFileSync(proc + "/stat", "utf8")
  const startTicks = stat.slice(stat.lastIndexOf(") ") + 2).trim().split(/\s+/)[19]
  if (startTicks !== scope.start_ticks || fs.readlinkSync(proc + "/exe") !== fs.realpathSync(ctx.cli.binary)) {
    throw new Error("Sidecar process changed")
  }
  const portHex = port.toString(16).padStart(4, "0").toUpperCase()
  const exact = "0100007F:" + portHex
  const listeners = fs.readFileSync(proc + "/net/tcp", "utf8").split("\n").slice(1)
    .map((line) => line.trim().split(/\s+/))
    .filter((entry) => entry[3] === "0A" && (entry[1] === exact || entry[1] === "00000000:" + portHex))
  if (listeners.length !== 1 || listeners[0][1] !== exact) throw new Error("Listener is ambiguous")
  const database = canonical(scope.database)
  const handles = fs.readdirSync(proc + "/fd").map((name) => {
    try { return fs.readlinkSync(proc + "/fd/" + name) } catch { return "" }
  })
  if (!handles.includes(database) || !handles.includes("socket:[" + listeners[0][9] + "]")) {
    throw new Error("Sidecar does not own target storage and listener")
  }
  const metadata = fs.statSync(database, { bigint: true })
  if (!metadata.isFile()) throw new Error("Database identity changed")
  const identity = Buffer.alloc(18)
  identity.writeUInt16BE(port)
  identity.writeBigUInt64BE(metadata.dev, 2)
  identity.writeBigUInt64BE(metadata.ino, 10)
  if (createHash("sha256").update("threadlane:opencode:v1\0").update(identity).update(database).digest("hex") !== scope.instance) {
    throw new Error("Threadlane instance mismatch")
  }
}

async function get(endpoint, scope, route, signal) {
  const response = await new Promise((resolve, reject) => {
    const pending = request(scope.url + route, {
      headers: endpoint.headers,
      agent: false,
      signal: AbortSignal.any([signal, AbortSignal.timeout(1500)]),
    }, resolve)
    pending.once("error", reject)
    pending.end()
  })
  if (response.statusCode !== 200) {
    response.destroy()
    throw new Error("Sidecar verification failed")
  }
  const chunks = []
  let size = 0
  for await (const chunk of response) {
    size += chunk.length
    if (size > MAX_REPLY) throw new Error("Sidecar verification response exceeded limit")
    chunks.push(chunk)
  }
  return JSON.parse(Buffer.concat(chunks).toString("utf8"))
}

function oneWindow(ctx, caller) {
  const windows = ctx.windows.list()
  return windows.length === 1 && windows[0].id === caller.window && !windows[0].isDestroyed()
}

module.exports.default = Plugin.define({
  os: ["linux"],
  main(ctx) {
    ctx.provide(Check, {
      async selected(_input, caller) {
        try {
          if (!oneWindow(ctx, caller)) return null
          const scope = readScope(ctx.options.scopeFile)
          const endpoint = ctx.serverEndpoints.get("sidecar")
          proveProcess(ctx, scope, endpoint)
          const info = await get(endpoint, scope, "/api/info", caller.signal)
          if (info.version !== "2.4.2" || info.pid !== scope.pid || !info.urls.includes(scope.url)) return null
          const { data } = await get(endpoint, scope, "/api/session/" + scope.session_id, caller.signal)
          if (data.id !== scope.session_id || data.time?.archived != null ||
              canonical(data.location.directory) !== canonical(scope.project)) return null
          proveProcess(ctx, scope, ctx.serverEndpoints.get("sidecar"))
          if (!oneWindow(ctx, caller) || caller.signal.aborted) return null
          return {
            instance: scope.instance,
            sessionId: scope.session_id,
            project: scope.project,
            url: scope.url,
            process: scope.boot_id + ":" + scope.pid + ":" + scope.start_ticks,
          }
        } catch {
          return null
        }
      },
    })
  },
  setup(ctx) {
    if (!ctx.app.packaged || ctx.app.version !== "2.4.2") return
    const check = ctx.main(Check)
    let armed
    let pending = false

    function tabFor(target) {
      const matches = ctx.tabs.list().filter(({ session }) =>
        session?.id === target.sessionId && session.server.id === "sidecar")
      if (matches.length !== 1) return undefined
      const tab = matches[0]
      const session = tab.session
      if (!session.pending && session.location?.directory === target.project &&
          session.server.builtin && session.server.local && session.server.connected &&
          session.server.url.replace(/\/$/, "") === target.url) return tab
    }

    createEffect(() => {
      // Subscribe even before the user arms the target.
      ctx.tabs.list()
      if (armed && tabFor(armed.target)?.key !== armed.key) armed = undefined
    })

    async function select(arm) {
      if (pending) return
      pending = true
      try {
        const target = await check.selected()
        const tab = target && tabFor(target)
        if (!tab || (!arm && (
          !armed || JSON.stringify(target) !== JSON.stringify(armed.target) ||
          tab.key !== armed.key || tab.session.server.data !== armed.controller
        ))) {
          armed = undefined
          ctx.toast.show({ title: "OpenCode session could not be verified", tone: "error" })
          return
        }
        if (arm) {
          armed = { target, key: tab.key, controller: tab.session.server.data }
          ctx.toast.show({ title: "Threadlane session ready to return" })
        } else {
          ctx.tabs.focus(tab.key)
        }
      } catch {
        armed = undefined
        ctx.toast.show({ title: "OpenCode session could not be verified", tone: "error" })
      } finally {
        pending = false
      }
    }

    ctx.add(TitlebarItem, { id: "arm", label: "Pin Threadlane session", icon: "terminal", run: () => void select(true) })
    ctx.add(TitlebarItem, { id: "return", label: "Return to Threadlane session", icon: "terminal", run: () => void select(false) })
  },
})
