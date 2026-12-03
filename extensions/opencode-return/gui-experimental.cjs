const { createHash } = require("node:crypto")
const { execFile } = require("node:child_process")
const fs = require("node:fs")
const { request } = require("node:http")
const { homedir } = require("node:os")
const { promisify } = require("node:util")
const { Schema } = require("effect")
const { createEffect, createSignal, onCleanup } = require("solid-js")
const { Ipc, Plugin, TitlebarItem } = require("@opencode/plugin/gui")

const Selection = Schema.Struct({
  instance: Schema.String,
  sessionId: Schema.String,
  project: Schema.String,
  url: Schema.String,
  process: Schema.String,
  resultWatch: Schema.NullOr(Schema.String),
})
const ResultStatus = Schema.Literals(["ready_for_review", "done", "failed", "cancelled", "timed_out", "rejected"])
const Result = Schema.Struct({ executionRef: Schema.String, status: ResultStatus })
const Check = Ipc.define({
  id: "opencode-return.check",
  methods: {
    selected: { output: Schema.NullOr(Selection) },
    result: { input: Selection, output: Schema.Union([Schema.Literal("invalid"), Schema.NullOr(Result)]) },
  },
})
const MAX_REPLY = 64 * 1024
const RESULT_INTERVAL_MS = 3000
const readResult = promisify(execFile)
const RESULT_TITLES = Object.freeze({
  ready_for_review: "Threadlane result ready for review",
  done: "Threadlane Worker delivery accepted",
  failed: "Threadlane Worker failed",
  cancelled: "Threadlane Worker cancelled",
  timed_out: "Threadlane Worker timed out",
  rejected: "Threadlane Worker delivery rejected",
})

function canonical(path) {
  if (typeof path !== "string" || !path.startsWith("/") || fs.realpathSync(path) !== path) {
    throw new Error("Unverified path")
  }
  return path
}

function readPrivateJson(path) {
  const fd = fs.openSync(canonical(path), fs.constants.O_RDONLY | fs.constants.O_NOFOLLOW | fs.constants.O_NONBLOCK)
  try {
    const info = fs.fstatSync(fd)
    if (!info.isFile() || info.uid !== process.getuid() || (info.mode & 0o777) !== 0o600) {
      throw new Error("Configuration must be a private local file")
    }
    const bytes = Buffer.alloc(8193)
    const length = fs.readSync(fd, bytes)
    if (length === bytes.length || length !== info.size) throw new Error("Configuration size exceeded")
    return JSON.parse(bytes.toString("utf8", 0, length))
  } finally {
    fs.closeSync(fd)
  }
}

function readScope(path) {
  const scope = readPrivateJson(path)
  if (
    !Number.isSafeInteger(scope.pid) || scope.pid <= 1 ||
    !/^[0-9]+$/.test(scope.start_ticks) ||
    !/^[a-f0-9]{64}$/.test(scope.instance) ||
    !/^ses_[A-Za-z0-9]{10,64}$/.test(scope.session_id)
  ) throw new Error("Unverified target")
  return scope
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

let verifiedReader

async function pinnedReader(signal) {
  const config = process.env.XDG_CONFIG_HOME || homedir() + "/.config"
  const { executable, sha256 } = readPrivateJson(config + "/threadlane/opencode-result-reader.json")
  const path = canonical(executable)
  function fileIdentity() {
    const info = fs.statSync(path, { bigint: true })
    if (!info.isFile() || !(info.mode & 0o111n) || (info.mode & 0o022n) ||
        (info.uid !== 0n && info.uid !== BigInt(process.getuid())) || info.size > 512n * 1024n * 1024n) {
      throw new Error("Unverified result reader")
    }
    return `${info.dev}:${info.ino}:${info.size}:${info.mtimeNs}:${info.ctimeNs}`
  }
  if (!/^[a-f0-9]{64}$/.test(sha256)) throw new Error("Bad result reader digest")
  const identity = fileIdentity()
  const pin = { path, sha256, identity }
  if (verifiedReader?.path === path && verifiedReader.sha256 === sha256 &&
      verifiedReader.identity === identity && !signal.aborted) return pin
  const hash = createHash("sha256")
  for await (const bytes of fs.createReadStream(path, { signal })) hash.update(bytes)
  if (hash.digest("hex") !== sha256 || fileIdentity() !== identity || signal.aborted) {
    throw new Error("Result reader did not match its installation pin")
  }
  verifiedReader = pin
  return pin
}

async function watchTarget(scope, signal) {
  if (!scope.result) return null
  const { state_dir, registry_dir, plans_dir, authority_dir, sessions_dir, approval_id, execution_ref } = scope.result
  if (!/^apr_[a-f0-9]{32}$/.test(approval_id) || !/^wbe_[a-f0-9]{32}$/.test(execution_ref)) {
    throw new Error("Unverified Worker receipt target")
  }
  return {
    reader: await pinnedReader(signal),
    state_dir: canonical(state_dir),
    registry_dir: canonical(registry_dir),
    plans_dir: canonical(plans_dir),
    authority_dir: canonical(authority_dir),
    sessions_dir: canonical(sessions_dir),
    approval_id,
    execution_ref,
  }
}

async function selectedScope(ctx, caller) {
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
  const watch = await watchTarget(scope, caller.signal)
  if (!oneWindow(ctx, caller) || caller.signal.aborted) return null
  const selection = {
    instance: scope.instance,
    sessionId: scope.session_id,
    project: scope.project,
    url: scope.url,
    process: scope.boot_id + ":" + scope.pid + ":" + scope.start_ticks,
    resultWatch: watch && createHash("sha256").update(JSON.stringify(watch)).digest("hex"),
  }
  return { scope, watch, selection }
}

function sameSelection(left, right) {
  return left.instance === right.instance && left.sessionId === right.sessionId &&
    left.project === right.project && left.url === right.url && left.process === right.process &&
    left.resultWatch === right.resultWatch
}

async function observedResult(ctx, caller, pinned) {
  const target = await selectedScope(ctx, caller)
  if (!target?.watch || !sameSelection(target.selection, pinned)) return "invalid"
  const { scope, watch } = target
  const args = [
    "--state-dir", watch.state_dir,
    "--port", new URL(scope.url).port,
    "--server-executable", fs.realpathSync(ctx.cli.binary),
    "--server-database", scope.database,
    "--project", scope.project,
    "--registry-dir", watch.registry_dir,
    "--plans-dir", watch.plans_dir,
    "--authority-dir", watch.authority_dir,
    "--sessions-dir", watch.sessions_dir,
    "observe-result", "--server-pid", String(scope.pid), "--session", scope.session_id,
    "--server-start-ticks", scope.start_ticks, "--server-boot-id", scope.boot_id, "--server-instance", scope.instance,
    "--approval-id", watch.approval_id, "--execution-ref", watch.execution_ref,
  ]
  const { stdout } = await readResult(watch.reader.path, args, {
    env: {},
    maxBuffer: 8192,
    timeout: 8000,
    signal: caller.signal,
  })
  const result = JSON.parse(stdout)
  if (result === null) return null
  if (result?.scope?.instance !== scope.instance || result.scope.session_id !== scope.session_id ||
      result.scope.project !== scope.project || result.execution_ref !== watch.execution_ref ||
      !/^blg_[a-f0-9]{32}$/.test(result.item_id) || !Object.hasOwn(RESULT_TITLES, result.status)) return "invalid"
  const current = await selectedScope(ctx, caller)
  if (!current || !sameSelection(current.selection, pinned)) return "invalid"
  return { executionRef: result.execution_ref, status: result.status }
}

module.exports.default = Plugin.define({
  os: ["linux"],
  main(ctx) {
    ctx.provide(Check, {
      async selected(_input, caller) {
        try {
          return (await selectedScope(ctx, caller))?.selection ?? null
        } catch {
          return null
        }
      },
      async result(pinned, caller) {
        try {
          return await observedResult(ctx, caller, pinned)
        } catch {
          return "invalid"
        }
      },
    })
  },
  setup(ctx) {
    if (!ctx.app.packaged || ctx.app.version !== "2.4.2") return
    const check = ctx.main(Check)
    const [armed, setArmed] = createSignal()
    let selecting
    let disposed = false
    let timer
    let resultToast
    const delivered = new Set()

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

    function disarm() {
      clearTimeout(timer)
      resultToast?.dismiss()
      resultToast = undefined
      setArmed(undefined)
    }

    function pinnedTab(pin) {
      const tab = tabFor(pin.target)
      if (tab?.key === pin.key && tab.session.server.data === pin.controller) return tab
    }

    createEffect(() => {
      const pin = armed()
      if (pin && !pinnedTab(pin)) disarm()
    })
    onCleanup(() => {
      disposed = true
      selecting = undefined
      disarm()
    })

    async function watchResult(pin) {
      if (armed() !== pin || !pinnedTab(pin)) return
      let result = "invalid"
      try {
        result = await check.result(pin.target)
      } catch {
        // A lost IPC connection supplies no terminal evidence.
      }
      if (armed() !== pin || !pinnedTab(pin)) return
      if (result === "invalid") {
        disarm()
        return
      }
      if (!result) {
        timer = setTimeout(() => void watchResult(pin), RESULT_INTERVAL_MS)
        return
      }
      const key = pin.target.instance + ":" + pin.target.sessionId + ":" + result.executionRef
      if (delivered.has(key)) return
      delivered.add(key)
      resultToast = ctx.toast.show({
        title: RESULT_TITLES[result.status],
        description: "The result belongs to the pinned OpenCode chat.",
        persistent: true,
        actions: [{ label: "Return to original chat", run: () => void select(false, pin) }],
      })
    }

    async function select(arm, pin = armed()) {
      if (disposed || (!arm && (selecting || pin !== armed()))) return
      const request = {}
      const isCurrent = () => selecting === request && (arm || armed() === pin)
      selecting = request
      if (arm) disarm()
      try {
        const target = await check.selected()
        if (!isCurrent()) return
        const tab = target && tabFor(target)
        if (!tab || (!arm && (
          !pin || !sameSelection(target, pin.target) || tab.key !== pin.key || tab.session.server.data !== pin.controller
        ))) {
          disarm()
          ctx.toast.show({ title: "OpenCode session could not be verified", variant: "error" })
          return
        }
        if (arm) {
          const pin = { target, key: tab.key, controller: tab.session.server.data }
          setArmed(pin)
          ctx.toast.show({ title: "Threadlane session ready to return" })
          if (target.resultWatch) {
            timer = setTimeout(() => void watchResult(pin), RESULT_INTERVAL_MS)
          }
        } else {
          ctx.tabs.focus(tab.key)
        }
      } catch {
        if (!isCurrent()) return
        disarm()
        ctx.toast.show({ title: "OpenCode session could not be verified", variant: "error" })
      } finally {
        if (selecting === request) selecting = undefined
      }
    }

    ctx.add(TitlebarItem, { id: "arm", label: "Pin Threadlane session", icon: "terminal", run: () => void select(true) })
    ctx.add(TitlebarItem, { id: "return", label: "Return to Threadlane session", icon: "terminal", run: () => void select(false) })
  },
})
