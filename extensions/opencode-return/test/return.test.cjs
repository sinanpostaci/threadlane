const assert = require("node:assert/strict")
const fs = require("node:fs")
const test = require("node:test")
const vm = require("node:vm")

const source = fs.readFileSync(require.resolve("../gui-experimental.cjs"), "utf8")
const project = "/fixture/repository"
const url = "http://127.0.0.1:4096"
const original = "ses_original_fixture"
const sibling = "ses_sibling_fixture"
const selection = {
  instance: "fixture-instance",
  sessionId: original,
  project,
  url,
  process: "fixture-process",
  resultWatch: "fixture-watch",
}
const result = { executionRef: "fixture-execution", status: "ready_for_review" }
const flush = () => new Promise(setImmediate)

function sessionTab(id, key) {
  return {
    key,
    session: {
      id,
      location: { directory: project },
      server: { id: "sidecar", builtin: true, local: true, connected: true, url, data: {} },
    },
  }
}

function harness() {
  const effects = []
  const cleanups = []
  const timers = new Map()
  const controls = new Map()
  const notices = []
  const focuses = []
  const resultRequests = []
  const target = sessionTab(original, "original-tab")
  const peer = sessionTab(sibling, "sibling-tab")
  let tabs = [target, peer]
  let selected = () => selection
  let readResult = () => result
  let selectionRequests = 0
  let nextTimer = 0

  const update = () => effects.forEach((effect) => effect())
  const solid = {
    createEffect(effect) {
      effects.push(effect)
      effect()
    },
    createSignal(initial) {
      let value = initial
      return [() => value, (next) => {
        value = next
        update()
      }]
    },
    onCleanup(cleanup) { cleanups.push(cleanup) },
  }
  const imports = {
    "solid-js": solid,
    effect: { Schema: new Proxy({}, { get: () => () => ({}) }) },
    "@opencode/plugin/gui": { Ipc: { define: (value) => value }, Plugin: { define: (value) => value } },
  }
  const module = { exports: {} }
  vm.runInNewContext(source, {
    module,
    require: (name) => imports[name] ?? require(name),
    setTimeout(callback) {
      const id = ++nextTimer
      timers.set(id, callback)
      return id
    },
    clearTimeout(id) { timers.delete(id) },
  }, { filename: "gui-experimental.cjs" })
  module.exports.default.setup({
    app: { packaged: true, version: "2.4.2" },
    main: () => ({
      selected() {
        selectionRequests++
        return selected()
      },
      result(target) {
        resultRequests.push(target)
        return readResult()
      },
    }),
    tabs: { list: () => tabs, focus: (key) => focuses.push(key) },
    toast: { show(options) {
      const notice = { options, dismissed: false }
      notices.push(notice)
      return { dismiss() { notice.dismissed = true } }
    } },
    add(_type, control) { controls.set(control.id, control.run) },
  })
  return {
    target, peer, focuses, notices, resultRequests,
    selectionRequests: () => selectionRequests,
    scheduledChecks: () => timers.size,
    selectWith(check) { selected = check },
    resultWith(check) { readResult = check },
    setTabs(next) { tabs = next; update() },
    async click(name) { controls.get(name)(); await flush() },
    async poll() {
      assert.equal(timers.size, 1, "one result check must be scheduled")
      const [[id, callback]] = timers
      timers.delete(id)
      callback()
      await flush()
    },
    resultNotices: () => notices.filter((notice) => notice.options.persistent),
    dispose: () => cleanups.forEach((cleanup) => cleanup()),
  }
}

test("a background result waits for an explicit return and is shown once per execution", async () => {
  const app = harness()
  await app.click("arm")
  await app.poll()
  assert.deepEqual(app.resultRequests, [selection])
  assert.deepEqual(app.focuses, [])
  const [notice] = app.resultNotices()
  assert.equal(notice.options.title, "Threadlane result ready for review")
  notice.options.actions[0].run()
  await flush()
  assert.deepEqual(app.focuses, [app.target.key])

  await app.click("arm")
  assert.equal(notice.dismissed, true)
  const verifications = app.selectionRequests()
  notice.options.actions[0].run()
  await flush()
  assert.equal(app.selectionRequests(), verifications)
  await app.poll()
  assert.equal(app.resultNotices().length, 1)
  assert.deepEqual(app.focuses, [app.target.key])
})

test("a closed and re-pinned target ignores the old in-flight result", async () => {
  const app = harness()
  const oldRead = Promise.withResolvers()
  app.resultWith(() => oldRead.promise)
  await app.click("arm")
  await app.poll()

  app.setTabs([app.peer])
  const replacement = sessionTab(original, "reopened-tab")
  app.setTabs([replacement, app.peer])
  app.resultWith(() => result)
  await app.click("arm")
  oldRead.resolve(result)
  await flush()
  assert.deepEqual(app.resultNotices(), [])
  assert.deepEqual(app.focuses, [])

  await app.poll()
  assert.equal(app.resultNotices().length, 1)
  assert.deepEqual(app.focuses, [])
})

test("a new pin supersedes a pending return that verified the old pin", async () => {
  const app = harness()
  await app.click("arm")
  const pendingReturn = Promise.withResolvers()
  app.selectWith(() => pendingReturn.promise)
  await app.click("return")

  app.selectWith(() => ({ ...selection, sessionId: sibling, resultWatch: null }))
  await app.click("arm")
  pendingReturn.resolve(selection)
  await flush()
  assert.deepEqual(app.focuses, [])

  await app.click("return")
  assert.deepEqual(app.focuses, [app.peer.key])
})

test("closing the target invalidates an in-flight return even when its tab key is reused", async () => {
  const app = harness()
  await app.click("arm")
  const pendingReturn = Promise.withResolvers()
  app.selectWith(() => pendingReturn.promise)
  await app.click("return")

  app.setTabs([app.peer])
  app.setTabs([app.target, app.peer])
  const noticesBeforeReply = app.notices.length
  pendingReturn.resolve(selection)
  await flush()
  assert.deepEqual(app.focuses, [])
  assert.equal(app.notices.length, noticesBeforeReply)
})

test("disposing the extension invalidates a pending pin", async () => {
  const app = harness()
  const pendingPin = Promise.withResolvers()
  app.selectWith(() => pendingPin.promise)
  await app.click("arm")
  app.dispose()
  pendingPin.resolve(selection)
  await flush()
  assert.deepEqual(app.notices, [])
  assert.deepEqual(app.focuses, [])
})

test("closing the pinned destination cancels the scheduled result check", async () => {
  const app = harness()
  await app.click("arm")
  assert.equal(app.scheduledChecks(), 1)
  app.setTabs([app.peer])
  assert.equal(app.scheduledChecks(), 0)
  assert.deepEqual(app.resultRequests, [])
  await app.click("return")
  assert.deepEqual(app.focuses, [])
  assert.deepEqual(app.resultNotices(), [])
  assert.equal(app.notices.at(-1).options.title, "OpenCode session could not be verified")
})
