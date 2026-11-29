# External chat prototypes

Available through `threadlane external-client` on Linux. These adapters are
opt-in. For the normal Codex workflow, see the
[Codex conversation contract](MINIMAL-CHAT-MVP.md).

| Surface | Available in the prototype | Qualification still required |
| --- | --- | --- |
| OpenCode 2.4.2 local server for Desktop | Explicit enrollment, read-only MCP, and an opt-in guarded Worker pilot with open-session pull and ACK. A synthetic project completed delivery with a real Codex CLI Worker. | Automatic window focus from the adapter and push to an idle, busy or closed original chat |
| Antigravity App 2.35.2 | Passive hook collector for a selected single-workspace project, verified with fixture input | Authenticated App hook capture, hook-to-MCP correlation, an original-chat return path, and Worker acceptance |
| OpenCode TUI, Antigravity CLI and IDE | No external chat adapter | Separate client qualification |

An OpenCode tool result contains the selected server instance, original session
ID and canonical project. Activity is a fresh server observation. It carries no
Worker result or human request. An Antigravity hook observation carries only a
bounded event kind, process instance, conversation ID, project and timestamps.
It carries no transcript, prompt, model, or artifact directory. The hook's
`fullyIdle` field describes that observation at capture time.

## OpenCode local server

Use a trusted local OpenCode configuration and a dedicated foreground server
with its own private data location. Start that server on `127.0.0.1` at a fixed
port and connect the OpenCode Desktop app to it. Use a workspace you control
when testing. Pick a local server password through `OPENCODE_PASSWORD`. The
Threadlane enrollment command and the stdio child receive the same environment
variable. This is OpenCode's local HTTP pairing password. Keep it outside
tracked configuration. The adapter never searches for provider keys or reads
the running process environment. See [OpenCode server authentication](https://opencode.ai/docs/cli/web/).

Start the Threadlane supervisor for your selected private state directory.
In your isolated OpenCode configuration, add a local MCP server. Substitute
your installed Threadlane binary, the actual executable from the selected
process's `/proc/<pid>/exe` link, its main database path, your fixed port and
your project. On the tested NixOS OpenCode package, the real process runs the
`.opencode2-wrapped` binary and holds `opencode/opencode.db` below the
selected `XDG_DATA_HOME`.

```json
{
  "mcp": {
    "servers": {
      "threadlane_read": {
        "type": "local",
        "protocol": "legacy",
        "codemode": false,
        "command": [
          "/opt/threadlane/bin/threadlane", "external-client", "opencode-mcp",
          "--state-dir", "/example/private/threadlane",
          "--port", "4096",
          "--server-executable", "/example/opencode-real-binary",
          "--server-database", "/example/private/opencode/opencode.db",
          "--project", "/example/projects/my-project"
        ]
      }
    }
  }
}
```

Find the exact `ses_...` identity for the selected chat in the authenticated
OpenCode server API. While the server runs, explicitly enroll that session
using the same arguments. For example:

```sh
threadlane external-client opencode-enroll \
  --state-dir /example/private/threadlane \
  --port 4096 \
  --server-executable /example/opencode-real-binary \
  --server-database /example/private/opencode/opencode.db \
  --project /example/projects/my-project \
  --server-pid "$selected_opencode_pid" \
  --session "$selected_opencode_session"
```

Repeat enrollment for a second session explicitly. Repeating the same
enrollment returns the original internal binding. Each MCP call must carry
the OpenCode-provided `ai.opencode/sessionID` metadata. A title, tool argument,
connection cache or adjacent conversation cannot select a binding. Per call,
Threadlane checks the direct parent, the listening socket, the opened database,
the API version and exact session location. A server restart with the same
endpoint and database file preserves scope. A moved session, replaced database
file, unknown parent, unsupported version or missing metadata refuses the
read. A fork requires its own enrollment.

The 2.4.2 server API has a prompt and synthetic-message route. This adapter
makes only read requests and never uses those routes. The OpenCode GUI API has
a session-tab operation that accepts a server ID and session ID. For a
single open Desktop window connected to its own local sidecar, the optional
[Desktop return extension](../extensions/opencode-return/README.md) lets the
user pin an open session and return to its tab later. See the
[OpenCode API](https://opencode.ai/docs/api), the
[pinned MCP metadata source](https://github.com/anomalyco/opencode/blob/v2.4.2/packages/core/src/mcp/client.ts#L899-L911)
and the
[pinned GUI API](https://github.com/anomalyco/opencode/blob/v2.4.2/packages/plugin/src/gui/host-apis.ts#L1570-L1606).

## OpenCode Worker pilot

The Worker pilot is a separate, explicitly configured server. Use dedicated
private Threadlane control, registry, plan, authority and session directories.
Pass the same OpenCode port, executable, database and project options used by
the read-only server. The supervised host uses the existing Worker authority
and receipt formats. Its reserved internal owner is withheld from native
observation and Codex navigation.

1. Enroll the exact OpenCode session. Use
   `threadlane-opencode-worker <scope-and-store-options> owner --server-pid <pid> --session <ses_id>`
   to obtain the binding and internal authority owner for that session.
2. Publish one root headless Worker task in the selected store. Prepare a
   private strict v2 `OperatorApprovalIntentV2` input with that binding and
   authority owner, approved repository, base, model and effort selection,
   one Worker, exact task, and defined write scope and budgets.
3. Use the same executable and configuration with
   `prepare --server-pid <pid> --session <ses_id> --intent <private-file> --preview-dir <private-dir>`.
   The preview takes no approval and starts no Worker. Show the exact scope
   and subject digest to the human. Record the unchanged private preview with
   `record --server-pid <pid> --session <ses_id> --preview <private-file> --confirm-subject <sha256> --operator-approved`
   only after the human confirms it. The record confirms the original
   OpenCode scope again and starts no Worker.
4. Add a second OpenCode local MCP server with a direct command array for
   `threadlane-opencode-worker <scope-and-store-options> mcp --host-executable <absolute-threadlane-host>`.
   The server has no tool for creating or approving authority. Create the
   storage-only Worker backlog item through the operator's scoped local
   supervisor.
5. In the approved chat, guard one start with the exact item, item revision,
   approval and task. Pull the original host events and ACK only the returned
   batch. Reconcile the original execution. Check the physical checkout and
   the task's acceptance condition separately, then record one Done using
   the returned result and delivery digests. A recorded failure or cancellation
   remains Blocked and cannot complete. When a chat returns after a missed
   result, read its original receipt and result.

The adapter leaves the OpenCode local HTTP password out of the supervised
Worker host environment. OpenCode can be closed while a Worker finishes.
When the local server resumes with the same endpoint and database file, the
original chat can retrieve the result by its exact receipt. If the separately
supervised approval host was also stopped, an operator may need to reopen that
exact host before reconciling or acknowledging the receipt. The adapter
provides no offer to bring a window to the foreground and sends no user
message or paid prompt on behalf of the result.

For a Codex CLI TaskFiles Worker, physical inspection checks the private
report against the exact approved launch, worktree and process outcome.
Codex CLI 0.172.0 emitted no runtime model or effort fields in the canary.
The report independently verified the frozen executable, model and effort
arguments, TaskFiles permission scope and a complete natural turn.
See [Codex worker evidence](CODEX-CODER.md).

## Antigravity App hooks

Use an isolated Antigravity App workspace and a trusted configuration. Start
the Threadlane supervisor in the selected private state directory. Add the
following entries to that workspace's `.agents/hooks.json` and replace the
example paths. Pass the actual App executable from `/proc/<pid>/exe`, not a
shell launcher or the `agy` CLI.

```json
{
  "threadlane-observation": {
    "SessionStart": [
      {
        "type": "command",
        "command": "/opt/threadlane/bin/threadlane external-client antigravity-hook --state-dir /example/private/threadlane --project /example/projects/my-project --app-executable /example/antigravity-real-binary --event session-start",
        "timeout": 3
      }
    ],
    "PreInvocation": [
      {
        "type": "command",
        "command": "/opt/threadlane/bin/threadlane external-client antigravity-hook --state-dir /example/private/threadlane --project /example/projects/my-project --app-executable /example/antigravity-real-binary --event pre-invocation",
        "timeout": 3
      }
    ],
    "Stop": [
      {
        "type": "command",
        "command": "/opt/threadlane/bin/threadlane external-client antigravity-hook --state-dir /example/private/threadlane --project /example/projects/my-project --app-executable /example/antigravity-real-binary --event stop",
        "timeout": 3
      }
    ]
  }
}
```

Read the bounded observations for your project with:

```sh
threadlane external-client antigravity-observations \
  --state-dir /example/private/threadlane \
  --project /example/projects/my-project
```

The hook expects the exact App binary in its ancestry and exactly one workspace
matching the configured canonical directory. Other observations are ignored.
Within an App process instance, late and duplicate hook processes do not replace
a newer record. Multiple workspaces require independent binding evidence.
The hook emits the platform's neutral response, including on a refusal. It
never injects model messages or changes permissions. See
[App hooks](https://antigravity.google/docs/hooks).

App hooks and MCP cards use separate surfaces. The public contracts give hooks
a conversation UUID and let MCP cards interact with an active App conversation.
An authenticated correlation to the original hook conversation is still
required before a card can read its backlog or receive a result. See
[Antigravity MCP Apps](https://antigravity.google/docs/mcp-apps/).

## Acceptance status

The focused Rust suite exercises same-project isolation, repeated enrollment,
project mismatch, reopen with original Codex history, stale or duplicate hook
events, payload filtering, and per-call scoping on a shared MCP stdio pipe.
Those tests use fixtures. Real client qualification is tracked independently:

- Two isolated installed OpenCode 2.4.2 foreground servers started the real
  stdio adapter and reported an MCP connection. Their V2 API verified
  same-title independent sessions, separately enrolled linked and forked
  sessions, wrong project and process refusal, and original binding reuse after
  server restart. A separate probe used a static loopback response fixture to
  drive concurrent actual MCP calls. Each chat read its own backlog.
- The installed OpenCode Desktop 2.4.2 was also tested in an isolated virtual
  display. Each manually opened session showed its own original frame for the
  same project. After both sessions were given the same title, the native
  search listed two separate rows. With the optional extension enabled, the
  user-initiated return selected the pinned session from the identically
  titled sibling and preserved the window and tab counts. A closed target,
  changed process identity or different project left the selected tab in
  place. Automatic adapter-initiated focus remains unqualified.
- The OpenCode Worker canary used the actual installed OpenCode server with a
  deterministic loopback model response fixture and a deterministic Worker
  executable. Two same-project chats started approved isolated Workers,
  refused a cross-chat start, and recovered both original results after
  OpenCode server restart. Separate physical checks validated the exact file
  bytes. Each chat recorded one Done and the original ACK and Done receipts
  replayed without additional Worker invocations. Neither task produced a
  human question event. A supervised busy Worker was cancelled from its own
  chat after a cross-chat cancellation attempt was refused, and its original
  cancellation reconciled to Blocked.
- A separate real canary used the actual OpenCode 2.4.2 local server, its
  original session, and a real Codex CLI 0.172.0 Worker with the frozen
  `gpt-6.2-sol` / `xhigh` launch pin. The OpenCode chat turns were still
  driven by the deterministic loopback fixture. Two small real Worker attempts
  were permitted. The first exited before inference because this Codex
  sandbox failed to mount an existing regular file granted as a literal
  write target. Its original Blocked receipt was retained. A separate
  approval granted one output directory after an offline guard check showed
  it writable and a sibling write refused. That Worker completed one turn.
  Its only change was the 12-byte `output/STATUS.txt` containing
  `state=ready` and a newline. The original repository and sibling sentinel
  were preserved. The original chat reconciled the sole Worker execution for
  that approval after the host upgrade and a scoped operator restart of the
  existing approval host. It acknowledged and replayed the same batch and
  recorded one durable Done with physical digests and an independent
  acceptance check. Replaying the original completion preserved the Done
  revision. The Worker emitted zero human question events.
- The installed Antigravity App 2.35.2 launched in a fresh isolated profile.
  It reached the account sign-in gate and emitted zero hook events. Google’s
  public hook and MCP App contracts are separate, and they did not establish
  an authenticated original-conversation identity for a later MCP call.
  Authenticated App hook capture and Worker operation remain unqualified.
