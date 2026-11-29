# External chat prototypes

Available through `threadlane external-client` on Linux. These adapters are
opt-in. The [Codex conversation contract](MINIMAL-CHAT-MVP.md) remains the
qualified Worker route.

| Surface | Available in the prototype | Qualification still required |
| --- | --- | --- |
| OpenCode 2.4.2 local server for Desktop | Explicit enrollment and two read-only MCP tools, `status` and `backlog_list` | Native Desktop window and tab routing, original-chat delivery, Worker launch and acceptance |
| Antigravity App 2.35.2 | Passive hook observation for an explicitly selected single-workspace project | Live App hook capture, authenticated hook-to-MCP correlation, an original-chat return path, and Worker acceptance |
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
a session-tab operation that accepts a server ID and session ID. Native
navigation is a separate acceptance step. See the
[OpenCode API](https://opencode.ai/docs/api), the
[pinned MCP metadata source](https://github.com/anomalyco/opencode/blob/v2.4.2/packages/core/src/mcp/client.ts#L899-L911)
and the
[pinned GUI API](https://github.com/anomalyco/opencode/blob/v2.4.2/packages/plugin/src/gui/host-apis.ts#L1570-L1606).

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
  server restart.
  The probe made no model calls.
- The Antigravity App and AGY CLI package versions were inspected. The
  Antigravity hook contract was checked against Google's documentation.
- OpenCode Desktop window focus, Antigravity App native hook-to-MCP
  correlation, and real Worker delivery and completion in either client remain
  open. No capability or approval is inferred from a socket connection,
  permission dialog or OS notification.
