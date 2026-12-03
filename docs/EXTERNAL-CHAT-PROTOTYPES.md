# External chat prototypes

Available through `threadlane external-client` on Linux. These adapters are
opt-in. For the normal Codex workflow, see the
[Codex conversation contract](MINIMAL-CHAT-MVP.md).
Use the same [native project and chat selection rules](NATIVE-OPERATOR.md#setup-and-planning)
in all three clients.

| Surface | Available in the prototype | Qualification still required |
| --- | --- | --- |
| OpenCode 2.4.2 local server for Desktop | Explicit enrollment, read-only MCP, guarded Worker delivery and ACK. With the optional Desktop extension, a pinned background tab can receive a terminal-result notice while a sibling stays selected. | Automatic conversation turns and delivery to a closed tab or a different window |
| Antigravity App 2.35.2 on Linux | The original conversation enrolled, read its own status, ran one approved Worker and recorded one durable Done. A second chat reused the same native project and required its own enrollment. Opt-in read-only Worker history recovery is covered by source fixtures. | Live original-chat recovery across App/backend restart, fork, move, and automatic push or focus |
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
user pin an open session and return to its tab later. With result notifications
enabled, the extension reads the exact approved task and offers to open the
pinned tab when its Worker finishes. The user can keep working in another tab.
See the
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
   result, read its original receipt and result. [Confirm completion in the
   original chat](#confirm-worker-completion-in-the-original-chat).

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

## Antigravity App enrollment and read-only MCP

Use an isolated Linux App profile, one trusted project folder and a private,
dedicated Threadlane supervisor. Use the exact supported App 2.35.2 bundle
and the actual App executable reported by `/proc/<pid>/exe`. The adapter
checks the App executable, `app.asar`, the language server and their live
process identities. The App launcher and `agy` CLI are separate executables.
The supervisor, hooks and MCP server must run in the same local environment.
Replace the example paths with absolute canonical paths.

```sh
/opt/threadlane/bin/threadlane serve --state-dir /example/private/control
```

Leave the supervisor running and use a separate operator terminal for the
remaining commands. In the trusted project, add this hook group to
`.agents/hooks.json`. Keep `exec` in each hook command so the verified
language server is the hook's direct parent.

```json
{
  "threadlane-observation": {
    "SessionStart": [
      {
        "type": "command",
        "command": "exec /opt/threadlane/bin/threadlane external-client antigravity-hook --state-dir /example/private/control --project /example/projects/my-project --app-executable /example/antigravity/antigravity --event session-start --verified-app",
        "timeout": 3
      }
    ],
    "PreInvocation": [
      {
        "type": "command",
        "command": "exec /opt/threadlane/bin/threadlane external-client antigravity-hook --state-dir /example/private/control --project /example/projects/my-project --app-executable /example/antigravity/antigravity --event pre-invocation --verified-app",
        "timeout": 3
      }
    ],
    "Stop": [
      {
        "type": "command",
        "command": "exec /opt/threadlane/bin/threadlane external-client antigravity-hook --state-dir /example/private/control --project /example/projects/my-project --app-executable /example/antigravity/antigravity --event stop --verified-app",
        "timeout": 3
      }
    ]
  }
}
```

Create `.agents/plugins/threadlane-local/plugin.json` in that same project.

```json
{
  "$schema": "https://antigravity.google/schemas/v1/plugin.json",
  "name": "threadlane-local",
  "displayName": "Threadlane Local",
  "version": "1.0.0",
  "description": "Read-only Threadlane tools for one enrolled local App conversation."
}
```

Put `mcp_config.json` beside the manifest. Give the App a direct command with
no shell wrapper. Enable the project plugin in the App's
**Customizations → Installed** and start or restart its MCP server there.
[App hooks](https://antigravity.google/docs/hooks) ·
[Project plugins](https://antigravity.google/docs/plugins/#manual-plugin-installation)

```json
{
  "mcpServers": {
    "read": {
      "command": "/opt/threadlane/bin/threadlane",
      "args": [
        "external-client", "antigravity-mcp",
        "--state-dir", "/example/private/control",
        "--project", "/example/projects/my-project",
        "--app-executable", "/example/antigravity/antigravity"
      ],
      "tools": { "status": { "eager": true } },
      "timeoutSeconds": 15
    }
  }
}
```

After the App emits a verified `SessionStart` for the exact conversation in the
selected workspace, inspect the bounded observations and enroll that UUID
explicitly. `APP_PID` is the PID of the selected App in the operator's process
namespace. `CONVERSATION_UUID` is the exact UUID from that session, never a
lookup by title, latest chat or neighboring panel.

```bash
tl=/opt/threadlane/bin/threadlane
scope=(
  --state-dir /example/private/control
  --project /example/projects/my-project
  --app-executable /example/antigravity/antigravity
)
"$tl" external-client antigravity-observations \
  --state-dir /example/private/control --project /example/projects/my-project
"$tl" external-client antigravity-enroll "${scope[@]}" \
  --app-pid "$APP_PID" --conversation "$CONVERSATION_UUID"
```

The hook records bounded identity and lifecycle data and returns the App's
neutral response. Older passive observations remain diagnostic. Enrollment
still requires the exact verified App, process instance and project. Each
`status`, `backlog_list` and `backlog_get` call requires
`antigravity.google/root_conversation_id` from the App's MCP metadata and
resolves that UUID's enrollment. Listing the MCP tools establishes discovery
only. A sibling or fork needs separate verified capture and enrollment. A
different or ambiguous workspace reported by a verified hook invalidates the
enrollment. A move without an observed hook remains an open qualification case.

An App or language-server restart changes the live instance. The prior enrollment
stays attached to the original store and a new enrollment creates its own binding.
A supervisor restart under the same App/backend instance can reopen the same
enrollment. Keep the original scope and recover original receipts before
considering any new work.

### Read original Worker history after an App restart

For the same project plugin and private control directory, the operator can
append `"--history-original-binding", "<original-binding-id>"` to the arguments
of the read MCP entry. Take the exact value from `binding_id` in the trusted
original enrollment output. Restart the read MCP server through the App.
Reopen the original conversation in its original project. A verified
`PreInvocation` or `SessionStart` must witness the exact UUID and workspace in
the new instance. Simply selecting a conversation may produce neither hook.
Google's App hook documentation describes `SessionStart` as a once-per-new-
conversation event. [App hooks](https://antigravity.google/docs/hooks)

From the verified original conversation, call `backlog_worker_history` with the
exact original `approval_id`. The tool returns one durable item and execution
snapshot from the prior binding. `data: null` means there is no matching receipt.
A pending dispatch with a null outcome has no reconciled result in the control
store. A recorded Done carries the original item, revision, execution and
result and delivery digests. This is a historical receipt and leaves the normal
live enrollment, Worker authority and event cursor unchanged. The tool reads
the control store without contacting the approved host or starting another
Worker. Keep the read server pinned to the original enrollment only as long
as needed.

The conversation can pull its result when it is available for an ordinary
turn. Google App sidecars document `agentapi send-message` as a prompt-bearing
message to a conversation. A project setting applies when creating a new
conversation. An embedded MCP Apps card can render a tool response. Automatic
refresh needs separate verification that the App supplies the original
conversation metadata on embedded calls. Background notification delivery and
automatic focus remain unqualified. [App sidecars](https://antigravity.google/docs/sidecars/#agentapi) ·
[MCP Apps](https://antigravity.google/docs/mcp-apps/#inline-in-chat)

## Antigravity App Worker pilot

Use the same enrolled scope and separately designated private registry, plan,
authority and host-session stores. The pilot takes a trusted preprovisioned
registry and a published plan for the external binding. The native Codex
`threadlane-workflow` route requires a Codex thread binding. The pilot's
`owner` command supplies an internal approval owner for the intent's
`thread_uuid` field and the exact external `binding_id`.

```bash
worker=/opt/threadlane/bin/threadlane-antigravity-worker
stores=(
  --registry-dir /example/private/registry --plans-dir /example/private/plans
  --authority-dir /example/private/authority --sessions-dir /example/private/sessions
)
target=(--app-pid "$APP_PID" --session "$CONVERSATION_UUID")
"$worker" "${scope[@]}" "${stores[@]}" owner "${target[@]}"
```

Save a strict private `0600` `OperatorApprovalIntentV2` JSON file with the
actual owner and binding, the published plan and registry revisions, exact
repository and base, one frozen root headless task, approved write paths,
budgets and `max_parallel: 1`. Use the v2 envelope with `schema_version: 2`,
`intent` and `task_required_changed_paths`. Use an empty map when the plan
has no explicit required-change list. Prepare the frozen preview in a private
`0700` directory.

```bash
"$worker" "${scope[@]}" "${stores[@]}" prepare "${target[@]}" \
  --intent /example/private/intent.json --preview-dir /example/private/previews
```

Read the returned private preview and present the exact model, effort,
repository, task scope, budgets and subject digest to the human. Record the
same file and digest only after explicit human consent.

```bash
"$worker" "${scope[@]}" "${stores[@]}" record "${target[@]}" \
  --preview "$PREVIEW_PATH" --confirm-subject "$SUBJECT_DIGEST" --operator-approved
```

Create the storage-only item using the enrolled external binding. Use the
actual task description and acceptance condition in place of this example.
Approval recording and item creation start no Worker.

```sh
"$tl" call --state-dir /example/private/control --binding "$BINDING_ID" \
  --request '{"op":"backlog_create","command_key":"pilot-item-1","kind":"worker","title":"Write status file","acceptance_condition":"output/STATUS.txt contains state=ready and a newline","delivery_description":"One new status file in the approved task checkout"}'
```

To enable dispatch for this isolated pilot, add the following `worker` entry
under `mcpServers` in the same project plugin's configuration, alongside
`read`. Start or restart the server through the App.

```json
{
  "worker": {
    "command": "/opt/threadlane/bin/threadlane-antigravity-worker",
    "args": [
      "--state-dir", "/example/private/control",
      "--project", "/example/projects/my-project",
      "--app-executable", "/example/antigravity/antigravity",
      "--registry-dir", "/example/private/registry",
      "--plans-dir", "/example/private/plans",
      "--authority-dir", "/example/private/authority",
      "--sessions-dir", "/example/private/sessions",
      "mcp", "--host-executable", "/opt/threadlane/bin/threadlane-host"
    ],
    "timeoutSeconds": 60
  }
}
```

From the approved chat, invoke `backlog_worker_start` once with the returned
`item_id`, its current revision as `expected_revision`, the exact
`approval_id` and `task_id`, and a fresh stable `command_key` for that start.
Guarded start owns eligible host startup.
Pull the exact approval's events and ACK only the returned batch. ACK records
receipt, and the item still needs independent acceptance. Reconcile the
original execution with `backlog_worker_result`, inspect the exact physical
delivery and check the acceptance condition independently. Record Done only
through `backlog_worker_complete` with the original execution reference,
current item revision and verified result and delivery digests. Use the exact
completion receipt to reconcile a missed reply. An unclear Worker outcome
requires original-receipt recovery before any new start. [Confirm completion
in the original chat](#confirm-worker-completion-in-the-original-chat).

## Confirm Worker completion in the original chat

For either external Worker pilot, the Coworker finishes in the original chat
with a short assistant message in the user's language after the original
validated receipt confirms durable Done. State Done, summarize the verified
delivery, and give the original backlog item and revision. Use only facts in
that receipt. Keep raw receipts, private paths and logs out of the message.

If a reply is lost, reconcile the original receipt in the verified chat. If
completion cannot be verified, say so. Generic tool rows in OpenCode Desktop
2.4.2 can show the call and its arguments while the result remains in the
transcript. Never repeat dispatch, event acknowledgement or completion just
to display a message.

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
- In a separate synthetic conversation in the signed-in 2.35.2 App, the
  packaged verified hook recorded one SessionStart for the expected project
  in a fresh private supervisor database. The project prevented model inference
  during the probe. There were zero enrollments, Worker starts or completions.
- After sign-in to the isolated Antigravity App 2.35.2, a native diagnostic
  MCP call carried the same root UUID as the exact project's `SessionStart`
  hook. An explicit-exec hook and the MCP child shared the same pinned App
  and language-server ancestry. A second chat in that project produced a
  different UUID, and the diagnostic refused an ambiguous no-argument
  lookup.
- In the signed-in Linux Antigravity Desktop 2.35.2 with the packaged
  Threadlane candidate at `eacd0e6`, one explicitly created synthetic Git
  project hosted two distinct native chats. The first chat's read-only
  status identified its enrolled UUID and binding. Through the separate
  Worker tools it started one approved Codex CLI Worker and acknowledged
  all twelve events, including completion. The independent check verified
  that only `output/STATUS.txt` changed and that it contained exactly
  `state=ready` followed by a newline. The same chat completed that
  execution once, and displayed Done, the original item and revision 5.
  The Worker launch pinned `gpt-6.2-sol` at `xhigh`. The stream did not
  report runtime model or effort.
- Opening the second conversation kept the same project selected and the
  native project count stayed constant. Its new UUID could not take over
  the first chat's enrollment. Selecting the original chat again showed
  its completed item. The run exercised an operator-assisted flow in an
  open App. Automatic push, automatic focus, and recovery across an App
  or backend restart still need live qualification.
- The read-only restart route uses fixture process ancestry and verified hook
  events to check the original approval lookup, sibling and project isolation,
  original and current revocation, and the unchanged receipt after control store
  reopen. The fixtures exercise a pending receipt and a durable Done.
- The installed 2.35.2 App also closed and relaunched under the same disposable
  profile in a loopback-only virtual display. The App and backend process
  identities changed and there were zero authentication, model or Worker
  actions. Signed-in original-conversation recovery remains unverified.
