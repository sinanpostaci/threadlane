# OpenCode Desktop session return

This opt-in Linux extension uses the GUI SDK shipped with OpenCode Desktop
2.4.2. It focuses an existing session tab in the Desktop window that the
operator selects. The operator pins a verified target in that window, then
chooses **Return to Threadlane session** to focus the same tab.

The extension supports the packaged Desktop's own loopback sidecar and one
open main window. It checks the exact server process, its listener and
database, the Threadlane instance digest, and the canonical session directory
using the sidecar's authenticated read API. It matches the native tab by the
server and session identifiers. Duplicate titles have no effect.

## Opt in

Use a dedicated Desktop profile and its own local sidecar. Configure the
absolute path to this directory under `plugins` in that profile's
`opencode.json`. The local directory name must remain `opencode-return` so
OpenCode can scope its private IPC contract.

    {
      "plugins": [
        {
          "package": "/absolute/path/to/opencode-return",
          "options": { "scopeFile": "/absolute/private/open-return.json" }
        }
      ]
    }

Supply a caller-owned mode-0600 scope file from the selected live server and
previously verified Threadlane scope. The file contains the following fields.

| Field | Source |
| --- | --- |
| `instance` | `scope.instance` from the Threadlane read-only OpenCode status result |
| `session_id` | `scope.session_id` from that same result |
| `project` | `scope.project` from that same result |
| `url` | The sidecar's exact `http://127.0.0.1:PORT` endpoint |
| `pid` | Integer PID from that sidecar's authenticated `GET /api/info` |
| `start_ticks` | Decimal string from field 22 of `/proc/<pid>/stat` |
| `boot_id` | Current Linux boot ID from `/proc/sys/kernel/random/boot_id` |
| `database` | The canonical database path from the same Threadlane route's server selection |

With the exact target already open as a tab, click **Pin Threadlane session**
in the Desktop titlebar. After navigating within that window, click
**Return to Threadlane session** to focus the pinned tab. A closed target,
ambiguous window or tab, changed scope, or changed sidecar fails verification.
A new Desktop window requires a fresh pin. A restarted sidecar also requires
a refreshed scope file from that server.

The App supplies sidecar authentication inside the main process. A window-scoped
SDK IPC contract checks the identity fields with two read-only sidecar operations.
The return command focuses the verified existing tab.

## Background Worker result indicator

To observe one admitted Worker, create a mode-0600 file at
`${XDG_CONFIG_HOME:-$HOME/.config}/threadlane/opencode-result-reader.json`.
Set `executable` to the canonical absolute path to `threadlane-opencode-worker`
from the trusted Threadlane installation. Set `sha256` to the lowercase SHA-256
of that executable. The OpenCode main process uses this independent pin and keeps
the sidecar credentials in-process.

Add a `result` object to the private scope file with the Worker pilot's canonical
`state_dir`, `registry_dir`,
`plans_dir`, `authority_dir`, and `sessions_dir`, the exact `approval_id`, and the
`execution_ref` returned by the guarded start. Pin the target after recording
these fields. The window checks for a terminal result while the target stays
open. If the scope or reader becomes unverified, observation stops and requires
a fresh pin.

A verified terminal result shows one persistent OpenCode toast for that execution
in the pinned window. The selected tab stays in place. **Return to original
chat** rechecks the exact session and selects the pinned tab only on a click.
Closing that tab removes the pin and any outstanding toast. Each new window
requires an explicit pin. The indicator uses the verified host result and the
original control-plane receipt. Its fixed status text distinguishes readiness for
review from durably recorded acceptance. The observer reads existing state and
stops after the first terminal receipt. Archived, closed, or moved native
sessions and closed applications are outside this route.

Run the renderer lifecycle regressions from the source checkout with
`node extensions/opencode-return/test/return.test.cjs`.

[OpenCode 2.4.2 tabs and notification APIs](https://github.com/anomalyco/opencode/blob/v2.4.2/packages/plugin/src/gui/host-apis.ts#L1492-L1606) · [OpenCode 2.4.2 main-process SDK](https://github.com/anomalyco/opencode/blob/v2.4.2/packages/plugin/src/gui/main.ts)
