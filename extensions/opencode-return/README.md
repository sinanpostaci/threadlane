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

The App supplies sidecar authentication inside the main process. Use the scope
file only for the identity fields listed above. A window-scoped SDK IPC contract
checks those fields with two read-only sidecar operations. The sole effect of
the command is focusing the verified existing tab. Worker delivery and
closed-client recovery have separate acceptance requirements.

[OpenCode 2.4.2 tabs and notification APIs](https://github.com/anomalyco/opencode/blob/v2.4.2/packages/plugin/src/gui/host-apis.ts#L1492-L1606) · [OpenCode 2.4.2 main-process SDK](https://github.com/anomalyco/opencode/blob/v2.4.2/packages/plugin/src/gui/main.ts)
