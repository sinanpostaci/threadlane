# First everyday use

Use Threadlane from the native Codex chat for your project. The desktop shows
paired chats and lets you configure local tools, profiles and Codex integration.
The current pilot runs on Linux/NixOS. See [installation](INSTALL.md).

## Check Codex integration

1. Open **Settings**, then **Codex integration**. Use **Recheck** to read the
   registration and skill status. If the app offers **Apply setup**, use it to
   register the managed MCP server and install the bundled skill. If asked,
   refresh Codex's MCP connection for a new chat. Keep any busy chat open.
2. In **Projects**, the empty view says **Open a Codex project chat**. Open a
   new chat in Codex with your intended repository as its project and enter
   `Use $threadlane to track a task in this chat: check the project README.`
3. Check that the conversation reports the intended repository and the saved or
   freshly verified chat binding. In **Projects → Active**, open the same chat
   and its **Backlog**. The README check can be a Coworker item in Codex and
   requires no Worker profile or provider call.

On resume, reuse the existing chat and verify its pairing. If the package in a
new chat is in doubt, open **Settings → Codex integration → Package and guide
identity**. Compare the desktop's bundled guide and quickstart hashes with the
`guide_identity` returned by `operating_guide` in that chat. The response also
lists the serving process ID. An earlier open chat can retain its own MCP
process after setup has changed. See [package identity and upgrades](CONTROL-RUNTIME-UPGRADE.md#compare-the-desktop-and-a-connected-chat).

## Add a Worker profile when you need execution

1. In **Tools**, use **Choose models** on the enabled Worker tool. **Refresh
   model catalog** reloads provider choices. Select the intended model and use
   **Add selected models**. The provider route matters. OpenCode Go and API
   models are separate catalog entries.
2. In **Profiles**, choose **New profile** and enter a **Profile name**. In
   **Worker defaults**, choose **Default model** and **Reasoning effort** as
   available, then **Create profile**. Use **Set default** to make it the
   default for future Worker tasks, or name that profile in Codex when you need
   it. **Single-Worker ready** describes the saved assignments.

Continue in the same Codex conversation. Before planning a Worker task, choose
how the result will be checked. Native text review accepts bounded regular UTF-8
files up to 64 KiB each and 256 KiB total. For larger files or binary output,
agree on independent semantic inspection before approving execution. The
digest-only `inspect-delivery` check can read up to 16 MiB per file and 32 MiB
total. Include an independent test or viewer that checks the relevant content.
For a first Worker task, choose a small reversible edit with a concrete test. Ask for a single frozen preview with the
intended model, effort, write paths, base commit, time budget and delivery check.
Approve that exact scope in chat. The guarded start brings up an eligible host
and starts the one approved task. See the [ordinary Worker quickstart](ORDINARY-WORKER-QUICKSTART.md).

Once delivery arrives, review the actual changed files and test result in Codex.
The item reaches **Done** after guarded acceptance. Check the result in the
chat's **Backlog** if you want a desktop record. Merge and push remain separate
actions.

## Recover an interrupted chat

Resume the original Codex chat and reconcile the original task and receipts
before starting further work. For managed setup diagnostics and legacy runtime
controls, see [Codex setup](CODEX-SETUP.md) and
[native operator commands](NATIVE-OPERATOR.md). For out-of-scope manual or
multi-role workflows, see [profile flow](PROFILE-FLOW.md).
