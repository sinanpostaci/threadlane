#![cfg(unix)]

use std::{path::Path, process::Stdio, time::Duration};

use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use tempfile::tempdir;
use threadlane::{ScopedClient, Supervisor, SupervisorClient, SupervisorConfig};
use threadlane_native::{
    ConnectionIdentity, OperatingGuideIdentity, OperatorEnrollRequest, PairingStore,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader, Lines},
    process::{Child, ChildStdin, ChildStdout, Command},
    time::timeout,
};

struct IsolatedMcp {
    process: Child,
    input: ChildStdin,
    output: Lines<BufReader<ChildStdout>>,
    request_id: u64,
}

impl IsolatedMcp {
    async fn spawn(binary: &Path, state_dir: &Path, pairing_dir: &Path) -> Self {
        let mut process = Command::new(binary)
            .env_clear()
            .arg("--state-dir")
            .arg(state_dir)
            .arg("--pairing-dir")
            .arg(pairing_dir)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .expect("spawn isolated MCP");
        let input = process.stdin.take().expect("child stdin");
        let output = BufReader::new(process.stdout.take().expect("child stdout")).lines();
        let mut mcp = Self {
            process,
            input,
            output,
            request_id: 0,
        };
        mcp.request(
            "initialize",
            json!({
                "protocolVersion": "2024-11-05",
                "capabilities": {},
                "clientInfo": {"name": "isolated-guide-fixture", "version": "1"},
            }),
        )
        .await;
        mcp.send(json!({"jsonrpc": "2.0", "method": "notifications/initialized"}))
            .await;
        mcp
    }

    async fn send(&mut self, request: Value) {
        let mut bytes = serde_json::to_vec(&request).expect("serialize MCP request");
        bytes.push(b'\n');
        self.input.write_all(&bytes).await.expect("write request");
    }

    async fn request(&mut self, method: &str, params: Value) -> Value {
        self.request_id += 1;
        let id = self.request_id;
        self.send(json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params}))
            .await;
        timeout(Duration::from_secs(10), async {
            loop {
                let line = self
                    .output
                    .next_line()
                    .await
                    .expect("read MCP pipe")
                    .expect("MCP exited");
                let response: Value = serde_json::from_str(&line).expect("MCP JSON");
                if response["id"] == id {
                    assert!(response["error"].is_null(), "{method}: MCP error");
                    return response["result"].clone();
                }
            }
        })
        .await
        .expect("MCP reply deadline")
    }

    async fn tool(&mut self, name: &str) -> Value {
        let result = self
            .request("tools/call", json!({"name": name, "arguments": {}}))
            .await;
        assert_ne!(
            result["isError"], true,
            "{name} refused in isolated fixture"
        );
        result["structuredContent"].clone()
    }

    async fn enroll(&mut self, store: &PairingStore, binding: &str, thread: &str) {
        let reply = self.tool("connection_identity").await;
        let identity: ConnectionIdentity =
            serde_json::from_value(reply["data"].clone()).expect("unbound connection identity");
        assert_eq!(Some(identity.server_pid), self.process.id());
        store
            .enroll(
                &store.operator_token().expect("operator token"),
                OperatorEnrollRequest {
                    connection_nonce: identity.connection_nonce,
                    epoch_id: identity.epoch_id,
                    binding_id: binding.to_owned(),
                    thread_id: thread.to_owned(),
                    project_id: Some("guide-fixture-project".to_owned()),
                },
            )
            .expect("enroll isolated fixture connection");
    }

    async fn close(self) {
        let Self {
            mut process, input, ..
        } = self;
        drop(input);
        let status = timeout(Duration::from_secs(5), process.wait())
            .await
            .expect("MCP exit deadline")
            .expect("wait for MCP exit");
        assert!(status.success(), "isolated MCP failed");
    }
}

#[tokio::test]
async fn busy_original_chat_and_new_chat_keep_their_own_serving_processes() {
    let root = tempdir().expect("private fixture directory");
    let state = root.path().join("state");
    let pairing_dir = root.path().join("pairing");
    let runtime = Supervisor::start(SupervisorConfig {
        state_dir: state.clone(),
        tick_interval: Duration::from_secs(60),
        codex: None,
        workers: None,
    })
    .await
    .expect("fixture supervisor");
    let client = SupervisorClient::from_state_dir(&state).expect("fixture client");
    let store = PairingStore::open(&pairing_dir).expect("fixture pairing store");
    let current = Path::new(env!("CARGO_BIN_EXE_threadlane-native-mcp"));
    // CI exercises two processes from the candidate. A local release check may
    // supply an earlier known package to reproduce a real guide difference.
    let previous = std::env::var_os("THREADLANE_TEST_PREVIOUS_NATIVE_MCP");

    let original_binding = client
        .create_binding("0196ed00-0000-7000-8000-000000000051", "Original chat")
        .await
        .expect("original binding");
    let mut old = IsolatedMcp::spawn(
        previous.as_deref().map(Path::new).unwrap_or(current),
        &state,
        &pairing_dir,
    )
    .await;
    old.enroll(
        &store,
        &original_binding.binding_id,
        &original_binding.thread_uuid,
    )
    .await;
    let original_guide = old.tool("operating_guide").await;
    assert_eq!(original_guide["binding_id"], original_binding.binding_id);

    let original_client = ScopedClient::from_state_dir(&state, original_binding.binding_id.clone())
        .expect("original scoped client");
    original_client
        .start_demo(
            "start-before-new-chat".to_owned(),
            "Busy isolation fixture".to_owned(),
            Some(60_000),
        )
        .await
        .expect("busy original chat");
    let original_status = client
        .status(&original_binding.binding_id)
        .await
        .expect("original status");
    assert_eq!(original_status.active_runs, 1);

    let new_binding = client
        .create_binding("0196ed00-0000-7000-8000-000000000052", "New chat")
        .await
        .expect("new binding");
    let mut new = IsolatedMcp::spawn(current, &state, &pairing_dir).await;
    new.enroll(&store, &new_binding.binding_id, &new_binding.thread_uuid)
        .await;
    assert_ne!(new.process.id(), old.process.id());
    let new_guide = new.tool("operating_guide").await;
    assert_eq!(new_guide["binding_id"], new_binding.binding_id);
    let data = &new_guide["data"];
    assert_eq!(data["serving_process_id"], json!(new.process.id()));
    assert_eq!(
        data["guide_identity"],
        json!(OperatingGuideIdentity::current())
    );
    assert_eq!(
        data["guide_identity"]["guide_sha256"],
        format!(
            "{:x}",
            Sha256::digest(data["guide_markdown"].as_str().expect("guide text"))
        )
    );
    if previous.is_some() {
        assert_ne!(
            original_guide["data"]["guide_markdown"],
            data["guide_markdown"]
        );
    } else {
        assert_eq!(
            original_guide["data"]["serving_process_id"],
            json!(old.process.id())
        );
        assert_eq!(
            original_guide["data"]["guide_identity"],
            data["guide_identity"]
        );
    }
    assert!(client
        .status(&new_binding.binding_id)
        .await
        .expect("new status")
        .recent_runs
        .is_empty());
    assert_eq!(old.tool("operating_guide").await, original_guide);
    assert_eq!(
        client
            .status(&original_binding.binding_id)
            .await
            .expect("original still busy"),
        original_status
    );
    new.close().await;
    old.close().await;
    runtime.shutdown().await;
}
