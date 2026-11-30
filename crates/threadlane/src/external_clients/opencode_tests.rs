use std::fs::File;
use std::os::unix::fs::symlink;

use axum::{extract::Path as RoutePath, routing::get, Json, Router};
use serde_json::json;
use tokio::io::{split, AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;

use crate::{Supervisor, SupervisorConfig};
use threadlane_core::BacklogItemKind;

use super::*;

#[tokio::test]
async fn opencode_stdio_reads_each_call_scope_from_verified_parent_and_metadata() {
    let dir = tempfile::tempdir().unwrap();
    let selected_project = dir.path().join("project");
    let alternate_project = dir.path().join("another");
    fs::create_dir(&selected_project).unwrap();
    fs::create_dir(&alternate_project).unwrap();
    let alias = dir.path().join("alias");
    symlink(&selected_project, &alias).unwrap();
    let database = dir.path().join("owned.db");
    let database_handle = File::create(&database).unwrap();
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let std::net::SocketAddr::V4(address) = listener.local_addr().unwrap() else {
        panic!("fixture must bind to IPv4");
    };
    let expected = linux::process(std::process::id()).unwrap();
    let project = selected_project.to_str().unwrap().to_owned();
    let server_url = format!("http://{address}");
    let router = Router::new()
        .route(
            "/api/info",
            get(move || async move {
                Json(json!({"version": "2.4.2", "pid": expected.pid, "urls": [server_url]}))
            }),
        )
        .route(
            "/api/session/active",
            get(|| async { Json(json!({"data": {"ses_A": {}}})) }),
        )
        .route(
            "/api/session/{id}",
            get(move |RoutePath(id): RoutePath<String>| async move {
                let directory = if id == "ses_WrongProject" {
                    alternate_project
                } else {
                    alias
                };
                Json(json!({"data": {
                    "id": id, "location": {"directory": directory}, "time": {}
                }}))
            }),
        );
    let fixture = tokio::spawn(async { axum::serve(listener, router).await.unwrap() });

    let state = dir.path().join("control");
    let supervisor = Supervisor::start(SupervisorConfig {
        state_dir: state.clone(),
        tick_interval: Duration::from_millis(15),
        codex: None,
        workers: None,
    })
    .await
    .unwrap();
    let control = SupervisorClient::from_state_dir(&state).unwrap();
    let adapter = OpenCodeAdapter {
        control: control.clone(),
        source: OpenCodeSource {
            expected,
            address,
            executable: linux::executable(expected.pid).unwrap(),
            instance: opencode_instance(&database, address).unwrap(),
            database,
            project,
            http: reqwest::Client::builder().no_proxy().build().unwrap(),
            password: "local-fixture".into(),
        },
    };
    let (_, left, _) = adapter.binding("ses_A", true).await.unwrap();
    let (_, right, _) = adapter.binding("ses_B", true).await.unwrap();
    for (binding, title) in [(&left, "Left only"), (&right, "Right only")] {
        control
            .clone()
            .scoped(binding)
            .unwrap()
            .create_backlog_item(
                "same-key".into(),
                title.into(),
                "No cross-chat reads".into(),
                "Fixture".into(),
                BacklogItemKind::Coworker,
            )
            .await
            .unwrap();
    }

    let (server_io, client_io) = tokio::io::duplex(128 * 1024);
    let server = OpenCodeMcp {
        adapter,
        tool_router: OpenCodeMcp::tool_router(),
    };
    let wire = tokio::spawn(async move {
        server
            .serve(server_io)
            .await
            .unwrap()
            .waiting()
            .await
            .unwrap();
    });
    let (reader, mut writer) = split(client_io);
    let mut reader = BufReader::new(reader).lines();
    let initialize = json!({
        "jsonrpc": "2.0", "id": 1, "method": "initialize",
        "params": {"protocolVersion": "2025-11-25", "capabilities": {},
                   "clientInfo": {"name": "local-fixture", "version": "1"}}
    });
    write_frame(&mut writer, initialize).await;
    let initialized = response(&mut reader).await;
    assert!(initialized["result"]["instructions"]
        .as_str()
        .is_some_and(|instructions| instructions.ends_with(NATIVE_CHAT_PROJECT_POLICY)));
    write_frame(
        &mut writer,
        json!({"jsonrpc":"2.0", "method":"notifications/initialized"}),
    )
    .await;
    write_frame(
        &mut writer,
        json!({"jsonrpc":"2.0", "id":2, "method":"tools/list", "params":{}}),
    )
    .await;
    let listed = response(&mut reader).await;
    let tools = listed["result"]["tools"].as_array().unwrap();
    assert_eq!(tools.len(), 2);
    assert!(tools
        .iter()
        .all(|tool| tool["annotations"]["readOnlyHint"] == true));

    // A shared MCP pipe can receive reads for both chats before either reply returns.
    write_frame(
        &mut writer,
        call(3, "backlog_list", json!({}), Some("ses_A")),
    )
    .await;
    write_frame(
        &mut writer,
        call(4, "backlog_list", json!({}), Some("ses_B")),
    )
    .await;
    for _ in 0..2 {
        let reply = response(&mut reader).await;
        let (binding, title) = match reply["id"].as_u64() {
            Some(3) => (left.as_str(), "Left only"),
            Some(4) => (right.as_str(), "Right only"),
            _ => panic!("unexpected MCP reply: {reply}"),
        };
        assert_page(reply, binding, title);
    }
    write_frame(
        &mut writer,
        call(5, "backlog_list", json!({}), Some("ses_A")),
    )
    .await;
    assert_page(response(&mut reader).await, &left, "Left only");

    for (id, session, activity) in [(6, "ses_A", "active"), (7, "ses_B", "idle")] {
        write_frame(&mut writer, call(id, "status", json!({}), Some(session))).await;
        let reply = response(&mut reader).await;
        assert_eq!(
            reply["result"]["structuredContent"]["activity_observation"],
            activity
        );
    }
    for (id, arguments, metadata) in [
        (8, json!({"session_id": "ses_A"}), None),
        (9, json!({}), Some("ses_unenrolled")),
        (10, json!({}), Some("ses_WrongProject")),
    ] {
        write_frame(&mut writer, call(id, "backlog_list", arguments, metadata)).await;
        assert_refused(response(&mut reader).await);
    }

    // Keeping the listener but losing the selected database handle cannot retain the scope.
    drop(database_handle);
    write_frame(&mut writer, call(11, "status", json!({}), Some("ses_A"))).await;
    assert_refused(response(&mut reader).await);
    assert!(control.list_bindings().await.unwrap().is_empty());
    wire.abort();
    fixture.abort();
    supervisor.shutdown().await;
}

fn assert_page(reply: Value, binding: &str, title: &str) {
    let page = &reply["result"]["structuredContent"];
    assert_eq!(page["binding_id"], binding, "{reply}");
    assert_eq!(page["data"]["items"].as_array().unwrap().len(), 1);
    assert_eq!(page["data"]["items"][0]["title"], title);
}

fn assert_refused(reply: Value) {
    assert!(
        reply.get("error").is_some() || reply["result"]["isError"] == true,
        "{reply}"
    );
    assert!(reply["result"].get("structuredContent").is_none());
}

async fn write_frame(writer: &mut (impl AsyncWriteExt + Unpin), frame: Value) {
    let line = format!("{frame}\n");
    writer.write_all(line.as_bytes()).await.unwrap();
}

async fn response(reader: &mut tokio::io::Lines<impl tokio::io::AsyncBufRead + Unpin>) -> Value {
    let line = tokio::time::timeout(Duration::from_secs(3), reader.next_line())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    serde_json::from_str(&line).unwrap()
}

fn call(id: u8, tool: &str, arguments: Value, session: Option<&str>) -> Value {
    let mut params = json!({"name": tool, "arguments": arguments});
    if let Some(session) = session {
        params["_meta"] = json!({OPENCODE_SESSION_META: session});
    }
    json!({"jsonrpc":"2.0", "id":id, "method":"tools/call", "params":params})
}
