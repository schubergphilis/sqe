//! Integration tests for the PrepareRequest handler going through the
//! `QueryExecutor` trait.

use crate::support;

use std::sync::Arc;

use sqe_quack_server::QueryError;
use sqe_quack_wire::data_chunk::{LogicalTypeId, VectorData};
use sqe_quack_wire::message::{
    decode_message, encode_message, ConnectionRequest, MessageHeader, MessageType, PrepareRequest,
    QuackMessage,
};

use support::{accept_provider, spawn_server_with, spawn_server_with_executor, ErroringExecutor};

async fn connect(base: &str) -> String {
    let header = MessageHeader {
        r#type: MessageType::ConnectionRequest,
        connection_id: String::new(),
        client_query_id: None,
    };
    let body = QuackMessage::ConnectionRequest(ConnectionRequest {
        auth_string: "super_secret".to_string(),
        client_duckdb_version: "v1.5.2".to_string(),
        client_platform: "test".to_string(),
        min_supported_quack_version: 1,
        max_supported_quack_version: 1,
    });
    let resp = reqwest::Client::new()
        .post(format!("{base}/quack"))
        .header("content-type", "application/vnd.duckdb")
        .body(encode_message(&header, &body))
        .send()
        .await
        .unwrap();
    let (resp_header, _) = decode_message(&resp.bytes().await.unwrap()).unwrap();
    resp_header.connection_id
}

async fn send_prepare(base: &str, connection_id: &str, sql: &str) -> Vec<u8> {
    let header = MessageHeader {
        r#type: MessageType::PrepareRequest,
        connection_id: connection_id.to_string(),
        client_query_id: Some(1),
    };
    let body = QuackMessage::PrepareRequest(PrepareRequest {
        sql_query: sql.to_string(),
    });
    let resp = reqwest::Client::new()
        .post(format!("{base}/quack"))
        .header("content-type", "application/vnd.duckdb")
        .body(encode_message(&header, &body))
        .send()
        .await
        .unwrap();
    resp.bytes().await.unwrap().to_vec()
}

#[tokio::test]
async fn prepare_request_returns_prepare_response_with_result_chunk() {
    let base = spawn_server_with(accept_provider()).await;
    let connection_id = connect(&base).await;
    let response_bytes = send_prepare(&base, &connection_id, "SELECT x FROM t").await;

    let (resp_header, resp_body) = decode_message(&response_bytes).unwrap();
    assert_eq!(resp_header.r#type, MessageType::PrepareResponse);
    assert_eq!(resp_header.connection_id, connection_id);
    assert_eq!(resp_header.client_query_id, Some(1));

    match resp_body {
        QuackMessage::PrepareResponse(r) => {
            assert_eq!(r.result_names, vec!["x".to_string()]);
            assert_eq!(r.result_types.len(), 1);
            assert_eq!(r.result_types[0].id, LogicalTypeId::Integer);
            assert!(!r.needs_more_fetch);
            assert_eq!(r.results.len(), 1);
            assert_eq!(r.results[0].row_count, 3);
            assert_eq!(r.results[0].columns.len(), 1);
            match &r.results[0].columns[0].data {
                VectorData::Fixed(bytes) => {
                    let expected: Vec<u8> =
                        [1i32, 2, 3].iter().flat_map(|v| v.to_le_bytes()).collect();
                    assert_eq!(bytes, &expected);
                }
                other => panic!("expected Fixed VectorData, got {other:?}"),
            }
        }
        other => panic!("expected PrepareResponse, got {other:?}"),
    }
}

#[tokio::test]
async fn prepare_request_with_unknown_connection_id_is_rejected() {
    let base = spawn_server_with(accept_provider()).await;
    let response_bytes = send_prepare(&base, "not-a-real-id", "SELECT 1").await;
    let (_, resp_body) = decode_message(&response_bytes).unwrap();
    match resp_body {
        QuackMessage::ErrorResponse(e) => assert!(e.message.starts_with("SQE-AUTH")),
        other => panic!("expected ErrorResponse, got {other:?}"),
    }
}

#[tokio::test]
async fn executor_error_mapping_table() {
    // (label, executor error, sql, message prefix (None = exact match only),
    // exact message (None = not asserted), must contain, must not contain)
    type Case = (
        &'static str,
        fn() -> QueryError,
        &'static str,
        Option<&'static str>,
        Option<&'static str>,
        &'static [&'static str],
        &'static [&'static str],
    );
    let cases: [Case; 4] = [
        (
            "executor_parse_error_maps_to_sqe_parse",
            || QueryError::Parse("unexpected token at line 1".to_string()),
            "SELEKT 1",
            Some("SQE-PARSE"),
            None,
            &["unexpected token"],
            &[],
        ),
        (
            "executor_execution_error_maps_to_sqe_exec",
            || QueryError::Execution("table 'orders' not found".to_string()),
            "SELECT * FROM orders",
            Some("SQE-EXEC"),
            None,
            &["table 'orders' not found"],
            &[],
        ),
        // Don't leak the policy reason. That's the row-filter / mask payload.
        (
            "executor_policy_error_does_not_leak_reason_to_client",
            || QueryError::Policy("user lacks read on hr.salaries".to_string()),
            "SELECT * FROM hr.salaries",
            None,
            Some("SQE-POLICY: access denied"),
            &[],
            &["salaries", "user lacks"],
        ),
        (
            "executor_internal_error_does_not_leak_details",
            || QueryError::Internal("panic in plan optimisation".to_string()),
            "SELECT 1",
            None,
            Some("SQE-EXEC: internal execution error"),
            &[],
            &["panic"],
        ),
    ];
    let mut failures = Vec::new();
    for (label, error, sql, prefix, exact, contains, absent) in cases {
        let executor = Arc::new(ErroringExecutor { error });
        let base = spawn_server_with_executor(accept_provider(), executor).await;
        let connection_id = connect(&base).await;
        let response_bytes = send_prepare(&base, &connection_id, sql).await;
        let (_, resp_body) = decode_message(&response_bytes).unwrap();
        let QuackMessage::ErrorResponse(e) = resp_body else {
            failures.push(format!(
                "{label}: expected ErrorResponse, got {resp_body:?}"
            ));
            continue;
        };
        let msg = &e.message;
        if let Some(p) = prefix {
            if !msg.starts_with(p) {
                failures.push(format!("{label}: {msg:?} does not start with {p:?}"));
            }
        }
        if let Some(want) = exact {
            if msg != want {
                failures.push(format!("{label}: got {msg:?}, want {want:?}"));
            }
        }
        for s in contains {
            if !msg.contains(s) {
                failures.push(format!("{label}: {msg:?} lacks {s:?}"));
            }
        }
        for s in absent {
            if msg.contains(s) {
                failures.push(format!("{label}: {msg:?} leaked {s:?}"));
            }
        }
    }
    assert!(failures.is_empty(), "{failures:#?}");
}
