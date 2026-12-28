// =============================================================================
//    Copyright (c) 2025 - 2026 Haixing Hu.
//
//    SPDX-License-Identifier: Apache-2.0
//
//    Licensed under the Apache License, Version 2.0.
// =============================================================================
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::extract::State;
use axum::extract::ws::WebSocketUpgrade;
use axum::http::HeaderMap;
use axum::http::header::SEC_WEBSOCKET_PROTOCOL;
use axum::response::Response;
use axum::routing::get;
use futures_util::SinkExt;
use futures_util::StreamExt;
use qubit_atomic::Atomic;
use qubit_web::ServerOptions;
use qubit_web::WebServer;
use qubit_web::WsSession;
use qubit_web::WsUpgradePolicy;
use tokio::net::TcpStream;
use tokio::sync::oneshot;
use tokio::time::timeout;
use tokio_rustls::rustls::CertificateError;
use tokio_rustls::rustls::ClientConfig;
use tokio_rustls::rustls::RootCertStore;
use tokio_rustls::rustls::crypto::aws_lc_rs;
use tokio_tungstenite::Connector;
use tokio_tungstenite::MaybeTlsStream;
use tokio_tungstenite::WebSocketStream;
use tokio_tungstenite::connect_async_tls_with_config;
use tokio_tungstenite::tungstenite::Error;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::handshake::client::Response as UpgradeResponse;

#[derive(Clone)]
struct AppState {
    context: qubit_web::ServerContext,
    policy: WsUpgradePolicy,
    handlers: Arc<Atomic<usize>>,
}

async fn echo(State(state): State<AppState>, headers: HeaderMap, upgrade: WebSocketUpgrade) -> Response {
    state.handlers.seq_cst().fetch_inc();
    state.policy.on_upgrade(
        upgrade.protocols(["echo.v1"]),
        &headers,
        state.context,
        |mut session: WsSession| async move {
            while let Some(Ok(message)) = session.recv().await {
                if session.try_send(message).is_err() {
                    break;
                }
            }
        },
    )
}

struct RunningServer {
    address: SocketAddr,
    shutdown: Option<oneshot::Sender<()>>,
    task: tokio::task::JoinHandle<Result<qubit_web::ShutdownReport, qubit_web::WebServerError>>,
    handlers: Arc<Atomic<usize>>,
}

async fn start_server() -> RunningServer {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../tls");
    let tls = qubit_web::tls::TlsConfig::from_pem_files(root.join("https-h2-cert.pem"), root.join("https-h2-key.pem"))
        .await
        .expect("load localhost WSS certificate");
    let server = WebServer::bind_https(ServerOptions::new("127.0.0.1:0".parse().unwrap()), tls)
        .await
        .expect("bind WSS server");
    let address = server.local_addr();
    let handlers = Arc::new(Atomic::<usize>::new(0));
    let app = Router::new().route("/ws", get(echo)).with_state(AppState {
        context: server.context(),
        policy: WsUpgradePolicy::new(),
        handlers: handlers.clone(),
    });
    let (shutdown, receiver) = oneshot::channel();
    let task = tokio::spawn(server.serve(app, async move {
        let _ = receiver.await;
    }));
    RunningServer {
        address,
        shutdown: Some(shutdown),
        task,
        handlers,
    }
}

fn roots() -> RootCertStore {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../tls/https-h2-cert.pem");
    let pem = std::fs::read(root).expect("read test trust root");
    let cert = rustls_pemfile::certs(&mut std::io::Cursor::new(pem))
        .next()
        .unwrap()
        .unwrap();
    let mut roots = RootCertStore::empty();
    roots.add(cert).unwrap();
    roots
}

async fn connect(
    address: SocketAddr,
    roots: RootCertStore,
) -> Result<(WebSocketStream<MaybeTlsStream<TcpStream>>, UpgradeResponse), Error> {
    let config = ClientConfig::builder_with_provider(Arc::new(aws_lc_rs::default_provider()))
        .with_safe_default_protocol_versions()
        .expect("AWS-LC supports the default TLS versions")
        .with_root_certificates(roots)
        .with_no_client_auth();
    let connector = Connector::Rustls(Arc::new(config));
    let mut request = format!("wss://localhost:{}/ws", address.port()).into_client_request()?;
    request
        .headers_mut()
        .insert(SEC_WEBSOCKET_PROTOCOL, "echo.v1".parse().unwrap());
    connect_async_tls_with_config(request, None, false, Some(connector)).await
}

#[tokio::test]
async fn test_trusted_wss_handshake_subprotocol_echo_and_close() {
    let mut server = start_server().await;
    let (mut session, response) = timeout(Duration::from_secs(3), connect(server.address, roots()))
        .await
        .unwrap()
        .expect("trusted TLS and WebSocket handshake");
    assert_eq!(response.status(), 101);
    assert_eq!(response.headers()[SEC_WEBSOCKET_PROTOCOL], "echo.v1");
    session.send(Message::Text("hello over WSS".into())).await.unwrap();
    assert_eq!(
        timeout(Duration::from_secs(3), session.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap(),
        Message::Text("hello over WSS".into())
    );
    timeout(Duration::from_secs(3), session.close(None))
        .await
        .unwrap()
        .unwrap();
    let close = timeout(Duration::from_secs(3), session.next()).await.unwrap();
    assert!(matches!(close, Some(Ok(Message::Close(_)))));
    let _ = server.shutdown.take().unwrap().send(());
    let report = timeout(Duration::from_secs(3), server.task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(report.graceful);
    assert_eq!(report.unfinished_managed_sessions, 0);
}

#[tokio::test]
async fn test_empty_exclusive_root_rejects_tls_without_entering_handler() {
    let mut server = start_server().await;
    let error = match timeout(Duration::from_secs(3), connect(server.address, RootCertStore::empty()))
        .await
        .expect("TLS rejection must not be an outer timeout")
    {
        Ok(_) => panic!("empty roots must reject the server certificate"),
        Err(error) => error,
    };
    let Error::Io(error) = error else {
        panic!("expected TLS certificate rejection, got {error:?}");
    };
    assert!(matches!(
        error
            .get_ref()
            .and_then(|source| source.downcast_ref::<tokio_rustls::rustls::Error>()),
        Some(tokio_rustls::rustls::Error::InvalidCertificate(
            CertificateError::UnknownIssuer
        ))
    ));
    assert_eq!(server.handlers.load_seq_cst(), 0);
    let (mut valid, _) = timeout(Duration::from_secs(3), connect(server.address, roots()))
        .await
        .unwrap()
        .unwrap();
    valid.close(None).await.unwrap();
    let close = timeout(Duration::from_secs(3), valid.next()).await.unwrap();
    assert!(matches!(close, Some(Ok(Message::Close(_)))));
    assert_eq!(server.handlers.load_seq_cst(), 1);
    let _ = server.shutdown.take().unwrap().send(());
    let report = timeout(Duration::from_secs(3), server.task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(report.graceful);
}

#[tokio::test]
async fn test_server_shutdown_terminates_active_wss_session_gracefully() {
    let mut server = start_server().await;
    let (mut session, _) = timeout(Duration::from_secs(3), connect(server.address, roots()))
        .await
        .unwrap()
        .unwrap();
    let _ = server.shutdown.take().unwrap().send(());
    let close = timeout(Duration::from_secs(3), session.next()).await.unwrap();
    assert!(matches!(close, Some(Ok(Message::Close(_)))));
    timeout(Duration::from_secs(3), session.flush()).await.unwrap().unwrap();
    let report = timeout(Duration::from_secs(3), server.task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(report.graceful);
    assert_eq!(report.unfinished_managed_sessions, 0);
}
