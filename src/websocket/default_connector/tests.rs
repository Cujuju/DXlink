mod lifecycle;

use std::future::Future;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use serde_json::{Map, Value, json};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::handshake::server::{Request, Response};
use tokio_tungstenite::{WebSocketStream, accept_async, accept_hdr_async};

use super::{ConnectorOptions, DefaultWebSocketConnector, FrameDirection};
use crate::websocket::{WebSocketConnector, WireMessage};

pub(super) const IO_TIMEOUT: Duration = Duration::from_secs(5);
pub(super) const REFUSED_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

pub(super) async fn start_ws_server<F, Fut>(handler: F) -> (String, tokio::task::JoinHandle<()>)
where
    F: Fn(WebSocketStream<TcpStream>) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = ()> + Send + 'static,
{
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind test listener");
    let addr = listener.local_addr().expect("listener addr");
    let handler = Arc::new(handler);
    let task = tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let handler = Arc::clone(&handler);
            tokio::spawn(async move {
                if let Ok(ws) = accept_async(stream).await {
                    handler(ws).await;
                }
            });
        }
    });
    (format!("ws://{addr}"), task)
}

pub(super) async fn recv_timeout<T>(rx: &mut mpsc::UnboundedReceiver<T>, wait: Duration) -> T {
    timeout(wait, rx.recv())
        .await
        .expect("timed out waiting on channel")
        .expect("channel closed unexpectedly")
}

pub(super) fn wire(message_type: &str, channel: u64, value: Value) -> WireMessage {
    let payload = value
        .as_object()
        .cloned()
        .unwrap_or_else(Map::<String, Value>::new);
    WireMessage::new(message_type, channel, payload)
}

#[tokio::test]
async fn open_send_receive() {
    let (url, server) = start_ws_server(|mut ws| async move {
        if let Some(Ok(Message::Text(text))) = ws.next().await {
            let _ = ws.send(Message::Text(text)).await;
        }
        let _ = ws.next().await;
    })
    .await;

    let connector = DefaultWebSocketConnector::new(&url);
    assert_eq!(connector.url(), url);

    let (open_tx, mut open_rx) = mpsc::unbounded_channel();
    let (msg_tx, mut msg_rx) = mpsc::unbounded_channel();
    connector.set_open_listener(Box::new(move || {
        let _ = open_tx.send(());
    }));
    connector.set_message_listener(Box::new(move |msg| {
        let _ = msg_tx.send(msg);
    }));

    connector.start().expect("start connector");
    recv_timeout(&mut open_rx, IO_TIMEOUT).await;

    let outgoing = wire("SETUP", 0, json!({"version": "0.1-test"}));
    connector.send_message(&outgoing);

    let received = recv_timeout(&mut msg_rx, IO_TIMEOUT).await;
    assert_eq!(received, outgoing);

    connector.stop();
    server.abort();
}

#[tokio::test]
async fn sixty_four_bit_integers_survive() {
    let (url, server) = start_ws_server(|mut ws| async move {
        if let Some(Ok(Message::Text(text))) = ws.next().await {
            let _ = ws.send(Message::Text(text)).await;
        }
        let _ = ws.next().await;
    })
    .await;

    let connector = DefaultWebSocketConnector::new(&url);
    let (open_tx, mut open_rx) = mpsc::unbounded_channel();
    let (msg_tx, mut msg_rx) = mpsc::unbounded_channel();
    connector.set_open_listener(Box::new(move || {
        let _ = open_tx.send(());
    }));
    connector.set_message_listener(Box::new(move |msg| {
        let _ = msg_tx.send(msg);
    }));

    connector.start().expect("start connector");
    recv_timeout(&mut open_rx, IO_TIMEOUT).await;

    let above_f64_exact: i64 = 9_007_199_254_740_993;
    let outgoing = wire(
        "FEED_DATA",
        7,
        json!({
            "above53": above_f64_exact,
            "maxI64": i64::MAX,
            "minI64": i64::MIN,
            "maxU64": u64::MAX,
        }),
    );
    connector.send_message(&outgoing);

    let received = recv_timeout(&mut msg_rx, IO_TIMEOUT).await;
    assert_eq!(received.channel, 7);
    assert_eq!(
        received.payload.get("above53").and_then(Value::as_i64),
        Some(above_f64_exact)
    );
    assert_eq!(
        received.payload.get("maxI64").and_then(Value::as_i64),
        Some(i64::MAX)
    );
    assert_eq!(
        received.payload.get("minI64").and_then(Value::as_i64),
        Some(i64::MIN)
    );
    assert_eq!(
        received.payload.get("maxU64").and_then(Value::as_u64),
        Some(u64::MAX)
    );

    connector.stop();
    server.abort();
}

#[tokio::test]
async fn malformed_binary_and_ping_frames_skipped() {
    let (url, server) = start_ws_server(|mut ws| async move {
        let _ = ws.send(Message::Text("not json".into())).await;
        let _ = ws.send(Message::Text("[1, 2, 3]".into())).await;
        let _ = ws
            .send(Message::Text(r#"{"type":123,"channel":0}"#.into()))
            .await;
        let _ = ws
            .send(Message::Text(r#"{"type":"SETUP","channel":"0"}"#.into()))
            .await;
        let _ = ws.send(Message::Binary(vec![0, 1, 2, 3].into())).await;
        let _ = ws.send(Message::Ping(vec![9, 8].into())).await;
        let _ = ws
            .send(Message::Text(r#"{"type":"KEEPALIVE","channel":0}"#.into()))
            .await;
        let _ = ws.next().await;
    })
    .await;

    let connector = DefaultWebSocketConnector::new(&url);
    let (msg_tx, mut msg_rx) = mpsc::unbounded_channel();
    let (close_tx, mut close_rx) = mpsc::unbounded_channel();
    connector.set_message_listener(Box::new(move |msg| {
        let _ = msg_tx.send(msg);
    }));
    connector.set_close_listener(Box::new(move |reason, is_error, code| {
        let _ = close_tx.send((reason.to_owned(), is_error, code));
    }));

    connector.start().expect("start connector");
    let received = recv_timeout(&mut msg_rx, IO_TIMEOUT).await;
    assert_eq!(received.message_type, "KEEPALIVE");
    assert_eq!(received.channel, 0);
    assert!(close_rx.try_recv().is_err());

    connector.stop();
    server.abort();
}

#[tokio::test]
async fn headers_and_subprotocol_reach_server() {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind test listener");
    let addr = listener.local_addr().expect("listener addr");
    let (hdr_tx, mut hdr_rx) = mpsc::unbounded_channel();

    let server = tokio::spawn(async move {
        if let Ok((stream, _)) = listener.accept().await {
            let hdr_tx = hdr_tx.clone();
            let ws = accept_hdr_async(stream, move |req: &Request, mut resp: Response| {
                let custom = req
                    .headers()
                    .get("x-test-header")
                    .and_then(|v| v.to_str().ok())
                    .map(str::to_owned);
                let proto = req
                    .headers()
                    .get("sec-websocket-protocol")
                    .and_then(|v| v.to_str().ok())
                    .map(str::to_owned);
                let _ = hdr_tx.send((custom, proto));
                if let Some(proto_hdr) = req.headers().get("sec-websocket-protocol")
                    && let Ok(first) = proto_hdr.to_str()
                    && let Some(selected) = first.split(',').next()
                    && let Ok(val) = selected.trim().parse()
                {
                    resp.headers_mut().insert("sec-websocket-protocol", val);
                }
                Ok(resp)
            })
            .await;
            if let Ok(mut ws) = ws {
                let _ = ws.next().await;
            }
        }
    });

    let options = ConnectorOptions {
        protocols: vec!["dxlink.v1".to_owned(), "dxlink.v2".to_owned()],
        headers: vec![("X-Test-Header".to_owned(), "hello-world".to_owned())],
        ..ConnectorOptions::default()
    };
    let connector = DefaultWebSocketConnector::with_options(format!("ws://{addr}"), options);
    let (open_tx, mut open_rx) = mpsc::unbounded_channel();
    connector.set_open_listener(Box::new(move || {
        let _ = open_tx.send(());
    }));

    connector.start().expect("start connector");
    let (custom, proto) = recv_timeout(&mut hdr_rx, IO_TIMEOUT).await;
    assert_eq!(custom.as_deref(), Some("hello-world"));
    assert_eq!(proto.as_deref(), Some("dxlink.v1, dxlink.v2"));
    recv_timeout(&mut open_rx, IO_TIMEOUT).await;

    connector.stop();
    server.abort();
}

#[tokio::test]
async fn frame_listener_sees_outbound_and_inbound_text() {
    let (url, server) = start_ws_server(|mut ws| async move {
        if let Some(Ok(Message::Text(text))) = ws.next().await {
            let _ = ws.send(Message::Text(text)).await;
        }
        let _ = ws.next().await;
    })
    .await;

    let frames = Arc::new(Mutex::new(Vec::new()));
    let (frame_tx, mut frame_rx) = mpsc::unbounded_channel();
    let frames_ref = Arc::clone(&frames);
    let options = ConnectorOptions {
        frame_listener: Some(Arc::new(move |dir, raw| {
            frames_ref
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .push((dir, raw.to_owned()));
            let _ = frame_tx.send((dir, raw.to_owned()));
        })),
        ..ConnectorOptions::default()
    };

    let connector = DefaultWebSocketConnector::with_options(&url, options);
    let (open_tx, mut open_rx) = mpsc::unbounded_channel();
    connector.set_open_listener(Box::new(move || {
        let _ = open_tx.send(());
    }));

    connector.start().expect("start connector");
    recv_timeout(&mut open_rx, IO_TIMEOUT).await;

    let msg = wire("KEEPALIVE", 0, json!({}));
    connector.send_message(&msg);

    let first = recv_timeout(&mut frame_rx, IO_TIMEOUT).await;
    let second = recv_timeout(&mut frame_rx, IO_TIMEOUT).await;
    assert_eq!(first.0, FrameDirection::Outbound);
    assert_eq!(second.0, FrameDirection::Inbound);
    assert_eq!(first.1, second.1);

    connector.stop();
    server.abort();
}

#[tokio::test]
async fn validation_errors_from_start() {
    let bad_url = DefaultWebSocketConnector::new("not a valid url");
    assert!(bad_url.start().is_err());

    let http_url = DefaultWebSocketConnector::new("http://127.0.0.1:8080");
    assert!(http_url.start().is_err());

    let bad_header = DefaultWebSocketConnector::with_options(
        "ws://127.0.0.1:8080",
        ConnectorOptions {
            headers: vec![("bad header".to_owned(), "ok".to_owned())],
            ..ConnectorOptions::default()
        },
    );
    assert!(bad_header.start().is_err());

    let bad_header_value = DefaultWebSocketConnector::with_options(
        "ws://127.0.0.1:8080",
        ConnectorOptions {
            headers: vec![("X-Ok".to_owned(), "bad\r\nvalue".to_owned())],
            ..ConnectorOptions::default()
        },
    );
    assert!(bad_header_value.start().is_err());

    let bad_protocol = DefaultWebSocketConnector::with_options(
        "ws://127.0.0.1:8080",
        ConnectorOptions {
            protocols: vec!["bad protocol".to_owned()],
            ..ConnectorOptions::default()
        },
    );
    assert!(bad_protocol.start().is_err());
}

#[test]
fn start_without_runtime_returns_err() {
    let connector = DefaultWebSocketConnector::new("ws://127.0.0.1:8080");
    assert!(connector.start().is_err());
}
