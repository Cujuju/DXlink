use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::task::{Context, Poll};

use futures_util::{Stream, StreamExt};
use serde::{Deserialize, Serialize};
use serde_json::json;
use tokio::sync::mpsc;

use crate::core::testing::MockClient;
use crate::core::{ChannelState, DXLinkChannel};

use super::tests::{FailingSerialize, HookClient, data_msg, poll_once};
use super::{RpcError, RpcOptions, RpcService};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Req {
    seq: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Res {
    ok: u32,
}

struct CountingStream<S> {
    inner: S,
    polls: Arc<AtomicUsize>,
    dropped: Arc<AtomicBool>,
}

impl<S: Stream + Unpin> Stream for CountingStream<S> {
    type Item = S::Item;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.polls.fetch_add(1, Ordering::SeqCst);
        Pin::new(&mut self.inner).poll_next(cx)
    }
}

impl<S> Drop for CountingStream<S> {
    fn drop(&mut self) {
        self.dropped.store(true, Ordering::SeqCst);
    }
}

struct UnboundedRxStream<T>(mpsc::UnboundedReceiver<T>);

impl<T> Stream for UnboundedRxStream<T> {
    type Item = T;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.0.poll_recv(cx)
    }
}

async fn yield_times(n: usize) {
    for _ in 0..n {
        tokio::task::yield_now().await;
    }
}

#[tokio::test]
async fn stream_input_polled_only_while_opened_and_end_sends_nothing() {
    let client = Arc::new(MockClient::new());
    let svc = RpcService::new(Arc::clone(&client) as _, "RPC", RpcOptions::default());

    let (tx, rx) = mpsc::unbounded_channel();
    tx.send(Req { seq: 1 }).unwrap();

    let polls = Arc::new(AtomicUsize::new(0));
    let dropped = Arc::new(AtomicBool::new(false));
    let input = CountingStream {
        inner: UnboundedRxStream(rx),
        polls: Arc::clone(&polls),
        dropped: Arc::clone(&dropped),
    };

    let mut out = svc.stream_stream::<_, Res>("bidi", input);
    assert!(poll_once(&mut out).is_pending());

    let ch = Arc::clone(&client.channels()[0]);
    yield_times(5).await;
    assert_eq!(polls.load(Ordering::SeqCst), 0);
    assert!(ch.sent_messages().is_empty());

    ch.set_state(ChannelState::Opened);
    yield_times(5).await;
    assert!(polls.load(Ordering::SeqCst) >= 1);
    assert_eq!(ch.sent_messages(), vec![data_msg(json!({ "seq": 1 }))]);

    tx.send(Req { seq: 2 }).unwrap();
    yield_times(5).await;
    assert_eq!(
        ch.sent_messages(),
        vec![data_msg(json!({ "seq": 1 })), data_msg(json!({ "seq": 2 }))]
    );

    drop(tx);
    yield_times(5).await;
    assert_eq!(ch.sent_messages().len(), 2);
    assert_eq!(ch.state(), ChannelState::Opened);

    ch.push_message(data_msg(json!({ "ok": 100 })));
    ch.set_state(ChannelState::Closed);
    assert_eq!(out.next().await.unwrap().unwrap(), Res { ok: 100 });
    assert!(out.next().await.is_none());
}

#[tokio::test]
async fn stream_input_error_ends_output_and_closes_channel() {
    let client = Arc::new(MockClient::new());
    let svc = RpcService::new(Arc::clone(&client) as _, "RPC", RpcOptions::default());

    let (tx, rx) = mpsc::unbounded_channel::<Result<Req, RpcError>>();
    let mut out = svc.try_stream_stream::<_, Res>("bidi", UnboundedRxStream(rx));
    assert!(poll_once(&mut out).is_pending());

    let ch = Arc::clone(&client.channels()[0]);
    ch.set_state(ChannelState::Opened);
    tx.send(Ok(Req { seq: 1 })).unwrap();
    tx.send(Err(RpcError::Input(Box::new(std::io::Error::other(
        "input broke",
    )))))
    .unwrap();

    match out.next().await {
        Some(Err(RpcError::Input(e))) => assert_eq!(e.to_string(), "input broke"),
        other => panic!("expected Input error, got {other:?}"),
    }
    assert_eq!(ch.sent_messages(), vec![data_msg(json!({ "seq": 1 }))]);
    assert_eq!(ch.state(), ChannelState::Closed);
    assert!(out.next().await.is_none());
}

#[tokio::test]
async fn stream_encode_error_ends_output_and_closes_channel() {
    let client = Arc::new(MockClient::new());
    let svc = RpcService::new(Arc::clone(&client) as _, "RPC", RpcOptions::default());

    let mut out =
        svc.stream_stream::<_, Res>("bidi", futures_util::stream::iter([FailingSerialize]));
    assert!(poll_once(&mut out).is_pending());
    let ch = Arc::clone(&client.channels()[0]);
    ch.set_state(ChannelState::Opened);

    assert!(matches!(out.next().await, Some(Err(RpcError::Encode(_)))));
    assert_eq!(ch.state(), ChannelState::Closed);
    assert!(out.next().await.is_none());
}

#[tokio::test]
async fn stream_input_not_ready_when_channel_not_opened_at_send() {
    let client = Arc::new(HookClient::new(false, true));
    let svc = RpcService::new(Arc::clone(&client) as _, "RPC", RpcOptions::default());

    let mut out = svc.stream_stream::<_, Res>("bidi", futures_util::stream::iter([Req { seq: 1 }]));
    assert!(poll_once(&mut out).is_pending());
    let ch = Arc::clone(&client.inner.channels()[0]);
    ch.set_state(ChannelState::Opened);

    assert!(matches!(out.next().await, Some(Err(RpcError::NotReady))));
    assert_eq!(ch.state(), ChannelState::Closed);
    assert!(out.next().await.is_none());
}

#[tokio::test]
async fn dropping_stream_aborts_input_task_and_closes_channel() {
    let client = Arc::new(MockClient::new());
    let svc = RpcService::new(Arc::clone(&client) as _, "RPC", RpcOptions::default());

    let polls = Arc::new(AtomicUsize::new(0));
    let dropped = Arc::new(AtomicBool::new(false));
    let input = CountingStream {
        inner: futures_util::stream::pending::<Req>(),
        polls: Arc::clone(&polls),
        dropped: Arc::clone(&dropped),
    };

    let mut out = svc.stream_stream::<_, Res>("bidi", input);
    assert!(poll_once(&mut out).is_pending());
    let ch = Arc::clone(&client.channels()[0]);
    ch.set_state(ChannelState::Opened);
    yield_times(5).await;
    assert!(!dropped.load(Ordering::SeqCst));

    drop(out);
    yield_times(5).await;
    assert!(dropped.load(Ordering::SeqCst));
    assert_eq!(ch.state(), ChannelState::Closed);
}

#[tokio::test]
async fn already_opened_channel_streams_input_immediately() {
    let client = Arc::new(HookClient::new(true, false));
    let svc = RpcService::new(Arc::clone(&client) as _, "RPC", RpcOptions::default());

    let mut out = svc.stream_stream::<_, Res>("bidi", futures_util::stream::iter([Req { seq: 9 }]));
    assert!(poll_once(&mut out).is_pending());

    yield_times(5).await;
    let ch = Arc::clone(&client.inner.channels()[0]);
    assert_eq!(ch.sent_messages(), vec![data_msg(json!({ "seq": 9 }))]);

    ch.push_message(data_msg(json!({ "ok": 9 })));
    ch.set_state(ChannelState::Closed);
    assert_eq!(out.next().await.unwrap().unwrap(), Res { ok: 9 });
    assert!(out.next().await.is_none());
}
