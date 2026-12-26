use std::error::Error as _;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::task::{Context, Poll};

use futures_util::StreamExt;
use serde::{Deserialize, Serialize, Serializer};
use serde_json::{Map, Value, json};

use crate::core::testing::{MockChannel, MockClient};
use crate::core::{
    AuthState, ChannelMessage, ChannelNotReady, ChannelOptions, ChannelState, ConnectionDetails,
    ConnectionState, DXLinkChannel, DXLinkClient, DXLinkError, ErrorType, ListenerId, Scheduler,
    SendErrorFailure,
};

use super::{CallOptions, RpcError, RpcOptions, RpcService};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Ping {
    n: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Pong {
    reply: u32,
}

pub(super) struct FailingSerialize;

impl Serialize for FailingSerialize {
    fn serialize<S: Serializer>(&self, _serializer: S) -> Result<S::Ok, S::Error> {
        Err(serde::ser::Error::custom("cannot serialize"))
    }
}

pub(super) fn data_msg(payload: Value) -> ChannelMessage {
    let mut map = Map::new();
    map.insert("payload".to_owned(), payload);
    ChannelMessage::new("CHANNEL_DATA", map)
}

pub(super) fn poll_once<S: futures_util::Stream + Unpin>(stream: &mut S) -> Poll<Option<S::Item>> {
    let waker = futures_util::task::noop_waker();
    let mut cx = Context::from_waker(&waker);
    Pin::new(stream).poll_next(&mut cx)
}

pub(super) struct HookChannel {
    inner: Arc<MockChannel>,
    close_calls: Arc<AtomicUsize>,
    reject_send: Arc<AtomicBool>,
}

impl DXLinkChannel for HookChannel {
    fn id(&self) -> u64 {
        self.inner.id()
    }
    fn service(&self) -> &str {
        self.inner.service()
    }
    fn parameters(&self) -> &Map<String, Value> {
        self.inner.parameters()
    }
    fn send(&self, msg: ChannelMessage) -> Result<(), ChannelNotReady> {
        if self.reject_send.load(Ordering::SeqCst) {
            return Err(ChannelNotReady);
        }
        self.inner.send(msg)
    }
    fn send_error(&self, t: ErrorType, m: &str) -> Result<(), SendErrorFailure> {
        self.inner.send_error(t, m)
    }
    fn state(&self) -> ChannelState {
        self.inner.state()
    }
    fn close(&self) {
        self.close_calls.fetch_add(1, Ordering::SeqCst);
        self.inner.close();
    }
    fn add_message_listener(&self, l: Box<dyn Fn(&ChannelMessage) + Send + Sync>) -> ListenerId {
        self.inner.add_message_listener(l)
    }
    fn add_state_change_listener(
        &self,
        l: Box<dyn Fn(ChannelState, ChannelState) + Send + Sync>,
    ) -> ListenerId {
        self.inner.add_state_change_listener(l)
    }
    fn add_error_listener(&self, l: Box<dyn Fn(&DXLinkError) + Send + Sync>) -> ListenerId {
        self.inner.add_error_listener(l)
    }
    fn remove_message_listener(&self, id: ListenerId) {
        self.inner.remove_message_listener(id);
    }
    fn remove_state_change_listener(&self, id: ListenerId) {
        self.inner.remove_state_change_listener(id);
    }
    fn remove_error_listener(&self, id: ListenerId) {
        self.inner.remove_error_listener(id);
    }
}

pub(super) struct HookClient {
    pub(super) inner: MockClient,
    pub(super) pre_open: bool,
    pub(super) close_calls: Arc<AtomicUsize>,
    pub(super) reject_send: Arc<AtomicBool>,
}

impl HookClient {
    pub(super) fn new(pre_open: bool, reject_send: bool) -> Self {
        Self {
            inner: MockClient::new(),
            pre_open,
            close_calls: Arc::new(AtomicUsize::new(0)),
            reject_send: Arc::new(AtomicBool::new(reject_send)),
        }
    }
}

impl DXLinkClient for HookClient {
    fn connect(&self, url: &str) {
        self.inner.connect(url);
    }
    fn reconnect(&self) {
        self.inner.reconnect();
    }
    fn disconnect(&self) {
        self.inner.disconnect();
    }
    fn close(&self) {
        self.inner.close();
    }
    fn connection_details(&self) -> ConnectionDetails {
        self.inner.connection_details()
    }
    fn connection_state(&self) -> ConnectionState {
        self.inner.connection_state()
    }
    fn auth_state(&self) -> AuthState {
        self.inner.auth_state()
    }
    fn scheduler(&self) -> Arc<dyn Scheduler> {
        self.inner.scheduler()
    }
    fn set_auth_token(&self, token: &str) {
        self.inner.set_auth_token(token);
    }
    fn open_channel(
        &self,
        service: &str,
        parameters: Map<String, Value>,
        options: ChannelOptions,
    ) -> Arc<dyn DXLinkChannel> {
        let _ = self.inner.open_channel(service, parameters, options);
        let mock = self.inner.channels().pop().expect("channel created");
        if self.pre_open {
            mock.set_state(ChannelState::Opened);
        }
        Arc::new(HookChannel {
            inner: mock,
            close_calls: Arc::clone(&self.close_calls),
            reject_send: Arc::clone(&self.reject_send),
        })
    }
    fn add_connection_state_change_listener(
        &self,
        l: Box<dyn Fn(ConnectionState, ConnectionState) + Send + Sync>,
    ) -> ListenerId {
        self.inner.add_connection_state_change_listener(l)
    }
    fn remove_connection_state_change_listener(&self, id: ListenerId) {
        self.inner.remove_connection_state_change_listener(id);
    }
    fn add_auth_state_change_listener(
        &self,
        l: Box<dyn Fn(AuthState, AuthState) + Send + Sync>,
    ) -> ListenerId {
        self.inner.add_auth_state_change_listener(l)
    }
    fn remove_auth_state_change_listener(&self, id: ListenerId) {
        self.inner.remove_auth_state_change_listener(id);
    }
    fn add_error_listener(&self, l: Box<dyn Fn(&DXLinkError) + Send + Sync>) -> ListenerId {
        self.inner.add_error_listener(l)
    }
    fn remove_error_listener(&self, id: ListenerId) {
        self.inner.remove_error_listener(id);
    }
}

#[tokio::test]
async fn cold_start_and_drop_unpolled_do_nothing() {
    let client = Arc::new(MockClient::new());
    let svc = RpcService::new(Arc::clone(&client) as _, "DEMO", RpcOptions::default());

    let s1 = svc.request_response::<_, Pong>("m1", Ping { n: 1 }, CallOptions::default());
    let s2 = svc.request_stream::<_, Pong>("m2", Ping { n: 2 }, CallOptions { retry: true });
    let s3 = svc.stream_stream::<_, Pong>("m3", futures_util::stream::iter([Ping { n: 3 }]));
    let s4 =
        svc.try_stream_stream::<_, Pong>("m4", futures_util::stream::iter([Ok(Ping { n: 4 })]));

    assert!(client.channels().is_empty());
    drop((s1, s2, s3, s4));
    assert!(client.channels().is_empty());
}

#[tokio::test]
async fn exact_service_parameters_and_options_per_style() {
    let client = Arc::new(MockClient::new());
    let svc = RpcService::new(Arc::clone(&client) as _, "MY_SVC", RpcOptions::default());

    let mut s1 = svc.request_response::<_, Pong>("unary", Ping { n: 1 }, CallOptions::default());
    let mut s2 =
        svc.request_stream::<_, Pong>("server", Ping { n: 2 }, CallOptions { retry: true });
    let mut s3 = svc.stream_stream::<_, Pong>("bidi", futures_util::stream::pending::<Ping>());
    let mut s4 = svc.try_stream_stream::<_, Pong>(
        "try_bidi",
        futures_util::stream::pending::<Result<Ping, RpcError>>(),
    );

    assert!(poll_once(&mut s1).is_pending());
    assert!(poll_once(&mut s2).is_pending());
    assert!(poll_once(&mut s3).is_pending());
    assert!(poll_once(&mut s4).is_pending());

    let channels = client.channels();
    assert_eq!(channels.len(), 4);
    for (ch, (method, reconnect)) in channels.iter().zip([
        ("unary", false),
        ("server", true),
        ("bidi", false),
        ("try_bidi", false),
    ]) {
        assert_eq!(ch.service(), "MY_SVC");
        assert_eq!(ch.parameters().len(), 1);
        assert_eq!(ch.parameters().get("methodName"), Some(&json!(method)));
        assert_eq!(ch.options(), ChannelOptions { reconnect });
    }
}

#[tokio::test]
async fn request_sent_once_on_opened_and_several_responses_then_close() {
    let client = Arc::new(MockClient::new());
    let svc = RpcService::new(Arc::clone(&client) as _, "RPC", RpcOptions::default());

    let mut stream = svc.request_stream::<_, Pong>("list", Ping { n: 7 }, CallOptions::default());
    assert!(poll_once(&mut stream).is_pending());

    let ch = Arc::clone(&client.channels()[0]);
    assert!(ch.sent_messages().is_empty());

    ch.set_state(ChannelState::Opened);
    assert_eq!(ch.sent_messages(), vec![data_msg(json!({ "n": 7 }))]);

    ch.push_message(data_msg(json!({ "reply": 1 })));
    ch.push_message(data_msg(json!({ "reply": 2 })));
    ch.push_message(data_msg(json!({ "reply": 3 })));
    ch.set_state(ChannelState::Closed);

    assert_eq!(stream.next().await.unwrap().unwrap(), Pong { reply: 1 });
    assert_eq!(stream.next().await.unwrap().unwrap(), Pong { reply: 2 });
    assert_eq!(stream.next().await.unwrap().unwrap(), Pong { reply: 3 });
    assert!(stream.next().await.is_none());
    assert!(stream.next().await.is_none());
}

fn test_err(error_type: ErrorType, msg: &str, close_code: Option<u16>) -> DXLinkError {
    DXLinkError {
        error_type,
        message: msg.to_owned(),
        close_code,
        is_final: false,
    }
}

#[tokio::test]
async fn error_ends_call_and_later_errors_ignored() {
    let client = Arc::new(MockClient::new());
    let svc = RpcService::new(Arc::clone(&client) as _, "RPC", RpcOptions::default());

    let mut stream = svc.request_response::<_, Pong>("fail", Ping { n: 1 }, CallOptions::default());
    assert!(poll_once(&mut stream).is_pending());
    let ch = Arc::clone(&client.channels()[0]);
    ch.set_state(ChannelState::Opened);

    let err1 = test_err(ErrorType::BadAction, "first", None);
    ch.push_error(err1.clone());
    ch.push_error(test_err(ErrorType::Timeout, "second", None));
    ch.push_message(data_msg(json!({ "reply": 99 })));

    assert!(matches!(stream.next().await, Some(Err(RpcError::Channel(e))) if e == err1));
    assert_eq!(ch.state(), ChannelState::Closed);
    assert!(stream.next().await.is_none());
    assert!(stream.next().await.is_none());

    // Error after normal close is ignored.
    let mut s2 = svc.request_response::<_, Pong>("ok", Ping { n: 1 }, CallOptions::default());
    assert!(poll_once(&mut s2).is_pending());
    let ch2 = Arc::clone(&client.channels()[1]);
    ch2.set_state(ChannelState::Opened);
    ch2.push_message(data_msg(json!({ "reply": 1 })));
    ch2.set_state(ChannelState::Closed);
    ch2.push_error(test_err(ErrorType::Unknown, "late", None));
    assert_eq!(s2.next().await.unwrap().unwrap(), Pong { reply: 1 });
    assert!(s2.next().await.is_none());
}

#[tokio::test]
async fn retry_resends_request_after_requested_and_opened() {
    let client = Arc::new(MockClient::new());
    let svc = RpcService::new(Arc::clone(&client) as _, "RPC", RpcOptions::default());

    let mut stream =
        svc.request_response::<_, Pong>("echo", Ping { n: 42 }, CallOptions { retry: true });
    assert!(poll_once(&mut stream).is_pending());
    let ch = Arc::clone(&client.channels()[0]);

    ch.set_state(ChannelState::Opened);
    ch.set_state(ChannelState::Requested);
    ch.set_state(ChannelState::Opened);
    assert_eq!(
        ch.sent_messages(),
        vec![data_msg(json!({ "n": 42 })), data_msg(json!({ "n": 42 }))]
    );

    ch.push_message(data_msg(json!({ "reply": 42 })));
    ch.set_state(ChannelState::Closed);
    assert_eq!(stream.next().await.unwrap().unwrap(), Pong { reply: 42 });
    assert!(stream.next().await.is_none());
}

#[tokio::test]
async fn drop_without_retry_delivers_error_and_ends() {
    let client = Arc::new(MockClient::new());
    let svc = RpcService::new(Arc::clone(&client) as _, "RPC", RpcOptions::default());

    let mut stream = svc.request_response::<_, Pong>("echo", Ping { n: 1 }, CallOptions::default());
    assert!(poll_once(&mut stream).is_pending());
    let ch = Arc::clone(&client.channels()[0]);
    ch.set_state(ChannelState::Opened);

    let drop_err = test_err(ErrorType::ConnectionLost, "dropped", Some(1006));
    ch.push_error(drop_err.clone());
    ch.set_state(ChannelState::Closed);

    assert!(matches!(stream.next().await, Some(Err(RpcError::Channel(e))) if e == drop_err));
    assert!(stream.next().await.is_none());
}

#[tokio::test]
async fn decode_and_encode_errors_behave_as_specified() {
    let client = Arc::new(MockClient::new());
    let svc = RpcService::new(Arc::clone(&client) as _, "RPC", RpcOptions::default());

    let mut bad_req =
        svc.request_response::<_, Pong>("bad_req", FailingSerialize, CallOptions::default());
    assert!(matches!(
        bad_req.next().await,
        Some(Err(RpcError::Encode(_)))
    ));
    assert!(bad_req.next().await.is_none());
    assert!(client.channels().is_empty());

    let mut bad_res = svc.request_stream::<_, Pong>("bad", Ping { n: 1 }, CallOptions::default());
    assert!(poll_once(&mut bad_res).is_pending());
    let ch = Arc::clone(&client.channels()[0]);
    ch.set_state(ChannelState::Opened);
    ch.push_message(data_msg(json!({ "wrong": "type" })));
    ch.push_message(data_msg(json!({ "reply": 2 })));

    assert!(matches!(
        bad_res.next().await,
        Some(Err(RpcError::Decode(_)))
    ));
    assert_eq!(ch.state(), ChannelState::Closed);
    assert!(bad_res.next().await.is_none());
}

#[tokio::test]
async fn drop_cancels_exactly_once() {
    let client = Arc::new(HookClient::new(false, false));
    let svc = RpcService::new(Arc::clone(&client) as _, "RPC", RpcOptions::default());

    let mut s1 = svc.request_response::<_, Pong>("m", Ping { n: 1 }, CallOptions::default());
    assert!(poll_once(&mut s1).is_pending());
    drop(s1);
    assert_eq!(client.close_calls.load(Ordering::SeqCst), 1);

    let mut s2 = svc.request_response::<_, Pong>("m2", Ping { n: 2 }, CallOptions::default());
    assert!(poll_once(&mut s2).is_pending());
    client.inner.channels()[1].set_state(ChannelState::Closed);
    assert!(s2.next().await.is_none());
    drop(s2);
    assert_eq!(client.close_calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn two_concurrent_calls_use_separate_channels() {
    let client = Arc::new(MockClient::new());
    let svc = RpcService::new(Arc::clone(&client) as _, "RPC", RpcOptions::default());
    let svc2 = svc.clone();

    let mut s1 = svc.request_response::<_, Pong>("a", Ping { n: 1 }, CallOptions::default());
    let mut s2 = svc2.request_response::<_, Pong>("b", Ping { n: 2 }, CallOptions::default());
    assert!(poll_once(&mut s1).is_pending());
    assert!(poll_once(&mut s2).is_pending());

    let channels = client.channels();
    assert_eq!(channels.len(), 2);
    assert_ne!(channels[0].id(), channels[1].id());
    for (ch, reply) in [
        (Arc::clone(&channels[0]), 10),
        (Arc::clone(&channels[1]), 20),
    ] {
        ch.set_state(ChannelState::Opened);
        ch.push_message(data_msg(json!({ "reply": reply })));
        ch.set_state(ChannelState::Closed);
    }

    assert_eq!(s2.next().await.unwrap().unwrap(), Pong { reply: 20 });
    assert_eq!(s1.next().await.unwrap().unwrap(), Pong { reply: 10 });
}

#[tokio::test]
async fn already_opened_and_opened_while_attaching_send_once() {
    let pre = Arc::new(HookClient::new(true, false));
    let svc = RpcService::new(Arc::clone(&pre) as _, "RPC", RpcOptions::default());
    let mut s = svc.request_response::<_, Pong>("fast", Ping { n: 5 }, CallOptions::default());
    assert!(poll_once(&mut s).is_pending());
    let ch = Arc::clone(&pre.inner.channels()[0]);
    assert_eq!(ch.sent_messages(), vec![data_msg(json!({ "n": 5 }))]);
    ch.push_message(data_msg(json!({ "reply": 50 })));
    ch.set_state(ChannelState::Closed);
    assert_eq!(s.next().await.unwrap().unwrap(), Pong { reply: 50 });

    let racing = Arc::new(MockClient::new());
    racing.open_channels_while_attaching();
    let svc2 = RpcService::new(Arc::clone(&racing) as _, "RPC", RpcOptions::default());
    let mut s2 = svc2.request_response::<_, Pong>("race", Ping { n: 9 }, CallOptions::default());
    assert!(poll_once(&mut s2).is_pending());
    let ch2 = Arc::clone(&racing.channels()[0]);
    assert_eq!(ch2.sent_messages(), vec![data_msg(json!({ "n": 9 }))]);
    ch2.push_message(data_msg(json!({ "reply": 90 })));
    ch2.set_state(ChannelState::Closed);
    assert_eq!(s2.next().await.unwrap().unwrap(), Pong { reply: 90 });
}

#[test]
fn rpc_error_display_and_source() {
    let ch_err = RpcError::Channel(test_err(ErrorType::Timeout, "timed out", None));
    assert!(ch_err.source().is_some());
    assert!(ch_err.to_string().contains("timed out"));

    let enc_err = RpcError::Encode(serde_json::to_value(FailingSerialize).unwrap_err());
    assert!(enc_err.source().is_some());
    let dec_err = RpcError::Decode(serde_json::from_value::<Pong>(json!("bad")).unwrap_err());
    assert!(dec_err.source().is_some());
    let inp_err = RpcError::Input(Box::new(std::io::Error::other("boom")));
    assert!(inp_err.source().is_some());
    assert!(inp_err.to_string().contains("boom"));
    assert!(RpcError::NotReady.source().is_none());
}
