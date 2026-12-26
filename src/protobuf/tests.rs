use std::error::Error as _;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Context, Poll};

use futures_util::StreamExt;
use prost_reflect::prost_types::{
    DescriptorProto, EnumDescriptorProto, EnumValueDescriptorProto, FieldDescriptorProto,
    FileDescriptorProto, FileDescriptorSet, MessageOptions, MethodDescriptorProto,
    ServiceDescriptorProto,
    field_descriptor_proto::{Label, Type},
};
use prost_reflect::{
    DescriptorPool, DynamicMessage, MapKey, ServiceDescriptor, Value as ProtoValue,
};
use serde_json::{Map, Value, json};

use crate::core::testing::{MockChannel, MockClient};
use crate::core::{ChannelMessage, ChannelOptions, ChannelState, DXLinkChannel};
use crate::rpc::CallOptions;

use super::{DynamicService, MethodKind, ProtobufError, ServiceOptions};

pub(super) fn field(
    name: &str,
    number: i32,
    label: Label,
    ty: Type,
    type_name: Option<&str>,
) -> FieldDescriptorProto {
    FieldDescriptorProto {
        name: Some(name.to_owned()),
        number: Some(number),
        label: Some(label as i32),
        r#type: Some(ty as i32),
        type_name: type_name.map(str::to_owned),
        ..Default::default()
    }
}

pub(super) fn any_proto() -> FileDescriptorProto {
    FileDescriptorProto {
        name: Some("google/protobuf/any.proto".to_owned()),
        package: Some("google.protobuf".to_owned()),
        syntax: Some("proto3".to_owned()),
        message_type: vec![DescriptorProto {
            name: Some("Any".to_owned()),
            field: vec![
                field("type_url", 1, Label::Optional, Type::String, None),
                field("value", 2, Label::Optional, Type::Bytes, None),
            ],
            ..Default::default()
        }],
        ..Default::default()
    }
}

fn order_msg(name: &str) -> DescriptorProto {
    let map_ty = format!(".acme.v1.{name}.SidesMapEntry");
    DescriptorProto {
        name: Some(name.to_owned()),
        field: vec![
            field("order_id", 1, Label::Optional, Type::Int64, None),
            field(
                "side",
                2,
                Label::Optional,
                Type::Enum,
                Some(".acme.v1.Side"),
            ),
            field(
                "sides",
                3,
                Label::Repeated,
                Type::Enum,
                Some(".acme.v1.Side"),
            ),
            field(
                "detail",
                4,
                Label::Optional,
                Type::Message,
                Some(".acme.v1.Detail"),
            ),
            field(
                "sides_map",
                5,
                Label::Repeated,
                Type::Message,
                Some(&map_ty),
            ),
            field(
                "payload",
                6,
                Label::Optional,
                Type::Message,
                Some(".google.protobuf.Any"),
            ),
        ],
        nested_type: vec![DescriptorProto {
            name: Some("SidesMapEntry".to_owned()),
            options: Some(MessageOptions {
                map_entry: Some(true),
                ..Default::default()
            }),
            field: vec![
                field("key", 1, Label::Optional, Type::String, None),
                field(
                    "value",
                    2,
                    Label::Optional,
                    Type::Enum,
                    Some(".acme.v1.Side"),
                ),
            ],
            ..Default::default()
        }],
        ..Default::default()
    }
}

pub(super) fn test_pool(with_client_streaming: bool) -> DescriptorPool {
    let ev = |n: &str, num: i32| EnumValueDescriptorProto {
        name: Some(n.to_owned()),
        number: Some(num),
        ..Default::default()
    };
    let m = |n: &str, cs: bool, ss: bool| MethodDescriptorProto {
        name: Some(n.to_owned()),
        input_type: Some(".acme.v1.OrderRequest".to_owned()),
        output_type: Some(".acme.v1.OrderResponse".to_owned()),
        client_streaming: Some(cs),
        server_streaming: Some(ss),
        ..Default::default()
    };
    let mut methods = vec![
        m("IssueOrder", false, false),
        m("WatchOrders", false, true),
        m("ChatOrders", true, true),
    ];
    if with_client_streaming {
        methods.push(m("UploadOrders", true, false));
    }
    let file = FileDescriptorProto {
        name: Some("acme/v1/orders.proto".to_owned()),
        package: Some("acme.v1".to_owned()),
        dependency: vec!["google/protobuf/any.proto".to_owned()],
        syntax: Some("proto3".to_owned()),
        enum_type: vec![EnumDescriptorProto {
            name: Some("Side".to_owned()),
            value: vec![ev("SIDE_UNSPECIFIED", 0), ev("BUY", 1), ev("SELL", 2)],
            ..Default::default()
        }],
        message_type: vec![
            DescriptorProto {
                name: Some("Detail".to_owned()),
                field: vec![
                    field("note", 1, Label::Optional, Type::String, None),
                    field(
                        "extra",
                        2,
                        Label::Optional,
                        Type::Message,
                        Some(".google.protobuf.Any"),
                    ),
                ],
                ..Default::default()
            },
            order_msg("OrderRequest"),
            order_msg("OrderResponse"),
        ],
        service: vec![ServiceDescriptorProto {
            name: Some("OrderService".to_owned()),
            method: methods,
            ..Default::default()
        }],
        ..Default::default()
    };
    DescriptorPool::from_file_descriptor_set(FileDescriptorSet {
        file: vec![any_proto(), file],
    })
    .unwrap()
}

pub(super) fn order_service(pool: &DescriptorPool) -> ServiceDescriptor {
    pool.get_service_by_name("acme.v1.OrderService").unwrap()
}

pub(super) fn data_msg(payload: Value) -> ChannelMessage {
    let mut map = Map::new();
    map.insert("payload".to_owned(), payload);
    ChannelMessage::new("CHANNEL_DATA", map)
}

pub(super) fn poll_once<S: futures_util::Stream + Unpin>(stream: &mut S) -> Poll<Option<S::Item>> {
    let waker = futures_util::task::noop_waker();
    Pin::new(stream).poll_next(&mut Context::from_waker(&waker))
}

pub(super) fn open_and_reply<S: futures_util::Stream + Unpin>(
    client: &MockClient,
    stream: &mut S,
    payloads: &[Value],
    close: bool,
) -> Arc<MockChannel> {
    assert!(poll_once(stream).is_pending());
    let ch = client.channels().pop().unwrap();
    ch.set_state(ChannelState::Opened);
    for p in payloads {
        ch.push_message(data_msg(p.clone()));
    }
    if close {
        ch.set_state(ChannelState::Closed);
    }
    ch
}

#[tokio::test]
async fn unary_server_streaming_and_bidi_round_trips_with_int64_as_string() {
    let pool = test_pool(false);
    let client = Arc::new(MockClient::new());
    let svc = DynamicService::new(
        Arc::clone(&client) as _,
        order_service(&pool),
        ServiceOptions::default(),
    )
    .unwrap();
    assert_eq!(svc.descriptor().full_name(), "acme.v1.OrderService");

    let mut req = DynamicMessage::new(pool.get_message_by_name("acme.v1.OrderRequest").unwrap());
    req.set_field_by_name("order_id", ProtoValue::I64(9_007_199_254_740_993));
    req.set_field_by_name("side", ProtoValue::EnumNumber(1));

    let mut unary = svc
        .call("IssueOrder", req.clone(), CallOptions { retry: true })
        .unwrap();
    assert!(client.channels().is_empty());
    let ch = open_and_reply(
        &client,
        &mut unary,
        &[json!({ "orderId": "9007199254740993", "side": "SELL" })],
        true,
    );
    assert_eq!(ch.service(), "acme.v1.OrderService");
    assert_eq!(
        ch.parameters().get("methodName"),
        Some(&json!("IssueOrder"))
    );
    assert_eq!(ch.options(), ChannelOptions { reconnect: true });
    assert_eq!(
        ch.sent_messages(),
        vec![data_msg(
            json!({ "orderId": "9007199254740993", "side": "BUY" })
        )]
    );
    let msg = unary.next().await.unwrap().unwrap();
    assert_eq!(
        msg.get_field_by_name("order_id").unwrap().as_i64(),
        Some(9_007_199_254_740_993)
    );
    assert_eq!(
        msg.get_field_by_name("side").unwrap().as_enum_number(),
        Some(2)
    );
    assert!(unary.next().await.is_none());

    let mut server = svc
        .call("WatchOrders", req.clone(), CallOptions::default())
        .unwrap();
    let ch2 = open_and_reply(
        &client,
        &mut server,
        &[json!({ "orderId": "1" }), json!({ "orderId": "2" })],
        true,
    );
    assert_eq!(
        ch2.parameters().get("methodName"),
        Some(&json!("WatchOrders"))
    );
    assert_eq!(ch2.options(), ChannelOptions { reconnect: false });
    let mut ids = Vec::new();
    while let Some(item) = server.next().await {
        ids.push(
            item.unwrap()
                .get_field_by_name("order_id")
                .unwrap()
                .as_i64()
                .unwrap(),
        );
    }
    assert_eq!(ids, vec![1, 2]);

    let mut bidi = svc
        .bidi_streaming("ChatOrders", futures_util::stream::iter([req]))
        .unwrap();
    assert!(poll_once(&mut bidi).is_pending());
    let ch3 = client.channels().pop().unwrap();
    assert_eq!(
        ch3.parameters().get("methodName"),
        Some(&json!("ChatOrders"))
    );
    ch3.set_state(ChannelState::Opened);
    for _ in 0..5 {
        tokio::task::yield_now().await;
    }
    assert_eq!(ch3.sent_messages().len(), 1);
    ch3.push_message(data_msg(json!({ "orderId": "77" })));
    ch3.set_state(ChannelState::Closed);
    assert_eq!(
        bidi.next()
            .await
            .unwrap()
            .unwrap()
            .get_field_by_name("order_id")
            .unwrap()
            .as_i64(),
        Some(77)
    );
    assert!(bidi.next().await.is_none());
}

#[test]
fn unsupported_unknown_and_wrong_method_kinds() {
    let pool = test_pool(true);
    let client = Arc::new(MockClient::new());

    let err = DynamicService::new(
        Arc::clone(&client) as _,
        order_service(&pool),
        ServiceOptions::default(),
    )
    .err()
    .unwrap();
    assert!(matches!(
        err,
        ProtobufError::UnsupportedMethodKind {
            ref service, ref method, method_kind: MethodKind::ClientStreaming
        } if service == "acme.v1.OrderService" && method == "UploadOrders"
    ));
    assert_eq!(
        [
            MethodKind::Unary,
            MethodKind::ServerStreaming,
            MethodKind::ClientStreaming,
            MethodKind::BidiStreaming
        ]
        .map(|k| k.to_string()),
        [
            "unary",
            "server_streaming",
            "client_streaming",
            "bidi_streaming"
        ]
    );

    let svc = DynamicService::new(
        Arc::clone(&client) as _,
        order_service(&pool),
        ServiceOptions {
            skip_unsupported_methods: true,
            ..Default::default()
        },
    )
    .unwrap();
    assert_eq!(
        svc.methods()
            .map(|m| m.name().to_owned())
            .collect::<Vec<_>>(),
        vec!["IssueOrder", "WatchOrders", "ChatOrders"]
    );

    let req = DynamicMessage::new(pool.get_message_by_name("acme.v1.OrderRequest").unwrap());
    assert!(matches!(
        svc.call("UploadOrders", req.clone(), CallOptions::default()),
        Err(ProtobufError::UnsupportedMethodKind {
            method_kind: MethodKind::ClientStreaming,
            ..
        })
    ));
    assert!(matches!(
        svc.call("NoSuchMethod", req.clone(), CallOptions::default()),
        Err(ProtobufError::UnknownMethod { ref method, .. }) if method == "NoSuchMethod"
    ));
    assert!(matches!(
        svc.call("ChatOrders", req, CallOptions::default()),
        Err(ProtobufError::WrongMethodKind {
            method_kind: MethodKind::BidiStreaming,
            ..
        })
    ));
    assert!(matches!(
        svc.bidi_streaming("IssueOrder", futures_util::stream::empty()),
        Err(ProtobufError::WrongMethodKind {
            method_kind: MethodKind::Unary,
            ..
        })
    ));
}

#[tokio::test]
async fn unknown_fields_and_enum_values_in_both_modes() {
    let pool = test_pool(false);
    let client = Arc::new(MockClient::new());
    let req = DynamicMessage::new(pool.get_message_by_name("acme.v1.OrderRequest").unwrap());

    // Pins prost-reflect 0.16.5 with ignore_unknown_fields = true:
    // singular unknown enum -> unset (0), repeated -> skipped, map -> entry skipped.
    let svc = DynamicService::new(
        Arc::clone(&client) as _,
        order_service(&pool),
        ServiceOptions::default(),
    )
    .unwrap();
    let mut s = svc
        .call("IssueOrder", req.clone(), CallOptions::default())
        .unwrap();
    open_and_reply(
        &client,
        &mut s,
        &[json!({
            "orderId": "10",
            "unknownExtra": 123,
            "side": "FUTURE_SIDE",
            "sides": ["BUY", "FUTURE_SIDE", "SELL"],
            "sidesMap": { "a": "BUY", "b": "FUTURE_SIDE" }
        })],
        true,
    );
    let msg = s.next().await.unwrap().unwrap();
    assert!(!msg.has_field_by_name("side"));
    assert_eq!(
        msg.get_field_by_name("side").unwrap().as_enum_number(),
        Some(0)
    );
    let sides: Vec<i32> = msg
        .get_field_by_name("sides")
        .unwrap()
        .as_list()
        .unwrap()
        .iter()
        .map(|v| v.as_enum_number().unwrap())
        .collect();
    assert_eq!(sides, vec![1, 2]);
    let map = msg.get_field_by_name("sides_map").unwrap();
    assert_eq!(map.as_map().unwrap().len(), 1);
    assert_eq!(
        map.as_map()
            .unwrap()
            .get(&MapKey::String("a".to_owned()))
            .and_then(ProtoValue::as_enum_number),
        Some(1)
    );

    let strict = DynamicService::new(
        Arc::clone(&client) as _,
        order_service(&pool),
        ServiceOptions {
            ignore_unknown_fields: false,
            ..Default::default()
        },
    )
    .unwrap();
    for bad in [
        json!({ "orderId": "1", "unknownField": true }),
        json!({ "side": "FUTURE_SIDE" }),
    ] {
        let mut stream = strict
            .call("IssueOrder", req.clone(), CallOptions::default())
            .unwrap();
        open_and_reply(&client, &mut stream, &[bad], false);
        assert!(matches!(
            stream.next().await,
            Some(Err(ProtobufError::Decode { .. }))
        ));
        assert!(stream.next().await.is_none());
    }
}

#[tokio::test]
async fn encode_errors_and_malformed_payloads_close_channel_once() {
    let pool = test_pool(false);
    let client = Arc::new(MockClient::new());
    let svc = DynamicService::new(
        Arc::clone(&client) as _,
        order_service(&pool),
        ServiceOptions::default(),
    )
    .unwrap();

    let wrong = DynamicMessage::new(pool.get_message_by_name("acme.v1.Detail").unwrap());
    let mut bad = svc
        .call("IssueOrder", wrong.clone(), CallOptions::default())
        .unwrap();
    let err = bad.next().await.unwrap().unwrap_err();
    assert!(matches!(err, ProtobufError::Encode { .. }));
    assert_eq!(
        err.to_string(),
        "Failed to encode acme.v1.OrderRequest request of acme.v1.OrderService/IssueOrder"
    );
    assert!(err.source().is_some());
    assert!(bad.next().await.is_none());
    assert!(client.channels().is_empty());

    let mut bad_bidi = svc
        .bidi_streaming("ChatOrders", futures_util::stream::iter([wrong]))
        .unwrap();
    let ch = open_and_reply(&client, &mut bad_bidi, &[], false);
    assert!(matches!(
        bad_bidi.next().await,
        Some(Err(ProtobufError::Encode { .. }))
    ));
    assert_eq!(ch.state(), ChannelState::Closed);
    assert!(bad_bidi.next().await.is_none());

    let req = DynamicMessage::new(pool.get_message_by_name("acme.v1.OrderRequest").unwrap());
    for payload in [json!("not-an-object"), json!({ "orderId": ["wrong"] })] {
        let mut s = svc
            .call("IssueOrder", req.clone(), CallOptions::default())
            .unwrap();
        assert!(poll_once(&mut s).is_pending());
        let ch = client.channels().pop().unwrap();
        let closes = Arc::new(AtomicUsize::new(0));
        let c = Arc::clone(&closes);
        ch.add_state_change_listener(Box::new(move |st, _| {
            if st == ChannelState::Closed {
                c.fetch_add(1, Ordering::SeqCst);
            }
        }));
        ch.set_state(ChannelState::Opened);
        ch.push_message(data_msg(payload));
        ch.push_message(data_msg(json!({ "orderId": "99" })));

        let err = s.next().await.unwrap().unwrap_err();
        assert!(matches!(err, ProtobufError::Decode { .. }));
        assert_eq!(
            err.to_string(),
            "Failed to decode acme.v1.OrderResponse response of acme.v1.OrderService/IssueOrder"
        );
        assert!(err.source().is_some());
        assert_eq!(ch.state(), ChannelState::Closed);
        assert!(s.next().await.is_none());
        drop(s);
        assert_eq!(closes.load(Ordering::SeqCst), 1);
    }
}
