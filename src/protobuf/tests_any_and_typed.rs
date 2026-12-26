use std::sync::{Arc, OnceLock};

use futures_util::StreamExt;
use prost::Message;
use prost_reflect::prost_types::{
    DescriptorProto, FileDescriptorProto, FileDescriptorSet, FileOptions,
    field_descriptor_proto::{Label, Type},
};
use prost_reflect::{DescriptorPool, DynamicMessage, MessageDescriptor, ReflectMessage};
use serde_json::json;

use crate::core::testing::MockClient;
use crate::core::{ChannelState, DXLinkChannel};
use crate::rpc::CallOptions;

use super::tests::{
    any_proto, data_msg, field, open_and_reply, order_service, poll_once, test_pool,
};
use super::{DynamicService, ProtobufError, ServiceClient, ServiceOptions};

fn extra_registry_pool() -> DescriptorPool {
    let file = FileDescriptorProto {
        name: Some("ext/v1/extra.proto".to_owned()),
        package: Some("ext.v1".to_owned()),
        dependency: vec!["google/protobuf/any.proto".to_owned()],
        syntax: Some("proto3".to_owned()),
        message_type: vec![DescriptorProto {
            name: Some("ExtraInfo".to_owned()),
            field: vec![
                field("tag", 1, Label::Optional, Type::String, None),
                field(
                    "inner",
                    2,
                    Label::Optional,
                    Type::Message,
                    Some(".google.protobuf.Any"),
                ),
            ],
            ..Default::default()
        }],
        ..Default::default()
    };
    DescriptorPool::from_file_descriptor_set(FileDescriptorSet {
        file: vec![any_proto(), file],
    })
    .unwrap()
}

fn conflicting_registry_pool(pkg: &str, msg: &str) -> DescriptorPool {
    let file = FileDescriptorProto {
        name: Some("conflict/dup.proto".to_owned()),
        package: Some(pkg.to_owned()),
        syntax: Some("proto3".to_owned()),
        message_type: vec![DescriptorProto {
            name: Some(msg.to_owned()),
            field: vec![field("x", 1, Label::Optional, Type::Int32, None)],
            ..Default::default()
        }],
        ..Default::default()
    };
    DescriptorPool::from_file_descriptor_set(FileDescriptorSet { file: vec![file] }).unwrap()
}

#[tokio::test]
async fn any_from_registry_and_registry_conflict() {
    let pool = test_pool(false);
    let extra = extra_registry_pool();
    let client = Arc::new(MockClient::new());

    let conflict = DynamicService::new(
        Arc::clone(&client) as _,
        order_service(&pool),
        ServiceOptions {
            registry: vec![conflicting_registry_pool("acme.v1", "Detail")],
            ..Default::default()
        },
    );
    assert!(matches!(conflict, Err(ProtobufError::Registry(_))));

    let svc = DynamicService::new(
        Arc::clone(&client) as _,
        order_service(&pool),
        ServiceOptions {
            registry: vec![extra.clone()],
            ..Default::default()
        },
    )
    .unwrap();
    let req = DynamicMessage::new(pool.get_message_by_name("acme.v1.OrderRequest").unwrap());
    let mut s = svc.call("IssueOrder", req, CallOptions::default()).unwrap();
    open_and_reply(
        &client,
        &mut s,
        &[json!({
            "payload": { "@type": "type.googleapis.com/ext.v1.ExtraInfo", "tag": "from-registry" }
        })],
        true,
    );

    let res = s.next().await.unwrap().unwrap();
    let any_msg = res.get_field_by_name("payload").unwrap();
    let any_msg = any_msg.as_message().unwrap();
    assert_eq!(
        any_msg.get_field_by_name("type_url").unwrap().as_str(),
        Some("type.googleapis.com/ext.v1.ExtraInfo")
    );
    let raw = any_msg
        .get_field_by_name("value")
        .unwrap()
        .as_bytes()
        .unwrap()
        .clone();
    let decoded =
        DynamicMessage::decode(extra.get_message_by_name("ext.v1.ExtraInfo").unwrap(), raw)
            .unwrap();
    assert_eq!(
        decoded.get_field_by_name("tag").unwrap().as_str(),
        Some("from-registry")
    );
}

#[tokio::test]
async fn unresolved_any_modes_nested_and_inside_resolved_any() {
    let pool = test_pool(false);
    let extra = extra_registry_pool();
    let client = Arc::new(MockClient::new());
    let req = DynamicMessage::new(pool.get_message_by_name("acme.v1.OrderRequest").unwrap());

    let strict_any = DynamicService::new(
        Arc::clone(&client) as _,
        order_service(&pool),
        ServiceOptions {
            registry: vec![extra.clone()],
            ..Default::default()
        },
    )
    .unwrap();
    let mut s = strict_any
        .call("IssueOrder", req.clone(), CallOptions::default())
        .unwrap();
    open_and_reply(
        &client,
        &mut s,
        &[json!({ "payload": { "@type": "type.googleapis.com/mystery.v1.Ghost", "x": 1 } })],
        false,
    );
    assert!(matches!(
        s.next().await,
        Some(Err(ProtobufError::Decode { .. }))
    ));
    assert!(s.next().await.is_none());

    // keep_unresolved_any preserves unresolved Any nested in Detail and inside a resolved Any.
    let keep_any = DynamicService::new(
        Arc::clone(&client) as _,
        order_service(&pool),
        ServiceOptions {
            registry: vec![extra.clone()],
            keep_unresolved_any: true,
            ..Default::default()
        },
    )
    .unwrap();
    let mut s = keep_any
        .call("IssueOrder", req.clone(), CallOptions::default())
        .unwrap();
    open_and_reply(
        &client,
        &mut s,
        &[json!({
            "detail": {
                "note": "nested",
                "extra": { "@type": "type.googleapis.com/mystery.v1.NestedGhost", "hidden": true }
            },
            "payload": {
                "@type": "type.googleapis.com/ext.v1.ExtraInfo",
                "tag": "outer",
                "inner": { "@type": "type.googleapis.com/mystery.v1.InnerGhost", "deep": 42 }
            }
        })],
        true,
    );

    let res = s.next().await.unwrap().unwrap();
    let detail = res.get_field_by_name("detail").unwrap();
    let detail = detail.as_message().unwrap();
    assert_eq!(
        detail.get_field_by_name("note").unwrap().as_str(),
        Some("nested")
    );
    let nested_any = detail.get_field_by_name("extra").unwrap();
    let nested_any = nested_any.as_message().unwrap();
    assert_eq!(
        nested_any.get_field_by_name("type_url").unwrap().as_str(),
        Some("type.googleapis.com/mystery.v1.NestedGhost")
    );
    assert!(
        nested_any
            .get_field_by_name("value")
            .unwrap()
            .as_bytes()
            .unwrap()
            .is_empty()
    );

    let outer_bytes = res
        .get_field_by_name("payload")
        .unwrap()
        .as_message()
        .unwrap()
        .get_field_by_name("value")
        .unwrap()
        .as_bytes()
        .unwrap()
        .clone();
    let outer_decoded = DynamicMessage::decode(
        extra.get_message_by_name("ext.v1.ExtraInfo").unwrap(),
        outer_bytes,
    )
    .unwrap();
    let inner_any = outer_decoded.get_field_by_name("inner").unwrap();
    let inner_any = inner_any.as_message().unwrap();
    assert_eq!(
        inner_any.get_field_by_name("type_url").unwrap().as_str(),
        Some("type.googleapis.com/mystery.v1.InnerGhost")
    );
    assert!(
        inner_any
            .get_field_by_name("value")
            .unwrap()
            .as_bytes()
            .unwrap()
            .is_empty()
    );

    let mut bad_name = keep_any
        .call("IssueOrder", req, CallOptions::default())
        .unwrap();
    open_and_reply(
        &client,
        &mut bad_name,
        &[json!({ "payload": { "@type": "type.googleapis.com/123.bad name", "x": 1 } })],
        false,
    );
    assert!(matches!(
        bad_name.next().await,
        Some(Err(ProtobufError::Decode { .. }))
    ));
}

#[tokio::test]
async fn unresolved_any_payload_fields_are_unknown_fields_in_strict_mode() {
    let pool = test_pool(false);
    let client = Arc::new(MockClient::new());
    let req = DynamicMessage::new(pool.get_message_by_name("acme.v1.OrderRequest").unwrap());
    let svc = DynamicService::new(
        Arc::clone(&client) as _,
        order_service(&pool),
        ServiceOptions {
            keep_unresolved_any: true,
            ignore_unknown_fields: false,
            ..Default::default()
        },
    )
    .unwrap();
    let mut s = svc.call("IssueOrder", req, CallOptions::default()).unwrap();
    open_and_reply(
        &client,
        &mut s,
        &[json!({ "payload": { "@type": "type.googleapis.com/mystery.v1.Ghost", "x": 1 } })],
        false,
    );
    assert!(matches!(
        s.next().await,
        Some(Err(ProtobufError::Decode { .. }))
    ));
}

#[test]
fn registry_with_another_copy_of_a_well_known_file_is_accepted() {
    let mut any_file = any_proto();
    any_file.options = Some(FileOptions {
        go_package: Some("google.golang.org/protobuf/types/known/anypb".to_owned()),
        ..Default::default()
    });
    let registry = DescriptorPool::from_file_descriptor_set(FileDescriptorSet {
        file: vec![any_file],
    })
    .unwrap();
    let svc = DynamicService::new(
        Arc::new(MockClient::new()),
        order_service(&test_pool(false)),
        ServiceOptions {
            registry: vec![registry],
            ..Default::default()
        },
    );
    assert!(svc.is_ok(), "{:?}", svc.err());
}

#[derive(Clone, PartialEq, Message)]
struct TypedPing {
    #[prost(int64, tag = "1")]
    id: i64,
}

#[derive(Clone, PartialEq, Message)]
struct TypedPong {
    #[prost(int64, tag = "1")]
    id: i64,
    #[prost(string, tag = "2")]
    label: String,
}

fn typed_pool() -> &'static DescriptorPool {
    static POOL: OnceLock<DescriptorPool> = OnceLock::new();
    POOL.get_or_init(|| {
        let file = FileDescriptorProto {
            name: Some("typed/v1/ping.proto".to_owned()),
            package: Some("typed.v1".to_owned()),
            syntax: Some("proto3".to_owned()),
            message_type: vec![
                DescriptorProto {
                    name: Some("TypedPing".to_owned()),
                    field: vec![field("id", 1, Label::Optional, Type::Int64, None)],
                    ..Default::default()
                },
                DescriptorProto {
                    name: Some("TypedPong".to_owned()),
                    field: vec![
                        field("id", 1, Label::Optional, Type::Int64, None),
                        field("label", 2, Label::Optional, Type::String, None),
                    ],
                    ..Default::default()
                },
            ],
            ..Default::default()
        };
        DescriptorPool::from_file_descriptor_set(FileDescriptorSet { file: vec![file] }).unwrap()
    })
}

impl ReflectMessage for TypedPing {
    fn descriptor(&self) -> MessageDescriptor {
        typed_pool()
            .get_message_by_name("typed.v1.TypedPing")
            .unwrap()
    }
}

impl ReflectMessage for TypedPong {
    fn descriptor(&self) -> MessageDescriptor {
        typed_pool()
            .get_message_by_name("typed.v1.TypedPong")
            .unwrap()
    }
}

#[tokio::test]
async fn typed_service_client_unary_server_bidi_and_registry_conflict() {
    let client = Arc::new(MockClient::new());
    let svc = ServiceClient::new(
        Arc::clone(&client) as _,
        "typed.v1.PingService",
        ServiceOptions::default(),
    );

    let mut u = svc.unary::<TypedPing, TypedPong>(
        "Ping",
        TypedPing { id: 42 },
        CallOptions { retry: true },
    );
    assert!(client.channels().is_empty());
    let ch = open_and_reply(
        &client,
        &mut u,
        &[json!({ "id": "42", "label": "ok" })],
        true,
    );
    assert_eq!(ch.service(), "typed.v1.PingService");
    assert_eq!(ch.parameters().get("methodName"), Some(&json!("Ping")));
    assert_eq!(ch.sent_messages(), vec![data_msg(json!({ "id": "42" }))]);
    assert_eq!(
        u.next().await.unwrap().unwrap(),
        TypedPong {
            id: 42,
            label: "ok".to_owned()
        }
    );
    assert!(u.next().await.is_none());

    let mut ss = svc.server_streaming::<TypedPing, TypedPong>(
        "StreamPings",
        TypedPing { id: 1 },
        CallOptions::default(),
    );
    open_and_reply(
        &client,
        &mut ss,
        &[
            json!({ "id": "1", "label": "a" }),
            json!({ "id": "2", "label": "b" }),
        ],
        true,
    );
    assert_eq!(ss.next().await.unwrap().unwrap().label, "a");
    assert_eq!(ss.next().await.unwrap().unwrap().label, "b");
    assert!(ss.next().await.is_none());

    let mut bidi = svc.bidi_streaming::<TypedPing, TypedPong>(
        "BidiPings",
        futures_util::stream::iter([TypedPing { id: 7 }]),
    );
    assert!(poll_once(&mut bidi).is_pending());
    let ch3 = client.channels().pop().unwrap();
    ch3.set_state(ChannelState::Opened);
    for _ in 0..5 {
        tokio::task::yield_now().await;
    }
    assert_eq!(ch3.sent_messages(), vec![data_msg(json!({ "id": "7" }))]);
    ch3.push_message(data_msg(json!({ "id": "7", "label": "echo" })));
    ch3.set_state(ChannelState::Closed);
    assert_eq!(bidi.next().await.unwrap().unwrap().label, "echo");
    assert!(bidi.next().await.is_none());

    let bad_reg = ServiceClient::new(
        Arc::clone(&client) as _,
        "typed.v1.PingService",
        ServiceOptions {
            registry: vec![conflicting_registry_pool("typed.v1", "TypedPong")],
            ..Default::default()
        },
    );
    let mut err_stream =
        bad_reg.unary::<TypedPing, TypedPong>("Ping", TypedPing { id: 1 }, CallOptions::default());
    assert!(matches!(
        err_stream.next().await,
        Some(Err(ProtobufError::Registry(_)))
    ));
    assert!(err_stream.next().await.is_none());
}
