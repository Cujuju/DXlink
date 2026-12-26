//! Protobuf RPC binding over dxLink `CHANNEL_DATA`.

mod codec;
mod service;

#[cfg(test)]
mod tests;
#[cfg(test)]
mod tests_any_and_typed;

use std::fmt;
use std::pin::Pin;
use std::task::{Context, Poll};

/// Stream trait accepted by the bidirectional-streaming calls.
pub use futures_util::Stream;
use prost_reflect::{DescriptorError, DescriptorPool, SerializeOptions};
use serde_json::Value;

use crate::core::LogLevel;
use crate::rpc::{RpcError, RpcStream};

use self::codec::ResponseDecoder;

pub use self::service::{DynamicService, ServiceClient};

/// Configuration for [`DynamicService`] and [`ServiceClient`].
#[derive(Clone, Debug)]
pub struct ServiceOptions {
    /// Minimum log level for RPC diagnostics.
    pub log_level: LogLevel,
    /// When `true`, client-streaming methods are omitted instead of failing construction.
    pub skip_unsupported_methods: bool,
    /// Options for encoding requests to canonical protobuf JSON.
    pub json_write: SerializeOptions,
    /// When `true`, unknown JSON fields and enum names are ignored on decode.
    pub ignore_unknown_fields: bool,
    /// Additional descriptor pools used to resolve `google.protobuf.Any` payloads in responses.
    pub registry: Vec<DescriptorPool>,
    /// When `true`, unresolved `google.protobuf.Any` values decode with their type URL and empty
    /// bytes. Requires `ignore_unknown_fields`, or the payload's fields are rejected.
    pub keep_unresolved_any: bool,
}

impl Default for ServiceOptions {
    fn default() -> Self {
        Self {
            log_level: LogLevel::Warn,
            skip_unsupported_methods: false,
            json_write: SerializeOptions::new(),
            ignore_unknown_fields: true,
            registry: Vec::new(),
            keep_unresolved_any: false,
        }
    }
}

/// Streaming cardinality of a protobuf RPC method.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum MethodKind {
    /// Single request, single response.
    Unary,
    /// Single request, stream of responses.
    ServerStreaming,
    /// Stream of requests, single response (not supported by dxLink).
    ClientStreaming,
    /// Stream of requests, stream of responses.
    BidiStreaming,
}

impl fmt::Display for MethodKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unary => f.write_str("unary"),
            Self::ServerStreaming => f.write_str("server_streaming"),
            Self::ClientStreaming => f.write_str("client_streaming"),
            Self::BidiStreaming => f.write_str("bidi_streaming"),
        }
    }
}

/// Error produced by [`DynamicService`], [`ServiceClient`], or [`MessageStream`].
#[derive(Debug)]
pub enum ProtobufError {
    /// Service contains or caller invoked a method kind dxLink cannot carry.
    UnsupportedMethodKind {
        /// Fully qualified proto service name.
        service: String,
        /// Proto method name.
        method: String,
        /// Unsupported method kind.
        method_kind: MethodKind,
    },
    /// Method name is not declared on the service.
    UnknownMethod {
        /// Fully qualified proto service name.
        service: String,
        /// Requested method name.
        method: String,
    },
    /// Call helper does not match the method's streaming kind.
    WrongMethodKind {
        /// Fully qualified proto service name.
        service: String,
        /// Proto method name.
        method: String,
        /// Actual method kind.
        method_kind: MethodKind,
    },
    /// A registry descriptor pool conflicted with the message's own pool.
    Registry(DescriptorError),
    /// Failed to encode a request message to protobuf JSON.
    Encode {
        /// Fully qualified request message name.
        message: String,
        /// Fully qualified proto service name.
        service: String,
        /// Proto method name.
        method: String,
        /// Underlying encoding error.
        source: Box<dyn std::error::Error + Send + Sync>,
    },
    /// Failed to decode a response message from protobuf JSON.
    Decode {
        /// Fully qualified response message name.
        message: String,
        /// Fully qualified proto service name.
        service: String,
        /// Proto method name.
        method: String,
        /// Underlying decoding error.
        source: Box<dyn std::error::Error + Send + Sync>,
    },
    /// Underlying RPC or transport error.
    Rpc(RpcError),
}

impl fmt::Display for ProtobufError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnsupportedMethodKind {
                service,
                method,
                method_kind,
            } => write!(
                f,
                "Unsupported method kind {method_kind} for {service}/{method}"
            ),
            Self::UnknownMethod { service, method } => {
                write!(f, "Unknown method {service}/{method}")
            }
            Self::WrongMethodKind {
                service,
                method,
                method_kind,
            } => write!(f, "Wrong method kind {method_kind} for {service}/{method}"),
            Self::Registry(err) => write!(f, "Protobuf descriptor registry error: {err}"),
            Self::Encode {
                message,
                service,
                method,
                ..
            } => write!(
                f,
                "Failed to encode {message} request of {service}/{method}"
            ),
            Self::Decode {
                message,
                service,
                method,
                ..
            } => write!(
                f,
                "Failed to decode {message} response of {service}/{method}"
            ),
            Self::Rpc(err) => write!(f, "{err}"),
        }
    }
}

impl std::error::Error for ProtobufError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Registry(err) => Some(err),
            Self::Encode { source, .. } | Self::Decode { source, .. } => Some(source.as_ref()),
            Self::Rpc(err) => Some(err),
            Self::UnsupportedMethodKind { .. }
            | Self::UnknownMethod { .. }
            | Self::WrongMethodKind { .. } => None,
        }
    }
}

enum StreamState<T> {
    ImmediateError(Option<ProtobufError>),
    Active {
        inner: RpcStream<Value>,
        decoder: ResponseDecoder<T>,
    },
    Done,
}

/// Cold stream of decoded protobuf responses; dropping it cancels an active call.
pub struct MessageStream<T> {
    state: StreamState<T>,
}

impl<T> MessageStream<T> {
    fn immediate_error(err: ProtobufError) -> Self {
        Self {
            state: StreamState::ImmediateError(Some(err)),
        }
    }

    fn active(inner: RpcStream<Value>, decoder: ResponseDecoder<T>) -> Self {
        Self {
            state: StreamState::Active { inner, decoder },
        }
    }
}

impl<T> Stream for MessageStream<T> {
    type Item = Result<T, ProtobufError>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        match &mut self.state {
            StreamState::Done => Poll::Ready(None),
            StreamState::ImmediateError(err) => {
                let err = err.take();
                self.state = StreamState::Done;
                Poll::Ready(err.map(Err))
            }
            StreamState::Active { inner, decoder } => match Pin::new(&mut *inner).poll_next(cx) {
                Poll::Pending => Poll::Pending,
                Poll::Ready(None) => {
                    self.state = StreamState::Done;
                    Poll::Ready(None)
                }
                Poll::Ready(Some(Err(rpc_err))) => {
                    self.state = StreamState::Done;
                    let proto_err = match rpc_err {
                        RpcError::Input(boxed) => match boxed.downcast::<ProtobufError>() {
                            Ok(err) => *err,
                            Err(boxed) => ProtobufError::Rpc(RpcError::Input(boxed)),
                        },
                        other => ProtobufError::Rpc(other),
                    };
                    Poll::Ready(Some(Err(proto_err)))
                }
                Poll::Ready(Some(Ok(value))) => match decoder.decode(value) {
                    Ok(msg) => Poll::Ready(Some(Ok(msg))),
                    Err(err) => {
                        inner.close();
                        self.state = StreamState::Done;
                        Poll::Ready(Some(Err(err)))
                    }
                },
            },
        }
    }
}
