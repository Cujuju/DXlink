use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::handshake::client::Request;
use tokio_tungstenite::tungstenite::http::header::{HeaderName, HeaderValue};

use super::ConnectorOptions;

pub(super) fn build_request(url: &str, options: &ConnectorOptions) -> Result<Request, String> {
    let mut request = url
        .into_client_request()
        .map_err(|err| format!("invalid WebSocket URL: {err}"))?;

    match request.uri().scheme_str() {
        Some(scheme) if scheme.eq_ignore_ascii_case("ws") || scheme.eq_ignore_ascii_case("wss") => {
        }
        Some(other) => {
            return Err(format!(
                "unsupported WebSocket URL scheme '{other}': expected ws or wss"
            ));
        }
        None => return Err("missing WebSocket URL scheme: expected ws or wss".to_owned()),
    }

    if request.uri().host().is_none_or(str::is_empty) {
        return Err("missing host in WebSocket URL".to_owned());
    }

    for (name, value) in &options.headers {
        let header_name = HeaderName::from_bytes(name.as_bytes())
            .map_err(|err| format!("invalid header name '{name}': {err}"))?;
        let header_value = HeaderValue::from_str(value)
            .map_err(|err| format!("invalid header value for '{name}': {err}"))?;
        request.headers_mut().append(header_name, header_value);
    }

    if !options.protocols.is_empty() {
        for protocol in &options.protocols {
            if !is_valid_protocol(protocol) {
                return Err(format!("invalid WebSocket subprotocol '{protocol}'"));
            }
        }
        let joined = options.protocols.join(", ");
        let header_value = HeaderValue::from_str(&joined)
            .map_err(|err| format!("invalid WebSocket subprotocol header: {err}"))?;
        request.headers_mut().insert(
            HeaderName::from_static("sec-websocket-protocol"),
            header_value,
        );
    }

    Ok(request)
}

fn is_valid_protocol(protocol: &str) -> bool {
    !protocol.is_empty() && protocol.bytes().all(is_http_token_byte)
}

fn is_http_token_byte(byte: u8) -> bool {
    byte.is_ascii_alphanumeric()
        || matches!(
            byte,
            b'!' | b'#'
                | b'$'
                | b'%'
                | b'&'
                | b'\''
                | b'*'
                | b'+'
                | b'-'
                | b'.'
                | b'^'
                | b'_'
                | b'`'
                | b'|'
                | b'~'
        )
}
