use serde_json::{Map, Number, Value};

const MAX_EXACT_FLOAT_INT: f64 = (1_i64 << f64::MANTISSA_DIGITS) as f64;

pub(crate) fn normalize_trace(trace: Value) -> Value {
    normalize_value(trace, None)
}

fn normalize_value(value: Value, key: Option<&str>) -> Value {
    match value {
        Value::Null | Value::Bool(_) | Value::Number(_) => value,
        Value::String(s) => Value::String(normalize_string(&s, key)),
        Value::Array(items) => Value::Array(
            items
                .into_iter()
                .map(|v| normalize_value(v, None))
                .collect(),
        ),
        Value::Object(map) => {
            let is_setup = map.get("type").and_then(Value::as_str) == Some("SETUP");
            let mut out = Map::new();
            for (k, v) in map {
                if (k == "clientVersion" || (is_setup && k == "version")) && v.is_string() {
                    out.insert(k, Value::String("<version>".to_owned()));
                } else {
                    let norm = normalize_value(v, Some(&k));
                    out.insert(k, norm);
                }
            }
            Value::Object(out)
        }
    }
}

fn normalize_string(input: &str, key: Option<&str>) -> String {
    if !matches!(key, Some("message" | "reason")) {
        return input.to_owned();
    }
    let bytes = input.as_bytes();
    let mut out = String::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        let prev_word = i > 0 && is_word(bytes[i - 1]);
        if !prev_word
            && bytes[i].is_ascii_digit()
            && let Some(end) = match_ms_token(bytes, i)
        {
            out.push_str("<ms>");
            i = end;
            continue;
        }
        let ch = input[i..].chars().next().unwrap();
        out.push(ch);
        i += ch.len_utf8();
    }
    out
}

fn is_word(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_'
}

fn match_ms_token(b: &[u8], start: usize) -> Option<usize> {
    let mut j = start;
    while j < b.len() && b[j].is_ascii_digit() {
        j += 1;
    }
    if j == start {
        return None;
    }
    if j + 1 < b.len() && b[j] == b'.' && b[j + 1].is_ascii_digit() {
        j += 1;
        while j < b.len() && b[j].is_ascii_digit() {
            j += 1;
        }
    }
    while j < b.len() && b[j].is_ascii_whitespace() {
        j += 1;
    }
    let rest = &b[j..];
    let unit = [b"milliseconds".as_slice(), b"millisecond", b"ms"]
        .into_iter()
        .find(|u| rest.len() >= u.len() && rest[..u.len()].eq_ignore_ascii_case(u))?;
    let end = j + unit.len();
    (end == b.len() || !is_word(b[end])).then_some(end)
}

pub(crate) fn json_eq(a: &Value, b: &Value) -> bool {
    match (a, b) {
        (Value::Null, Value::Null) => true,
        (Value::Bool(x), Value::Bool(y)) => x == y,
        (Value::String(x), Value::String(y)) => x == y,
        (Value::Number(x), Value::Number(y)) => number_eq(x, y),
        (Value::Array(x), Value::Array(y)) => {
            x.len() == y.len() && x.iter().zip(y).all(|(l, r)| json_eq(l, r))
        }
        (Value::Object(x), Value::Object(y)) => {
            x.len() == y.len()
                && x.iter()
                    .all(|(k, v)| y.get(k).is_some_and(|yv| json_eq(v, yv)))
        }
        _ => false,
    }
}

fn number_eq(a: &Number, b: &Number) -> bool {
    match (a.as_i64(), b.as_i64(), a.as_u64(), b.as_u64()) {
        (Some(x), Some(y), _, _) => x == y,
        (_, _, Some(x), Some(y)) => x == y,
        (Some(x), _, _, Some(y)) => x >= 0 && (x as u64) == y,
        (_, Some(y), Some(x), _) => y >= 0 && x == (y as u64),
        (Some(i), _, _, _) => b.as_f64().is_some_and(|f| int_eq_f64(i, f)),
        (_, Some(i), _, _) => a.as_f64().is_some_and(|f| int_eq_f64(i, f)),
        (_, _, Some(u), _) => b.as_f64().is_some_and(|f| uint_eq_f64(u, f)),
        (_, _, _, Some(u)) => a.as_f64().is_some_and(|f| uint_eq_f64(u, f)),
        _ => a.as_f64() == b.as_f64(),
    }
}

fn int_eq_f64(i: i64, f: f64) -> bool {
    f.is_finite()
        && f.fract() == 0.0
        && f.abs() <= MAX_EXACT_FLOAT_INT
        && (i as f64) == f
        && (f as i64) == i
}

fn uint_eq_f64(u: u64, f: f64) -> bool {
    f.is_finite()
        && f.fract() == 0.0
        && (0.0..=MAX_EXACT_FLOAT_INT).contains(&f)
        && (u as f64) == f
        && (f as u64) == u
}

pub(crate) fn matches_partial(actual: &Value, expected: &Value) -> bool {
    match expected {
        Value::Array(exp) => actual.as_array().is_some_and(|act| {
            act.len() == exp.len() && act.iter().zip(exp).all(|(a, e)| matches_partial(a, e))
        }),
        Value::Object(exp) => actual.as_object().is_some_and(|act| {
            exp.iter()
                .all(|(k, ev)| act.get(k).is_some_and(|av| matches_partial(av, ev)))
        }),
        _ => json_eq(actual, expected),
    }
}

pub(crate) fn first_diff(section: &str, expected: &Value, actual: &Value) -> Option<String> {
    if json_eq(expected, actual) {
        return None;
    }
    if let (Some(exp), Some(act)) = (expected.as_array(), actual.as_array()) {
        for i in 0..exp.len().max(act.len()) {
            match (exp.get(i), act.get(i)) {
                (Some(e), Some(a)) if json_eq(e, a) => continue,
                (Some(e), Some(a)) if section == "frames" => {
                    if let Some(inner) = first_diff(&format!("{section}[{i}]"), e, a) {
                        return Some(inner);
                    }
                }
                (Some(e), Some(a)) => {
                    return Some(format!(
                        "{section}[{i}] differs:\n  expected: {e}\n  actual:   {a}"
                    ));
                }
                (Some(e), None) => {
                    return Some(format!(
                        "{section}[{i}] missing (expected {}, got {}):\n  expected: {e}",
                        exp.len(),
                        act.len()
                    ));
                }
                (None, Some(a)) => {
                    return Some(format!(
                        "{section}[{i}] extra (expected {}, got {}):\n  actual:   {a}",
                        exp.len(),
                        act.len()
                    ));
                }
                (None, None) => {}
            }
        }
    }
    Some(format!(
        "{section} differs:\n  expected: {expected}\n  actual:   {actual}"
    ))
}
