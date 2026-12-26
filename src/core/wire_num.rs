use std::collections::BTreeMap;
use std::fmt;

use serde::de::{self, Visitor};
use serde::{Deserialize, Deserializer, Serialize, Serializer};

/// Largest integer magnitude represented exactly by IEEE 754 `f64` (2^53).
const MAX_EXACT_FLOAT_INT: f64 = (1_i64 << f64::MANTISSA_DIGITS) as f64;

/// Wire `f64` wrapper supporting `"NaN"`, `"Infinity"`, and `"-Infinity"`.
struct WireF64(f64);

impl Serialize for WireF64 {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        if self.0.is_nan() {
            serializer.serialize_str("NaN")
        } else if self.0 == f64::INFINITY {
            serializer.serialize_str("Infinity")
        } else if self.0 == f64::NEG_INFINITY {
            serializer.serialize_str("-Infinity")
        } else {
            serializer.serialize_f64(self.0)
        }
    }
}

impl<'de> Deserialize<'de> for WireF64 {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct WireF64Visitor;
        impl Visitor<'_> for WireF64Visitor {
            type Value = WireF64;
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a number or \"NaN\", \"Infinity\", \"-Infinity\"")
            }
            fn visit_i64<E: de::Error>(self, v: i64) -> Result<WireF64, E> {
                Ok(WireF64(v as f64))
            }
            fn visit_u64<E: de::Error>(self, v: u64) -> Result<WireF64, E> {
                Ok(WireF64(v as f64))
            }
            fn visit_f64<E: de::Error>(self, v: f64) -> Result<WireF64, E> {
                Ok(WireF64(v))
            }
            fn visit_str<E: de::Error>(self, v: &str) -> Result<WireF64, E> {
                match v {
                    "NaN" => Ok(WireF64(f64::NAN)),
                    "Infinity" => Ok(WireF64(f64::INFINITY)),
                    "-Infinity" => Ok(WireF64(f64::NEG_INFINITY)),
                    other => Err(E::invalid_value(de::Unexpected::Str(other), &self)),
                }
            }
        }
        deserializer.deserialize_any(WireF64Visitor)
    }
}

/// Wire `i64` wrapper accepting JSON integers and integral floats within `±2^53`.
struct WireI64(i64);

impl<'de> Deserialize<'de> for WireI64 {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct WireI64Visitor;
        impl Visitor<'_> for WireI64Visitor {
            type Value = WireI64;
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("an integer or integral float within +-2^53")
            }
            fn visit_i64<E: de::Error>(self, v: i64) -> Result<WireI64, E> {
                Ok(WireI64(v))
            }
            fn visit_u64<E: de::Error>(self, v: u64) -> Result<WireI64, E> {
                i64::try_from(v)
                    .map(WireI64)
                    .map_err(|_| E::invalid_value(de::Unexpected::Unsigned(v), &self))
            }
            fn visit_f64<E: de::Error>(self, v: f64) -> Result<WireI64, E> {
                if v.is_finite() && v.fract() == 0.0 && v.abs() <= MAX_EXACT_FLOAT_INT {
                    Ok(WireI64(v as i64))
                } else {
                    Err(E::invalid_value(de::Unexpected::Float(v), &self))
                }
            }
        }
        deserializer.deserialize_any(WireI64Visitor)
    }
}

pub(crate) mod f64 {
    use super::WireF64;
    use serde::{Deserialize, Deserializer, Serialize, Serializer};

    pub(crate) fn serialize<S: Serializer>(v: &f64, s: S) -> Result<S::Ok, S::Error> {
        WireF64(*v).serialize(s)
    }

    pub(crate) fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<f64, D::Error> {
        WireF64::deserialize(d).map(|w| w.0)
    }
}

pub(crate) mod opt_f64 {
    use super::WireF64;
    use serde::{Deserialize, Deserializer, Serialize, Serializer};

    pub(crate) fn serialize<S: Serializer>(v: &Option<f64>, s: S) -> Result<S::Ok, S::Error> {
        v.map(WireF64).serialize(s)
    }

    pub(crate) fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Option<f64>, D::Error> {
        Option::<WireF64>::deserialize(d).map(|o| o.map(|w| w.0))
    }
}

pub(crate) mod series_f64 {
    use super::{BTreeMap, WireF64};
    use serde::{Deserialize, Deserializer, Serialize, Serializer};

    type OptSeries = Option<BTreeMap<String, Vec<Option<f64>>>>;

    pub(crate) fn serialize<S: Serializer>(v: &OptSeries, s: S) -> Result<S::Ok, S::Error> {
        let wrapped = v.as_ref().map(|map| {
            map.iter()
                .map(|(k, pts)| {
                    (
                        k.as_str(),
                        pts.iter().map(|p| p.map(WireF64)).collect::<Vec<_>>(),
                    )
                })
                .collect::<BTreeMap<_, _>>()
        });
        wrapped.serialize(s)
    }

    pub(crate) fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<OptSeries, D::Error> {
        let raw = Option::<BTreeMap<String, Vec<Option<WireF64>>>>::deserialize(d)?;
        Ok(raw.map(|map| {
            map.into_iter()
                .map(|(k, pts)| (k, pts.into_iter().map(|p| p.map(|w| w.0)).collect()))
                .collect()
        }))
    }
}

pub(crate) mod i64 {
    use super::WireI64;
    use serde::{Deserialize, Deserializer};

    pub(crate) fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<i64, D::Error> {
        WireI64::deserialize(d).map(|w| w.0)
    }
}

pub(crate) mod opt_i64 {
    use super::WireI64;
    use serde::{Deserialize, Deserializer, Serialize, Serializer};

    pub(crate) fn serialize<S: Serializer>(v: &Option<i64>, s: S) -> Result<S::Ok, S::Error> {
        v.serialize(s)
    }

    pub(crate) fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Option<i64>, D::Error> {
        Option::<WireI64>::deserialize(d).map(|o| o.map(|w| w.0))
    }
}

pub(crate) mod opt_u32 {
    use super::{WireI64, de};
    use serde::{Deserialize, Deserializer};

    pub(crate) fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Option<u32>, D::Error> {
        let Some(WireI64(v)) = Option::<WireI64>::deserialize(d)? else {
            return Ok(None);
        };
        u32::try_from(v)
            .map(Some)
            .map_err(|_| de::Error::invalid_value(de::Unexpected::Signed(v), &"a non-negative u32"))
    }
}
