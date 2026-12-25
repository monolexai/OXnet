use crate::Error;
use serde::{
    de::{IgnoredAny, MapAccess, SeqAccess, Visitor},
    Deserialize, Deserializer,
};
use std::{borrow::Cow, fmt};

#[derive(Deserialize)]
struct Entry {
    message: Message,
}
#[derive(Deserialize)]
struct Message {
    content: Text,
}
#[derive(Deserialize)]
struct Block<'a> {
    #[serde(rename = "type", borrow)]
    kind: Cow<'a, str>,
    #[serde(borrow)]
    text: Option<BorrowedText<'a>>,
}
#[derive(Deserialize)]
struct BorrowedText<'a>(#[serde(borrow)] Cow<'a, str>);
struct Text(Result<String, Error>);
struct Validated;
impl<'de> Deserialize<'de> for Validated {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct Check;
        impl<'de> Visitor<'de> for Check {
            type Value = Validated;
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("valid JSON")
            }
            fn visit_unit<E: serde::de::Error>(self) -> Result<Validated, E> {
                Ok(Validated)
            }
            fn visit_bool<E: serde::de::Error>(self, _: bool) -> Result<Validated, E> {
                Ok(Validated)
            }
            fn visit_i64<E: serde::de::Error>(self, _: i64) -> Result<Validated, E> {
                Ok(Validated)
            }
            fn visit_u64<E: serde::de::Error>(self, _: u64) -> Result<Validated, E> {
                Ok(Validated)
            }
            fn visit_f64<E: serde::de::Error>(self, _: f64) -> Result<Validated, E> {
                Ok(Validated)
            }
            fn visit_str<E: serde::de::Error>(self, _: &str) -> Result<Validated, E> {
                Ok(Validated)
            }
            fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Validated, A::Error> {
                while seq.next_element::<Validated>()?.is_some() {}
                Ok(Validated)
            }
            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Validated, A::Error> {
                while map.next_key::<Validated>()?.is_some() {
                    map.next_value::<Validated>()?;
                }
                Ok(Validated)
            }
        }
        d.deserialize_any(Check)
    }
}
fn append(out: &mut String, text: &str) -> Result<(), Error> {
    let needed = out.len() + text.len();
    if needed > out.capacity() {
        let capacity = needed.max(out.capacity().saturating_mul(2));
        out.try_reserve_exact(capacity - out.len())
            .map_err(|_| Error::Budget("child text allocation unavailable".into()))?;
    }
    out.push_str(text);
    Ok(())
}
impl<'de> Deserialize<'de> for Text {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct Blocks;
        impl<'de> Visitor<'de> for Blocks {
            type Value = Text;
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("canonical content block array")
            }
            fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Text, A::Error> {
                let mut out = String::new();
                while let Some(block) = seq.next_element::<Block<'de>>()? {
                    if block.kind == "text" {
                        let Some(text) = block.text else {
                            return Err(serde::de::Error::custom("text block has no string text"));
                        };
                        if let Err(error) = append(&mut out, &text.0) {
                            while seq.next_element::<IgnoredAny>()?.is_some() {}
                            return Ok(Text(Err(error)));
                        }
                    }
                }
                Ok(Text(Ok(out)))
            }
        }
        d.deserialize_seq(Blocks)
    }
}
pub(super) fn extract(raw: &[u8]) -> Result<String, Error> {
    let _: Validated = serde_json::from_slice(raw)
        .map_err(|e| Error::Custody(format!("invalid canonical child completion: {e}")))?;
    let entry: Entry = serde_json::from_slice(raw)
        .map_err(|e| Error::Custody(format!("invalid canonical child completion: {e}")))?;
    entry.message.content.0
}

