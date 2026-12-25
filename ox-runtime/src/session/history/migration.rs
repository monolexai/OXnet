use super::*;
use serde::de::{DeserializeSeed, MapAccess, SeqAccess, Visitor};
use std::io::{self, BufReader, Read};

struct Tee<R, F> {
    reader: R,
    copy: F,
}
impl<R: Read, F: FnMut(&[u8]) -> io::Result<()>> Read for Tee<R, F> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let n = self.reader.read(buf)?;
        if n > 0 {
            (self.copy)(&buf[..n])?;
        }
        Ok(n)
    }
}
struct Sink<'a, 'c> {
    tx: &'a Transaction<'c>,
    id: &'a str,
    header: Option<Value>,
    count: i64,
}
impl Sink<'_, '_> {
    fn entry(&mut self, entry: Value) -> Result<(), Error> {
        if self.header.is_none() {
            if entry["id"] != self.id {
                return Err(Error::Custody("invalid legacy canonical header".into()));
            }
            self.header = Some(entry);
            return Ok(());
        }
        self.count = self
            .count
            .checked_add(1)
            .ok_or_else(|| Error::Custody("history count exhausted".into()))?;
        append_node(self.tx, self.id, self.count, &entry)
    }
}
struct Entries<'a, 'b, 'c> {
    sink: &'a mut Sink<'b, 'c>,
}
impl<'de> DeserializeSeed<'de> for Entries<'_, '_, '_> {
    type Value = ();
    fn deserialize<D: serde::Deserializer<'de>>(self, d: D) -> Result<(), D::Error> {
        d.deserialize_seq(self)
    }
}
impl<'de> Visitor<'de> for Entries<'_, '_, '_> {
    type Value = ();
    fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("history entries")
    }
    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<(), A::Error> {
        while let Some(entry) = seq.next_element::<Value>()? {
            self.sink.entry(entry).map_err(serde::de::Error::custom)?;
        }
        Ok(())
    }
}
struct Legacy<'a, 'b, 'c> {
    sink: &'a mut Sink<'b, 'c>,
}
impl<'de> DeserializeSeed<'de> for Legacy<'_, '_, '_> {
    type Value = Option<String>;
    fn deserialize<D: serde::Deserializer<'de>>(self, d: D) -> Result<Self::Value, D::Error> {
        d.deserialize_map(self)
    }
}
impl<'de> Visitor<'de> for Legacy<'_, '_, '_> {
    type Value = Option<String>;
    fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("legacy history document")
    }
    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
        let mut leaf = None;
        let mut seen = 0u8;
        while let Some(key) = map.next_key::<String>()? {
            let bit = match key.as_str() {
                "version" => 1,
                "entries" => 2,
                "leaf_id" => 4,
                _ => 0,
            };
            if bit != 0 && seen & bit != 0 {
                return Err(serde::de::Error::custom("duplicate legacy history field"));
            }
            seen |= bit;
            match key.as_str() {
                "entries" => map.next_value_seed(Entries {
                    sink: &mut *self.sink,
                })?,
                "leaf_id" => leaf = map.next_value::<Option<String>>()?,
                _ => {
                    map.next_value::<serde::de::IgnoredAny>()?;
                }
            }
        }
        if self.sink.header.is_none() {
            return Err(serde::de::Error::custom(
                "unsupported/incomplete legacy history document",
            ));
        }
        Ok(leaf)
    }
}

pub(in crate::session) fn ensure(conn: &mut Connection, id: &str) -> Result<(), Error> {
    let format: Option<i64> = conn.prepare_cached("SELECT format_version FROM session_documents WHERE session_id=?1")?
        .query_row([id], |r| r.get(0)).optional()?;
    if format != Some(1) {
        return Ok(());
    }
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let (rowid, format): (i64, i64) = tx.query_row(
        "SELECT rowid,format_version FROM session_documents WHERE session_id=?1",
        [id],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    if format != 1 {
        return Ok(());
    }
    let mut sink = Sink {
        tx: &tx,
        id,
        header: None,
        count: 0,
    };
    let leaf = {
        let blob = tx.blob_open(
            rusqlite::DatabaseName::Main,
            "session_documents",
            "document",
            rowid,
            true,
        )?;
        let mut part = 0i64;
        let tee = Tee {
            reader: blob,
            copy: |bytes: &[u8]| {
                tx.execute(
                    "INSERT INTO history_legacy_chunks(session_id,part,bytes) VALUES(?1,?2,?3)",
                    params![id, part, bytes],
                )
                .map_err(io::Error::other)?;
                part += 1;
                Ok(())
            },
        };
        let mut decoder = serde_json::Deserializer::from_reader(BufReader::new(tee));
        let leaf = Legacy {
            sink: &mut sink,
        }
        .deserialize(&mut decoder)
        .map_err(|e| Error::Custody(format!("legacy history migration failed: {e}")))?;
        decoder
            .end()
            .map_err(|e| Error::Custody(format!("legacy history trailing data: {e}")))?;
        leaf
    };
    let head = Head {
        version: 2,
        header: sink.header.take().unwrap(),
        leaf_id: leaf,
        count: sink.count,
    };
    tx.execute(
        "UPDATE session_documents SET document=?2,format_version=2 WHERE session_id=?1",
        params![id, serde_json::to_string(&head)?],
    )?;
    tx.commit()?;
    Ok(())
}
