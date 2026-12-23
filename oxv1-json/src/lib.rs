extern crate ox_memory as oxv1_memory;

mod parser;
use oxv1_memory::{ChargedText, OwnedBuffer, Quota};
use std::sync::Arc;

#[derive(Clone, Copy, Debug)]
pub struct Limits {
    pub raw_bytes: usize,
    pub tokens: usize,
    pub decoded_bytes: usize,
    pub depth: usize,
}

pub fn validate_native(input: &[u8]) -> Result<(), Error> {
    std::str::from_utf8(input).map_err(|_| Error::Syntax(0))?;
    parser::validate_native(input, Limits {
        raw_bytes: input.len(),
        tokens: input.len().max(1),
        decoded_bytes: input.len(),
        depth: 128,
    })
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Error {
    Resource(oxv1_memory::Error),
    Limit(&'static str),
    Syntax(usize),
    Duplicate,
}
impl From<oxv1_memory::Error> for Error {
    fn from(e: oxv1_memory::Error) -> Self {
        Self::Resource(e)
    }
}
impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "bounded JSON: {self:?}")
    }
}
impl std::error::Error for Error {}

const WORD: usize = std::mem::size_of::<usize>();
const RECORD: usize = 6 * WORD;
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    Number,
    Boolean,
    Null,
    String,
    Array,
    Object,
}
#[derive(Clone, Copy)]
struct Token {
    kind: Kind,
    start: usize,
    end: usize,
    next: usize,
    text: usize,
    length: usize,
}
impl Token {
    fn bytes(self) -> [u8; RECORD] {
        let mut bytes = [0; RECORD];
        for (i, n) in [
            self.kind as usize,
            self.start,
            self.end,
            self.next,
            self.text,
            self.length,
        ]
        .into_iter()
        .enumerate()
        {
            bytes[i * WORD..(i + 1) * WORD].copy_from_slice(&n.to_ne_bytes());
        }
        bytes
    }
}
struct Arenas {
    tokens: OwnedBuffer,
    text: OwnedBuffer,
}
pub struct Document {
    raw: ChargedText,
    tokens: OwnedBuffer,
    text: ChargedText,
    count: usize,
    keys: OwnedBuffer,
}
impl Document {
    pub fn parse(quota: Arc<Quota>, input: &[u8], limits: Limits) -> Result<Self, Error> {
        if input.len() > limits.raw_bytes
            || limits.depth > 128
        {
            return Err(Error::Limit("input/token/depth policy"));
        }
        std::str::from_utf8(input).map_err(|_| Error::Syntax(0))?;
        let mut raw = OwnedBuffer::new(quota.clone(), input.len().max(1))?;
        raw.try_append(input)?;
        let (count, text_bytes) = parser::parse(raw.as_slice(), limits, None)?;
        let token_bytes = count
            .checked_mul(RECORD)
            .ok_or(Error::Limit("token layout"))?;
        let mut arenas = Arenas {
            tokens: OwnedBuffer::new(quota.clone(), token_bytes)?,
            text: OwnedBuffer::new(quota.clone(), text_bytes.max(1))?,
        };
        let zero = [0; RECORD];
        arenas.tokens.try_reserve_capacity(token_bytes)?;
        arenas.text.try_reserve_capacity(text_bytes.max(1))?;
        for _ in 0..count {
            arenas.tokens.try_append(&zero)?;
        }
        parser::parse(raw.as_slice(), limits, Some(&mut arenas))?;
        let key_bytes = count
            .checked_mul(WORD)
            .ok_or(Error::Limit("key index layout"))?;
        let mut doc = Self {
            raw: ChargedText::from_buffer(raw)?,
            tokens: arenas.tokens,
            text: ChargedText::from_buffer(arenas.text)?,
            count,
            keys: OwnedBuffer::new(quota, key_bytes)?,
        };
        doc.index_keys()?;
        Ok(doc)
    }
    pub fn root(&self) -> View<'_> {
        View {
            doc: self,
            index: 0,
        }
    }
    pub fn raw_document(&self) -> &str {
        self.raw.as_str()
    }
    pub fn token_count(&self) -> usize {
        self.count
    }
    fn key(&self, index: usize) -> usize {
        usize::from_ne_bytes(
            self.keys.as_slice()[index * WORD..(index + 1) * WORD]
                .try_into()
                .unwrap(),
        )
    }
    fn swap_keys(&mut self, a: usize, b: usize) -> Result<(), Error> {
        let x = self.key(a);
        let y = self.key(b);
        self.keys.try_overwrite(a * WORD, &y.to_ne_bytes())?;
        self.keys.try_overwrite(b * WORD, &x.to_ne_bytes())?;
        Ok(())
    }
    fn key_less(&self, a: usize, b: usize) -> bool {
        let a = self.key(a);
        let b = self.key(b);
        (
            View {
                doc: self,
                index: a,
            }
            .as_str()
            .unwrap(),
            a,
        ) < (
            View {
                doc: self,
                index: b,
            }
            .as_str()
            .unwrap(),
            b,
        )
    }
    fn sift(&mut self, start: usize, mut root: usize, length: usize) -> Result<(), Error> {
        while root < length / 2 {
            let mut child = root * 2 + 1;
            if child + 1 < length && self.key_less(start + child, start + child + 1) {
                child += 1;
            }
            if !self.key_less(start + root, start + child) {
                break;
            }
            self.swap_keys(start + root, start + child)?;
            root = child;
        }
        Ok(())
    }
    fn index_keys(&mut self) -> Result<(), Error> {
        self.keys.try_reserve_capacity(self.count * WORD)?;
        for index in 0..self.count {
            let mut t = self.token(index);
            if t.kind != Kind::Object {
                continue;
            }
            let start = self.keys.len() / WORD;
            let mut cursor = index + 1;
            while cursor < t.next {
                self.keys.try_append(&cursor.to_ne_bytes())?;
                cursor = self.token(cursor + 1).next;
            }
            let count = self.keys.len() / WORD - start;
            for root in (0..count / 2).rev() {
                self.sift(start, root, count)?;
            }
            for end in (1..count).rev() {
                self.swap_keys(start, start + end)?;
                self.sift(start, 0, end)?;
            }
            t.text = start;
            t.length = count;
            self.tokens.try_overwrite(index * RECORD, &t.bytes())?;
        }
        Ok(())
    }
    fn token(&self, index: usize) -> Token {
        let b = &self.tokens.as_slice()[index * RECORD..(index + 1) * RECORD];
        let get = |i: usize| usize::from_ne_bytes(b[i * WORD..(i + 1) * WORD].try_into().unwrap());
        let kind = match get(0) {
            0 => Kind::Number,
            1 => Kind::Boolean,
            2 => Kind::Null,
            3 => Kind::String,
            4 => Kind::Array,
            5 => Kind::Object,
            _ => unreachable!("private token kind"),
        };
        Token {
            kind,
            start: get(1),
            end: get(2),
            next: get(3),
            text: get(4),
            length: get(5),
        }
    }
}
#[derive(Clone, Copy)]
pub struct View<'a> {
    doc: &'a Document,
    index: usize,
}
impl<'a> View<'a> {
    pub fn kind(self) -> Kind {
        self.doc.token(self.index).kind
    }
    pub fn raw(self) -> &'a str {
        let t = self.doc.token(self.index);
        &self.doc.raw[t.start..t.end]
    }
    pub fn as_str(self) -> Option<&'a str> {
        let t = self.doc.token(self.index);
        (t.kind == Kind::String).then(|| &self.doc.text[t.text..t.text + t.length])
    }
    pub fn charged_text(self) -> Option<ChargedText> {
        let t = self.doc.token(self.index);
        (t.kind == Kind::String).then(|| {
            self.doc
                .text
                .slice(t.text..t.text + t.length)
                .expect("validated token range")
        })
    }
    pub fn as_bool(self) -> Option<bool> {
        (self.kind() == Kind::Boolean).then(|| self.raw() == "true")
    }
    pub fn number(self) -> Option<serde_json::Number> {
        (self.kind() == Kind::Number)
            .then(|| serde_json::from_str(self.raw()).expect("validated number"))
    }
    pub fn array(self) -> Option<Items<'a>> {
        (self.kind() == Kind::Array).then(|| Items {
            doc: self.doc,
            next: self.index + 1,
            end: self.doc.token(self.index).next,
        })
    }
    pub fn members(self) -> Option<Members<'a>> {
        (self.kind() == Kind::Object).then(|| Members {
            items: Items {
                doc: self.doc,
                next: self.index + 1,
                end: self.doc.token(self.index).next,
            },
        })
    }
    pub fn get(self, key: &str) -> Option<Self> {
        self.members()?
            .filter(|(k, _)| k.as_str() == Some(key))
            .map(|(_, v)| v)
            .last()
    }
    pub fn get_unique(self, key: &str) -> Result<Option<Self>, Error> {
        let mut result = None;
        for (_, value) in self
            .members()
            .into_iter()
            .flatten()
            .filter(|(k, _)| k.as_str() == Some(key))
        {
            if result.is_some() {
                return Err(Error::Duplicate);
            }
            result = Some(value);
        }
        Ok(result)
    }
}
impl serde::Serialize for View<'_> {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        use serde::ser::{SerializeMap, SerializeSeq};
        match self.kind() {
            Kind::Null => s.serialize_unit(),
            Kind::Boolean => s.serialize_bool(self.as_bool().unwrap()),
            Kind::Number => self.number().unwrap().serialize(s),
            Kind::String => s.serialize_str(self.as_str().unwrap()),
            Kind::Array => {
                let mut out = s.serialize_seq(None)?;
                for value in self.array().unwrap() {
                    out.serialize_element(&value)?;
                }
                out.end()
            }
            Kind::Object => {
                let t = self.doc.token(self.index);
                let mut out = s.serialize_map(None)?;
                for i in t.text..t.text + t.length {
                    let index = self.doc.key(i);
                    let key = View {
                        doc: self.doc,
                        index,
                    }
                    .as_str()
                    .unwrap();
                    if i + 1 < t.text + t.length
                        && (View {
                            doc: self.doc,
                            index: self.doc.key(i + 1),
                        })
                        .as_str()
                            == Some(key)
                    {
                        continue;
                    }
                    out.serialize_entry(
                        key,
                        &View {
                            doc: self.doc,
                            index: index + 1,
                        },
                    )?;
                }
                out.end()
            }
        }
    }
}
#[derive(Clone)]
pub struct Items<'a> {
    doc: &'a Document,
    next: usize,
    end: usize,
}
impl<'a> Iterator for Items<'a> {
    type Item = View<'a>;
    fn next(&mut self) -> Option<Self::Item> {
        if self.next >= self.end {
            return None;
        }
        let index = self.next;
        self.next = self.doc.token(index).next;
        Some(View {
            doc: self.doc,
            index,
        })
    }
}
pub struct Members<'a> {
    items: Items<'a>,
}
impl<'a> Iterator for Members<'a> {
    type Item = (View<'a>, View<'a>);
    fn next(&mut self) -> Option<Self::Item> {
        let key = self.items.next()?;
        Some((key, self.items.next().expect("validated object pair")))
    }
}
