use crate::{Arenas, Error, Kind, Limits, Token, RECORD};

pub(super) fn parse(
    raw: &[u8],
    limits: Limits,
    output: Option<&mut Arenas>,
) -> Result<(usize, usize), Error> {
    parse_policy(raw, limits, output, false)
}

pub(super) fn validate_native(raw: &[u8], limits: Limits) -> Result<(), Error> {
    parse_policy(raw, limits, None, true).map(|_| ())
}

fn parse_policy(raw: &[u8], limits: Limits, output: Option<&mut Arenas>, native_depth: bool) -> Result<(usize, usize), Error> {
    let mut p = Parser {
        raw,
        at: 0,
        count: 0,
        text: 0,
        limits,
        output,
        native_depth,
    };
    p.space();
    p.value(1)?;
    p.space();
    if p.at != raw.len() {
        return Err(Error::Syntax(p.at));
    }
    Ok((p.count, p.text))
}
struct Parser<'a, 'o> {
    raw: &'a [u8],
    at: usize,
    count: usize,
    text: usize,
    limits: Limits,
    output: Option<&'o mut Arenas>,
    native_depth: bool,
}
impl Parser<'_, '_> {
    fn space(&mut self) {
        while matches!(self.raw.get(self.at), Some(b' ' | b'\t' | b'\r' | b'\n')) {
            self.at += 1;
        }
    }
    fn take(&mut self, b: u8) -> Result<(), Error> {
        if self.raw.get(self.at) != Some(&b) {
            return Err(Error::Syntax(self.at));
        }
        self.at += 1;
        Ok(())
    }
    fn record(&mut self, index: usize, t: Token) -> Result<(), Error> {
        if let Some(out) = &mut self.output {
            out.tokens.try_overwrite(index * RECORD, &t.bytes())?;
        }
        Ok(())
    }
    fn decoded(&mut self, bytes: &[u8]) -> Result<(), Error> {
        let next = self
            .text
            .checked_add(bytes.len())
            .filter(|n| *n <= self.limits.decoded_bytes)
            .ok_or(Error::Limit("decoded string bytes"))?;
        if let Some(out) = &mut self.output {
            out.text.try_append(bytes)?;
        }
        self.text = next;
        Ok(())
    }
    fn value(&mut self, depth: usize) -> Result<(), Error> {
        if depth > self.limits.depth {
            return Err(Error::Limit("nesting depth"));
        }
        if self.native_depth && depth >= 128 && matches!(self.raw.get(self.at), Some(b'[' | b'{')) {
            return Err(Error::Limit("native container depth"));
        }
        if self.count >= self.limits.tokens {
            return Err(Error::Limit("token count"));
        }
        let index = self.count;
        self.count += 1;
        let start = self.at;
        let text = self.text;
        let kind = match self.raw.get(self.at).copied() {
            Some(b'"') => {
                self.string()?;
                Kind::String
            }
            Some(b'[') => {
                self.at += 1;
                self.space();
                if self.raw.get(self.at) == Some(&b']') {
                    self.at += 1;
                } else {
                    loop {
                        self.value(depth + 1)?;
                        self.space();
                        match self.raw.get(self.at) {
                            Some(b',') => {
                                self.at += 1;
                                self.space();
                            }
                            Some(b']') => {
                                self.at += 1;
                                break;
                            }
                            _ => return Err(Error::Syntax(self.at)),
                        }
                    }
                }
                Kind::Array
            }
            Some(b'{') => {
                self.at += 1;
                self.space();
                if self.raw.get(self.at) == Some(&b'}') {
                    self.at += 1;
                } else {
                    loop {
                        if self.raw.get(self.at) != Some(&b'"') {
                            return Err(Error::Syntax(self.at));
                        }
                        self.value(depth + 1)?;
                        self.space();
                        self.take(b':')?;
                        self.space();
                        self.value(depth + 1)?;
                        self.space();
                        match self.raw.get(self.at) {
                            Some(b',') => {
                                self.at += 1;
                                self.space();
                            }
                            Some(b'}') => {
                                self.at += 1;
                                break;
                            }
                            _ => return Err(Error::Syntax(self.at)),
                        }
                    }
                }
                Kind::Object
            }
            Some(b't') => {
                self.literal(b"true")?;
                Kind::Boolean
            }
            Some(b'f') => {
                self.literal(b"false")?;
                Kind::Boolean
            }
            Some(b'n') => {
                self.literal(b"null")?;
                Kind::Null
            }
            Some(b'-' | b'0'..=b'9') => {
                self.number()?;
                Kind::Number
            }
            _ => return Err(Error::Syntax(self.at)),
        };
        self.record(
            index,
            Token {
                kind,
                start,
                end: self.at,
                next: self.count,
                text,
                length: self.text - text,
            },
        )
    }
    fn literal(&mut self, literal: &[u8]) -> Result<(), Error> {
        if !self.raw[self.at..].starts_with(literal) {
            return Err(Error::Syntax(self.at));
        }
        self.at += literal.len();
        Ok(())
    }
    fn digits(&mut self) -> Result<(), Error> {
        let start = self.at;
        while matches!(self.raw.get(self.at), Some(b'0'..=b'9')) {
            self.at += 1;
        }
        if self.at == start {
            return Err(Error::Syntax(self.at));
        }
        Ok(())
    }
    fn number(&mut self) -> Result<(), Error> {
        let start = self.at;
        if self.raw.get(self.at) == Some(&b'-') {
            self.at += 1;
        }
        if self.raw.get(self.at) == Some(&b'0') {
            self.at += 1;
        } else {
            self.digits()?;
        }
        if self.raw.get(self.at) == Some(&b'.') {
            self.at += 1;
            self.digits()?;
        }
        if matches!(self.raw.get(self.at), Some(b'e' | b'E')) {
            self.at += 1;
            if matches!(self.raw.get(self.at), Some(b'+' | b'-')) {
                self.at += 1;
            }
            self.digits()?;
        }
        serde_json::from_slice::<serde_json::Number>(&self.raw[start..self.at])
            .map_err(|_| Error::Syntax(start))?;
        Ok(())
    }
    fn hex4(&mut self) -> Result<u32, Error> {
        let mut value = 0;
        for _ in 0..4 {
            let digit = match self.raw.get(self.at) {
                Some(b'0'..=b'9') => self.raw[self.at] - b'0',
                Some(b'a'..=b'f') => self.raw[self.at] - b'a' + 10,
                Some(b'A'..=b'F') => self.raw[self.at] - b'A' + 10,
                _ => return Err(Error::Syntax(self.at)),
            };
            self.at += 1;
            value = value * 16 + u32::from(digit);
        }
        Ok(value)
    }
    fn string(&mut self) -> Result<(), Error> {
        self.take(b'"')?;
        let mut start = self.at;
        loop {
            match self.raw.get(self.at).copied() {
                Some(b'"') => {
                    self.decoded(&self.raw[start..self.at])?;
                    self.at += 1;
                    return Ok(());
                }
                Some(b'\\') => {
                    self.decoded(&self.raw[start..self.at])?;
                    self.at += 1;
                    let escape = self
                        .raw
                        .get(self.at)
                        .copied()
                        .ok_or(Error::Syntax(self.at))?;
                    self.at += 1;
                    let simple = match escape {
                        b'"' => Some(b'"'),
                        b'\\' => Some(b'\\'),
                        b'/' => Some(b'/'),
                        b'b' => Some(8),
                        b'f' => Some(12),
                        b'n' => Some(10),
                        b'r' => Some(13),
                        b't' => Some(9),
                        _ => None,
                    };
                    if let Some(byte) = simple {
                        self.decoded(&[byte])?;
                    } else if escape == b'u' {
                        let first = self.hex4()?;
                        let point = if (0xd800..=0xdbff).contains(&first) {
                            self.take(b'\\')?;
                            self.take(b'u')?;
                            let last = self.hex4()?;
                            if !(0xdc00..=0xdfff).contains(&last) {
                                return Err(Error::Syntax(self.at));
                            }
                            0x10000 + ((first - 0xd800) << 10) + (last - 0xdc00)
                        } else {
                            first
                        };
                        let ch = char::from_u32(point).ok_or(Error::Syntax(self.at))?;
                        let mut bytes = [0; 4];
                        self.decoded(ch.encode_utf8(&mut bytes).as_bytes())?;
                    } else {
                        return Err(Error::Syntax(self.at));
                    }
                    start = self.at;
                }
                Some(0..=31) | None => return Err(Error::Syntax(self.at)),
                Some(_) => self.at += 1,
            }
        }
    }
}
