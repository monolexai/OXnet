use vte::{Params, Parser, Perform};

pub(super) const SGR_BYTES: usize = 1024;

#[derive(Clone, Copy)]
pub(super) struct Sequence {
    bytes: [u8; SGR_BYTES],
    len: usize,
}
impl Default for Sequence {
    fn default() -> Self {
        Self {
            bytes: [0; SGR_BYTES],
            len: 0,
        }
    }
}
impl Sequence {
    fn push(&mut self, b: u8) {
        self.bytes[self.len] = b;
        self.len += 1;
    }
    fn number(&mut self, mut n: u16) {
        let mut digits = [0; 5];
        let mut at = digits.len();
        loop {
            at -= 1;
            digits[at] = b'0' + (n % 10) as u8;
            n /= 10;
            if n == 0 {
                break;
            }
        }
        for b in &digits[at..] {
            self.push(*b);
        }
    }
    pub(super) fn as_str(&self) -> &str {
        std::str::from_utf8(&self.bytes[..self.len]).expect("ASCII SGR")
    }
    fn from_params(params: &Params) -> Self {
        let mut out = Self::default();
        out.push(27);
        out.push(b'[');
        for (i, group) in params.iter().enumerate() {
            if i != 0 {
                out.push(b';');
            }
            for (j, n) in group.iter().enumerate() {
                if j != 0 {
                    out.push(b':');
                }
                out.number(*n);
            }
        }
        out.push(b'm');
        out
    }
}

#[derive(Default)]
pub(super) struct Filter {
    parser: Parser,
    active: bool,
}
impl Filter {
    pub(super) fn needed(&self, input: &str) -> bool {
        self.active
            || input.contains('\x1b')
            || input.chars().any(|c| ('\u{80}'..='\u{9f}').contains(&c))
    }
    pub(super) fn feed<E>(
        &mut self,
        input: &str,
        mut write: impl FnMut(&str, bool) -> Result<(), E>,
    ) -> Result<(), E> {
        self.active = true;
        struct Sink<'a, F, E> {
            write: &'a mut F,
            error: Option<E>,
        }
        impl<F: FnMut(&str, bool) -> Result<(), E>, E> Sink<'_, F, E> {
            fn send(&mut self, text: &str, sgr: bool) {
                if self.error.is_none() {
                    self.error = (self.write)(text, sgr).err();
                }
            }
        }
        impl<F: FnMut(&str, bool) -> Result<(), E>, E> Perform for Sink<'_, F, E> {
            fn print(&mut self, c: char) {
                if ('\u{fff9}'..='\u{fffb}').contains(&c) {
                    return;
                }
                let mut bytes = [0; 4];
                self.send(c.encode_utf8(&mut bytes), false);
            }
            fn execute(&mut self, b: u8) {
                match b {
                    b'\n' => self.send("\n", false),
                    b'\t' => self.send("\t", false),
                    _ => {}
                }
            }
            fn csi_dispatch(
                &mut self,
                params: &Params,
                intermediates: &[u8],
                ignore: bool,
                action: char,
            ) {
                if !ignore && intermediates.is_empty() && action == 'm' {
                    self.send(Sequence::from_params(params).as_str(), true);
                }
            }
        }
        let mut sink = Sink {
            write: &mut write,
            error: None,
        };
        let mut start = 0;
        for (at, c) in input
            .char_indices()
            .filter(|(_, c)| ('\u{80}'..='\u{9f}').contains(c))
        {
            self.parser.advance(&mut sink, &input.as_bytes()[start..at]);
            let code: &[u8] = match c {
                '\u{90}' => b"\x1bP",
                '\u{98}' => b"\x1bX",
                '\u{9b}' => b"\x1b[",
                '\u{9c}' => b"\x1b\\",
                '\u{9d}' => b"\x1b]",
                '\u{9e}' => b"\x1b^",
                '\u{9f}' => b"\x1b_",
                _ => b"",
            };
            self.parser.advance(&mut sink, code);
            start = at + c.len_utf8();
        }
        self.parser.advance(&mut sink, &input.as_bytes()[start..]);
        match sink.error {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }
}

#[derive(Clone, Copy, Default)]
struct Parameter {
    values: [u16; 6],
    len: u8,
    colon: bool,
}
impl Parameter {
    fn group(values: &[u16], colon: bool) -> Self {
        let mut out = Self::default();
        if values.len() <= out.values.len() {
            out.values[..values.len()].copy_from_slice(values);
            out.len = values.len() as u8;
            out.colon = colon;
        }
        out
    }
    fn write(&self, out: &mut Sequence) {
        if self.len == 0 {
            return;
        }
        out.push(27);
        out.push(b'[');
        for i in 0..self.len as usize {
            if i != 0 {
                out.push(if self.colon { b':' } else { b';' });
            }
            out.number(self.values[i]);
        }
        out.push(b'm');
    }
}

#[derive(Clone, Copy, Default)]
pub(super) struct Rendition {
    fields: [Parameter; 16],
}
impl Rendition {
    pub(super) fn advance(&mut self, first: &[u8], second: &[u8]) {
        let mut parser: Parser = Parser::new();
        parser.advance(self, first);
        parser.advance(self, second);
    }
    pub(super) fn prefix(&self) -> Sequence {
        let mut out = Sequence::default();
        out.push(27);
        out.push(b'[');
        out.push(b'0');
        out.push(b'm');
        for field in self.fields {
            field.write(&mut out);
        }
        out
    }
}
impl Perform for Rendition {
    fn csi_dispatch(&mut self, params: &Params, intermediates: &[u8], ignore: bool, action: char) {
        if ignore || !intermediates.is_empty() || action != 'm' {
            return;
        }
        let mut groups = params.iter();
        while let Some(group) = groups.next() {
            let n = group.first().copied().unwrap_or(0);
            let mut parameter = Parameter::group(group, group.len() > 1);
            let slot = match n {
                0 => {
                    *self = Self::default();
                    continue;
                }
                1 => 0,
                2 => 1,
                3 | 20 => 2,
                4 | 21 => 3,
                5 | 6 => 4,
                7 => 5,
                8 => 6,
                9 => 7,
                10..=19 => 8,
                22 => {
                    self.fields[0] = Parameter::default();
                    self.fields[1] = Parameter::default();
                    continue;
                }
                23 => {
                    self.fields[2] = Parameter::default();
                    continue;
                }
                24 => {
                    self.fields[3] = Parameter::default();
                    continue;
                }
                25 => {
                    self.fields[4] = Parameter::default();
                    continue;
                }
                27 => {
                    self.fields[5] = Parameter::default();
                    continue;
                }
                28 => {
                    self.fields[6] = Parameter::default();
                    continue;
                }
                29 => {
                    self.fields[7] = Parameter::default();
                    continue;
                }
                30..=37 | 90..=97 => 13,
                40..=47 | 100..=107 => 14,
                39 => {
                    self.fields[13] = Parameter::default();
                    continue;
                }
                49 => {
                    self.fields[14] = Parameter::default();
                    continue;
                }
                59 => {
                    self.fields[15] = Parameter::default();
                    continue;
                }
                38 | 48 | 58 => {
                    if group.len() == 1 {
                        let Some(mode) = groups.next().filter(|g| g.len() == 1).map(|g| g[0])
                        else {
                            return;
                        };
                        let count = match mode {
                            5 => 1,
                            2 => 3,
                            _ => continue,
                        };
                        let mut values = [n, mode, 0, 0, 0, 0];
                        for value in values.iter_mut().skip(2).take(count) {
                            let Some(next) = groups.next().filter(|g| g.len() == 1) else {
                                return;
                            };
                            *value = next[0];
                        }
                        parameter = Parameter::group(&values[..count + 2], false);
                    }
                    match n {
                        38 => 13,
                        48 => 14,
                        _ => 15,
                    }
                }
                51 | 52 => 9,
                53 => 10,
                60..=64 => 11,
                73 | 74 => 12,
                54 => {
                    self.fields[9] = Parameter::default();
                    continue;
                }
                55 => {
                    self.fields[10] = Parameter::default();
                    continue;
                }
                65 => {
                    self.fields[11] = Parameter::default();
                    continue;
                }
                75 => {
                    self.fields[12] = Parameter::default();
                    continue;
                }
                _ => continue,
            };
            self.fields[slot] = parameter;
        }
    }
}

pub(super) fn safe_cut(first: &[u8], second: &[u8], mut cut: usize) -> usize {
    let total = first.len() + second.len();
    let at = |i: usize| {
        if i < first.len() {
            first[i]
        } else {
            second[i - first.len()]
        }
    };
    let mut i = 0;
    while i < cut {
        if at(i) == 27 && i + 1 < total && at(i + 1) == b'[' {
            let mut end = i + 2;
            while end < total && end - i < SGR_BYTES && at(end) != b'm' {
                end += 1;
            }
            if end < total && at(end) == b'm' {
                i = end + 1;
                cut = cut.max(i);
                continue;
            }
        }
        i += 1;
    }
    cut
}

