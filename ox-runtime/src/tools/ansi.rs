pub fn strip_ansi(value: &str) -> String {
    if !value.contains('\u{001B}') && !value.contains('\u{009B}') {
        return value.to_string();
    }
    let bytes = value.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if let Some(n) = match_osc(bytes, i).or_else(|| match_csi(bytes, i)) {
            i += n;
            continue;
        }
        let width = utf8_width(bytes[i]);
        let end = (i + width).min(bytes.len());
        out.extend_from_slice(&bytes[i..end]);
        i = end;
    }
    String::from_utf8_lossy(&out).into_owned()
}

pub(super) fn strip_ansi_to<E>(value:&str,mut write:impl FnMut(&[u8])->Result<(),E>)->Result<(),E> {
    if !value.contains('\u{001B}') && !value.contains('\u{009B}') {return write(value.as_bytes());}
    let bytes=value.as_bytes();let mut i=0;
    while i<bytes.len() {
        if let Some(n)=match_osc(bytes,i).or_else(||match_csi(bytes,i)) {i+=n;continue;}
        let end=(i+utf8_width(bytes[i])).min(bytes.len());
        write(&bytes[i..end])?;i=end;
    }
    Ok(())
}

pub fn sanitize_binary_output(s: &str) -> String {
    s.chars()
        .filter(|&c| {
            let code = c as u32;
            if code == 0x09 || code == 0x0a || code == 0x0d {
                return true;
            }
            if code <= 0x1f {
                return false;
            }
            if (0xfff9..=0xfffb).contains(&code) {
                return false;
            }
            true
        })
        .collect()
}

pub fn clean_shell_output(s: &str) -> String {
    sanitize_binary_output(&strip_ansi(s)).replace('\r', "")
}

fn match_osc(bytes: &[u8], i: usize) -> Option<usize> {
    if i + 1 >= bytes.len() || bytes[i] != 0x1b || bytes[i + 1] != b']' {
        return None;
    }
    let mut j = i + 2;
    while j < bytes.len() {
        if bytes[j] == 0x07 || bytes[j] == 0x9c {
            return Some(j + 1 - i);
        }
        if bytes[j] == 0x1b && j + 1 < bytes.len() && bytes[j + 1] == b'\\' {
            return Some(j + 2 - i);
        }
        j += 1;
    }
    None
}

fn is_csi_intro(b: u8) -> bool {
    b == 0x1b || b == 0x9b
}

fn is_csi_intermediate(b: u8) -> bool {
    matches!(b, b'[' | b']' | b'(' | b')' | b'#' | b';' | b'?')
}

fn is_csi_final(b: u8) -> bool {
    b.is_ascii_digit()
        || (b'A'..=b'P').contains(&b)
        || (b'R'..=b'T').contains(&b)
        || b == b'Z'
        || b == b'c'
        || (b'f'..=b'n').contains(&b)
        || (b'q'..=b'u').contains(&b)
        || b == b'y'
        || matches!(b, b'=' | b'>' | b'<' | b'~')
}

fn match_csi(bytes: &[u8], i: usize) -> Option<usize> {
    if i >= bytes.len() || !is_csi_intro(bytes[i]) {
        return None;
    }
    let mut j = i + 1;
    while j < bytes.len() && is_csi_intermediate(bytes[j]) {
        j += 1;
    }
    if j < bytes.len() && bytes[j].is_ascii_digit() {
        let start = j;
        while j < bytes.len() && bytes[j].is_ascii_digit() && j - start < 4 {
            j += 1;
        }
        loop {
            if j >= bytes.len() || (bytes[j] != b';' && bytes[j] != b':') {
                break;
            }
            j += 1;
            let pstart = j;
            while j < bytes.len() && bytes[j].is_ascii_digit() && j - pstart < 4 {
                j += 1;
            }
        }
    }
    if j < bytes.len() && is_csi_final(bytes[j]) {
        Some(j + 1 - i)
    } else {
        None
    }
}

fn utf8_width(b: u8) -> usize {
    if b < 0x80 {
        1
    } else if b < 0xe0 {
        2
    } else if b < 0xf0 {
        3
    } else {
        4
    }
}

