use std::io::{self, Read};
use std::path::PathBuf;

const MAX_MAP_BYTES: usize = 8 * 1024 * 1024;
const MAX_MAP_LINE_BYTES: usize = 64 * 1024;
const MAX_STAT_BYTES: usize = 64 * 1024;

#[derive(Clone, PartialEq, Eq)]
pub(super) struct Identity {
    pub path: PathBuf,
    pub device_major: u64,
    pub device_minor: u64,
    pub inode: u64,
}

fn invalid(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

fn read_bounded(reader: impl Read, limit: usize) -> io::Result<Vec<u8>> {
    let mut bytes = Vec::with_capacity(limit.min(4096));
    reader.take(limit as u64 + 1).read_to_end(&mut bytes)?;
    if bytes.len() > limit {
        return Err(invalid("native process observation exceeds byte bound"));
    }
    Ok(bytes)
}

#[cfg(target_os = "linux")]
struct Process {
    directory: std::fs::File,
    pid: u32,
}

#[cfg(target_os = "linux")]
impl Process {
    fn open(pid: u32) -> io::Result<Self> {
        use std::os::unix::fs::OpenOptionsExt;
        if pid == 0 {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "invalid PID"));
        }
        let directory = std::fs::OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_DIRECTORY | libc::O_CLOEXEC)
            .open(format!("/proc/{pid}"))?;
        Ok(Self { directory, pid })
    }

    fn read(&self, name: &std::ffi::CStr, limit: usize) -> io::Result<Vec<u8>> {
        use std::os::fd::{AsRawFd, FromRawFd};
        let fd = unsafe {
            libc::openat(
                self.directory.as_raw_fd(),
                name.as_ptr(),
                libc::O_RDONLY | libc::O_CLOEXEC,
            )
        };
        if fd < 0 {
            return Err(io::Error::last_os_error());
        }
        read_bounded(unsafe { std::fs::File::from_raw_fd(fd) }, limit)
    }

    fn start_ticks(&self) -> io::Result<u64> {
        let stat = self.read(c"stat", MAX_STAT_BYTES)?;
        parse_start_ticks(&stat, self.pid)
    }
}

#[cfg(target_os = "linux")]
pub(super) fn mapped(pid: u32, start_ticks:u64, expected: &[Identity]) -> io::Result<bool> {
    use sha2::{Digest, Sha256};
    thread_local! {
        static LAST_MATCH: std::cell::RefCell<Option<([u8;32], Vec<Identity>)>> = const { std::cell::RefCell::new(None) };
    }
    validate_expected(expected)?;
    let process = Process::open(pid)?;
    let raw = process.read(c"maps", MAX_MAP_BYTES)?;
    let digest: [u8; 32] = Sha256::digest(&raw).into();
    let unchanged = LAST_MATCH.with(|slot| slot.borrow().as_ref().is_some_and(|(prior, files)| *prior == digest && files == expected));
    let matches = unchanged || maps_match(&raw, expected)?;
    if process.start_ticks()? != start_ticks {
        return Err(invalid(
            "native process generation changed during observation",
        ));
    }
    if matches && !unchanged {
        LAST_MATCH.with(|slot| *slot.borrow_mut() = Some((digest, expected.to_vec())));
    }
    Ok(matches)
}

#[cfg(target_os = "linux")]
pub(super) fn process_start_ticks(pid: u32) -> io::Result<u64> {
    Process::open(pid)?.start_ticks()
}

#[cfg(not(target_os = "linux"))]
pub(super) fn process_start_ticks(_pid: u32) -> io::Result<u64> {
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "Linux proc observation unavailable",
    ))
}

#[cfg(target_os = "linux")]
pub(super) fn boot_id() -> io::Result<String> {
    let raw = read_bounded(std::fs::File::open("/proc/sys/kernel/random/boot_id")?, 37)?;
    parse_boot_id(&raw)
}

#[cfg(not(target_os = "linux"))]
pub(super) fn boot_id() -> io::Result<String> {
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "Linux boot observation unavailable",
    ))
}

fn unambiguous_path(path: &[u8]) -> bool {
    path.starts_with(b"/")
        && !path
            .iter()
            .any(|byte| matches!(byte, b'\\' | b'\n' | b'\r' | 0))
        && !path.ends_with(b" (deleted)")
}

fn validate_expected(expected: &[Identity]) -> io::Result<()> {
    if expected.is_empty() {
        return Err(invalid("native mapping identity set is empty or oversized"));
    }
    for identity in expected {
        let path = identity
            .path
            .to_str()
            .ok_or_else(|| invalid("mapping identity path is not UTF-8"))?;
        if path.len() > MAX_MAP_LINE_BYTES
            || !unambiguous_path(path.as_bytes())
            || identity.inode == 0
            || identity.device_major > u64::from(u32::MAX)
            || identity.device_minor > u64::from(u32::MAX)
        {
            return Err(invalid("mapping identity is invalid or ambiguous"));
        }
    }
    Ok(())
}

struct Mapping<'a> {
    device_major: u64,
    device_minor: u64,
    inode: u64,
    path: &'a [u8],
}

fn number(raw: &[u8], radix: u32) -> io::Result<u64> {
    if raw.is_empty()
        || !raw.iter().all(|byte| match radix {
            10 => byte.is_ascii_digit(),
            16 => byte.is_ascii_hexdigit(),
            _ => false,
        })
    {
        return Err(invalid("malformed native process numeric field"));
    }
    let value = std::str::from_utf8(raw).map_err(|_| invalid("invalid numeric bytes"))?;
    u64::from_str_radix(value, radix).map_err(|_| invalid("native process numeric field overflows"))
}

fn pair(raw: &[u8], separator: u8, radix: u32) -> io::Result<(u64, u64)> {
    let split = raw
        .iter()
        .position(|byte| *byte == separator)
        .ok_or_else(|| invalid("missing native process field separator"))?;
    Ok((
        number(&raw[..split], radix)?,
        number(&raw[split + 1..], radix)?,
    ))
}

fn parse_mapping(line: &[u8]) -> io::Result<Mapping<'_>> {
    if line.is_empty() || line.len() > MAX_MAP_LINE_BYTES || line.contains(&0) {
        return Err(invalid(
            "native mapping line is empty, oversized, or contains NUL",
        ));
    }
    let mut position = 0;
    let mut fields: [&[u8]; 5] = [&[]; 5];
    for (index, field) in fields.iter_mut().enumerate() {
        if index != 0 {
            while line.get(position) == Some(&b' ') {
                position += 1;
            }
        }
        let start = position;
        while line.get(position).is_some_and(|byte| *byte != b' ') {
            position += 1;
        }
        if position == start {
            return Err(invalid("missing native mapping fixed field"));
        }
        *field = &line[start..position];
    }
    let (start, end) = pair(fields[0], b'-', 16)?;
    if start >= end {
        return Err(invalid("invalid native mapping address range"));
    }
    let permissions = fields[1];
    if permissions.len() != 4
        || !matches!(permissions[0], b'r' | b'-')
        || !matches!(permissions[1], b'w' | b'-')
        || !matches!(permissions[2], b'x' | b'-')
        || !matches!(permissions[3], b'p' | b's')
    {
        return Err(invalid("invalid native mapping permissions"));
    }
    number(fields[2], 16)?;
    let (device_major, device_minor) = pair(fields[3], b':', 16)?;
    if device_major > u64::from(u32::MAX) || device_minor > u64::from(u32::MAX) {
        return Err(invalid("native mapping device field overflows"));
    }
    let inode = number(fields[4], 10)?;
    while line.get(position) == Some(&b' ') {
        position += 1;
    }
    Ok(Mapping {
        device_major,
        device_minor,
        inode,
        path: &line[position..],
    })
}

fn maps_match(raw: &[u8], expected: &[Identity]) -> io::Result<bool> {
    if raw.is_empty() || raw.len() > MAX_MAP_BYTES || !raw.ends_with(b"\n") {
        return Err(invalid(
            "native maps observation is empty, oversized, or truncated",
        ));
    }
    let mut found = vec![false; expected.len()];
    for line in raw[..raw.len() - 1].split(|byte| *byte == b'\n') {
        let mapping = parse_mapping(line)?;
        if let Some(base) = mapping.path.strip_suffix(b" (deleted)") {
            if expected
                .iter()
                .any(|identity| Some(base) == identity.path.to_str().map(str::as_bytes))
            {
                return Ok(false);
            }
        }
        if !unambiguous_path(mapping.path) {
            continue;
        }
        for (found, identity) in found.iter_mut().zip(expected) {
            if mapping.device_major == identity.device_major
                && mapping.device_minor == identity.device_minor
                && mapping.inode == identity.inode
                && Some(mapping.path) == identity.path.to_str().map(str::as_bytes)
            {
                *found = true;
            }
        }
    }
    Ok(found.into_iter().all(|found| found))
}

fn parse_start_ticks(raw: &[u8], expected_pid: u32) -> io::Result<u64> {
    if raw.is_empty() || raw.len() > MAX_STAT_BYTES || !raw.ends_with(b"\n") || raw.contains(&0) {
        return Err(invalid(
            "native process stat is empty, oversized, or truncated",
        ));
    }
    let raw = &raw[..raw.len() - 1];
    let first_space = raw
        .iter()
        .position(|byte| *byte == b' ')
        .ok_or_else(|| invalid("missing native process PID"))?;
    if number(&raw[..first_space], 10)? != u64::from(expected_pid)
        || raw.get(first_space + 1) != Some(&b'(')
    {
        return Err(invalid("native process PID does not match"));
    }
    let end_comm = raw
        .iter()
        .rposition(|byte| *byte == b')')
        .ok_or_else(|| invalid("missing native process command terminator"))?;
    if end_comm <= first_space + 1 || raw.get(end_comm + 1) != Some(&b' ') {
        return Err(invalid("invalid native process command framing"));
    }
    let fields = raw[end_comm + 2..]
        .split(|byte| *byte == b' ')
        .collect::<Vec<_>>();
    if fields.len() < 50 || fields.iter().any(|field| field.is_empty()) {
        return Err(invalid("native process stat fixed fields are truncated"));
    }
    if matches!(fields[0], b"Z" | b"X" | b"x") {
        return Err(io::Error::new(
            io::ErrorKind::NotFound,
            "native process is no longer live",
        ));
    }
    if !matches!(
        fields[0],
        b"R" | b"S" | b"D" | b"T" | b"t" | b"K" | b"W" | b"P" | b"I"
    ) {
        return Err(invalid("invalid native process state"));
    }
    for field in &fields[1..] {
        let digits = field.strip_prefix(b"-").unwrap_or(field);
        if digits.is_empty() || !digits.iter().all(u8::is_ascii_digit) {
            return Err(invalid("malformed native process stat numeric field"));
        }
    }
    number(fields[19], 10)
}

fn parse_boot_id(raw: &[u8]) -> io::Result<String> {
    if raw.len() != 37 || raw[36] != b'\n' {
        return Err(invalid("native boot ID framing is invalid"));
    }
    for (index, byte) in raw[..36].iter().enumerate() {
        let valid = if matches!(index, 8 | 13 | 18 | 23) {
            *byte == b'-'
        } else {
            byte.is_ascii_digit() || matches!(byte, b'a'..=b'f')
        };
        if !valid {
            return Err(invalid("native boot ID is not a canonical UUID"));
        }
    }
    String::from_utf8(raw[..36].to_vec()).map_err(|_| invalid("invalid boot ID bytes"))
}

