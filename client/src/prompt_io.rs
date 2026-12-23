use std::{
    io::{self, Read, Write},
    os::{fd::AsRawFd, unix::net::UnixStream},
    time::{Duration, Instant},
};

trait TimedWrite: Write {
    fn write_timeout(&self, timeout: Option<Duration>) -> io::Result<()>;
}

impl TimedWrite for UnixStream {
    fn write_timeout(&self, timeout: Option<Duration>) -> io::Result<()> {
        self.set_write_timeout(timeout)
    }
}

fn remaining(deadline: Instant) -> io::Result<Duration> {
    deadline
        .checked_duration_since(Instant::now())
        .filter(|remaining| !remaining.is_zero())
        .map(|remaining| remaining.max(Duration::from_micros(1)))
        .ok_or_else(|| io::Error::new(io::ErrorKind::TimedOut, "prompt transport deadline expired"))
}

pub(crate) struct DeadlineReader<'a> {
    pub(crate) stream: &'a UnixStream,
    pub(crate) deadline: Instant,
}

impl Read for DeadlineReader<'_> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        loop {
            let timeout = remaining(self.deadline)?;
            match self.stream.set_read_timeout(Some(timeout)) {
                Ok(()) => return self.stream.read(buf),
                #[cfg(target_os = "macos")]
                Err(error) if error.raw_os_error() == Some(libc::EINVAL) => {
                    let n = unsafe { libc::recv(self.stream.as_raw_fd(), buf.as_mut_ptr().cast(),
                        buf.len(), libc::MSG_DONTWAIT) };
                    if n >= 0 { return Ok(n as usize); }
                    let error = io::Error::last_os_error();
                    if error.kind() != io::ErrorKind::WouldBlock { return Err(error); }
                    std::thread::sleep(Duration::from_millis(1));
                }
                Err(error) => return Err(error),
            }
        }
    }
}

pub(crate) fn read_line_until(
    stream: &mut UnixStream,
    deadline: Instant,
) -> io::Result<Vec<u8>> {
    let mut reader = DeadlineReader { stream, deadline };
    let mut line = Vec::new();
    let mut byte = [0u8; 1];
    loop {
        match reader.read(&mut byte) {
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(error),
            Ok(0) => return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "prompt frame ended before newline")),
            Ok(_) => {
                remaining(deadline)?;
                if byte[0] == b'\n' {
                    return Ok(line);
                }
                line.push(byte[0]);
                if take_ready(reader.stream, &mut line)? {
                    return Ok(line);
                }
            }
        }
    }
}

pub(crate) fn take_ready(mut stream: &UnixStream, line: &mut Vec<u8>) -> io::Result<bool> {
    let mut part = [0u8; 65536];
    let ready = unsafe { libc::recv(stream.as_raw_fd(), part.as_mut_ptr().cast(), part.len(),
        libc::MSG_PEEK | libc::MSG_DONTWAIT) };
    let Ok(ready) = usize::try_from(ready) else { return Ok(false) };
    let end = part[..ready].iter().position(|byte| *byte == b'\n');
    let part = &mut part[..end.map_or(ready, |end| end + 1)];
    stream.read_exact(part)?;
    line.extend_from_slice(&part[..end.unwrap_or(ready)]);
    Ok(end.is_some())
}

pub(crate) fn write_all_until(
    stream: &mut UnixStream,
    bytes: &[u8],
    deadline: Instant,
) -> io::Result<()> {
    write_all_to(stream, bytes, deadline)
}

fn write_all_to(
    stream: &mut impl TimedWrite,
    mut bytes: &[u8],
    deadline: Instant,
) -> io::Result<()> {
    while !bytes.is_empty() {
        stream.write_timeout(Some(remaining(deadline)?))?;
        match stream.write(bytes) {
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(error),
            Ok(0) => return Err(io::Error::new(io::ErrorKind::WriteZero, "failed to write prompt frame")),
            Ok(written) => {
                remaining(deadline)?;
                bytes = &bytes[written..];
            }
        }
    }
    remaining(deadline).map(|_| ())
}

