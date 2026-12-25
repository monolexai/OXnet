use crate::{err, host_process::Watch, Result};
use serde_json::Value;
use ox_native::UnixStream;
use std::{
    collections::VecDeque,
    io::{Read, Write},
    path::{Path, PathBuf},
    time::Duration,
};
#[derive(Debug)]
pub struct Refusal(pub String);
impl std::fmt::Display for Refusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "host refused: {}", self.0)
    }
}
impl std::error::Error for Refusal {}
pub fn refusal<'a>(error: &'a (dyn std::error::Error + Send + Sync + 'static)) -> Option<&'a str> {
    error.downcast_ref::<Refusal>().map(|e| e.0.as_str())
}
#[derive(Debug)]
pub struct Lost(String);
impl std::fmt::Display for Lost {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "the connection to OX's service broke: {}", self.0)
    }
}
impl std::error::Error for Lost {}
fn broken(reason: impl std::fmt::Display) -> Box<dyn std::error::Error + Send + Sync> {
    Box::new(Lost(reason.to_string()))
}
pub fn lost(error: &(dyn std::error::Error + Send + Sync + 'static)) -> bool {
    error.is::<Lost>()
}
pub const LIMIT: usize = ox_host_wire::DEFAULT_MAX_FRAME_BYTES;
const READ_TIMEOUT: Duration = Duration::from_millis(80);
fn observation(command: &Value) -> bool {
    matches!(command["type"].as_str(), Some("hello" | "session_list" | "get_resident" | "get_resident_export"))
}
pub(crate) fn encode_request(id:String,command:ox_host_wire::host::Command)->Result<String> {
    ox_host_wire::serialize_json_line(&ox_host_wire::host::Request {
        version:ox_host_wire::host::VERSION,id,command,
    }).map_err(|e|err(format!("request cannot serialize: {e}")))
}
const RELEASED: &str = "OX's service is not running. Nothing was sent";
const CLOSED: &str = "the host closed it";
pub struct Wire {
    socket: Option<(UnixStream, PathBuf)>,
    buffer: Vec<u8>,
    lines: VecDeque<Value>,
    serial: u64,
}
impl Wire {
    pub(crate) fn endpoint(&self) -> Result<PathBuf> {
        self.socket.as_ref().map(|(_, path)| path.clone()).ok_or_else(|| err(RELEASED))
    }
    pub(crate) fn released() -> Self {
        Self {
            socket: None,
            buffer: Vec::new(),
            lines: VecDeque::new(),
            serial: 0,
        }
    }
    pub(crate) fn handle(&self) -> Result<UnixStream> {
        Ok(self.connected()?.try_clone()?)
    }
    fn connected(&self) -> Result<&UnixStream> {
        self.socket.as_ref().map(|(socket, _)| socket).ok_or_else(|| err(RELEASED))
    }
    fn connected_mut(&mut self) -> Result<&mut UnixStream> {
        self.socket.as_mut().map(|(socket, _)| socket).ok_or_else(|| err(RELEASED))
    }
    pub fn connect(path: &Path) -> Result<Self> {
        let socket = UnixStream::connect(path).map_err(broken)?;
        socket.set_read_timeout(Some(READ_TIMEOUT))?;
        socket.set_write_timeout(Some(Duration::from_secs(5)))?;
        Ok(Self {
            socket: Some((socket, std::path::absolute(path)?)),
            buffer: Vec::new(),
            lines: VecDeque::new(),
            serial: 0,
        })
    }
    fn read(&mut self) -> Result<Option<Value>> {
        if let Some(v) = self.lines.pop_front() {
            return Ok(Some(v));
        }
        let mut chunk = [0u8; 65536];
        match self.connected_mut()?.read(&mut chunk) {
            Ok(0) => return Err(broken(CLOSED)),
            Ok(n) => {
                let mut start = 0;
                for end in memchr::memchr_iter(b'\n', &chunk[..n]) {
                    let part = &chunk[start..end];
                    let value = if self.buffer.is_empty() {
                        serde_json::from_slice(part)?
                    } else {
                        self.buffer.extend_from_slice(part);
                        let value = serde_json::from_slice(&self.buffer)?;
                        self.buffer.clear();
                        value
                    };
                    self.lines.push_back(value);
                    start = end + 1;
                }
                self.buffer.extend_from_slice(&chunk[start..n]);
            }
            Err(e)
                if matches!(
                    e.kind(),
                    std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                ) =>
            {
                return Ok(None)
            }
            Err(e) => return Err(broken(e)),
        }
        Ok(self.lines.pop_front())
    }
    pub fn listen(&mut self) -> Result<Option<Value>> {
        self.read()
    }
    pub fn call(&mut self, command: Value) -> Result<Value> {
        if !observation(&command) {
            return self.call_once(command, &mut None);
        }
        let mut watch = if command["type"] == "hello" { Watch::new(self.connected()?) } else { None };
        let mut pause = Duration::from_millis(2);
        loop {
            match self.call_once(command.clone(), &mut watch) {
                Err(error) if refusal(error.as_ref()) == Some("busy") => {
                    std::thread::sleep(pause);
                    pause = (pause * 2).min(Duration::from_millis(50));
                }
                result => return result,
            }
        }
    }
    fn call_once(&mut self, command: Value, watch: &mut Option<Watch>) -> Result<Value> {
        self.serial = self
            .serial
            .checked_add(1)
            .ok_or_else(|| err("request ID overflow"))?;
        let id = format!("client-{}", self.serial);
        let command: ox_host_wire::host::Command = serde_json::from_value(command)?;
        let raw = encode_request(id.clone(),command)?;
        let mut pending = raw.as_bytes();
        while !pending.is_empty() {
            match self.connected_mut()?.write(pending) {
                Ok(0) => return Err(broken(CLOSED)),
                Ok(sent) => pending = &pending[sent..],
                Err(e) if matches!(e.kind(), std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut) => {}
                Err(e) => return Err(broken(e)),
            }
        }
        loop {
            let Some(mut value) = self.read()? else {
                if let Some(watch) = watch {
                    watch.silent()?;
                }
                continue;
            };
            if value.get("id").is_some() {
                if value["id"] != id && !value["id"].is_null() {
                    continue;
                }
                return if value["ok"] == true {
                    Ok(value["result"].take())
                } else {
                    let code = value["error"]
                        .as_str()
                        .ok_or_else(|| err("malformed host refusal"))?;
                    Err(Box::new(Refusal(code.into())))
                };
            }
        }
    }
}

