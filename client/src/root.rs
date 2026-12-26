use crate::{err, local, prompt_io::{read_line_until,take_ready,write_all_until}, Client, Event, Result, Sink};
#[path = "root_scoped.rs"]
mod scoped;
use ox_wire::ui::{OutboundSignal, SignalField};
use serde_json::{json, Value};
use ox_native::{OpenOptionsExt, RootListener, RootStream};
#[cfg(unix)]
use std::os::unix::io::AsRawFd;
use std::{
    io::{Read, Write},
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicBool, AtomicU8, Ordering},
        mpsc, Arc,
    },
    thread,
    time::{Duration, Instant},
};
fn observer_refusal_line() -> Result<Vec<u8>> {
    let line = OutboundSignal::ResponseRefusal {
        id: SignalField::Absent,
        command: SignalField::Absent,
        error: "observer".to_owned(),
    }
    .to_json_line()?;
    Ok(line.into_bytes())
}
const HANDSHAKE: Duration = Duration::from_secs(5);
const PACKET: Duration = Duration::from_secs(5);
pub fn requested(value: Option<&std::ffi::OsStr>) -> bool {
    value.is_some_and(|value| !value.is_empty())
}
pub fn adopt_or_serve(client: Client) -> Result<()> {
    let paths = crate::root_paths::Locations::configured(&local::root()?)?;
    if paths.relocated() { return scoped::adopt_or_serve(&paths, client); }
    let older = paths.older_socket(&client.session);
    adopt_or_serve_in(paths.directory(), older.as_deref(), client)
}
fn sweep_departed(dir: &Path) {
    let Ok(entries) = std::fs::read_dir(dir) else { return; };
    for entry in entries.flatten() {
        let path = entry.path();
        if path.extension().and_then(|ext| ext.to_str()) != Some("sock") {
            continue;
        }
        let Ok(Some(_lock)) = claim(&path) else {
            continue;
        };
        if ox_native::connect_root(&path).is_err() {
            let _ = std::fs::remove_file(&path);
        }
    }
}

fn adopt_or_serve_in(dir: &Path, older: Option<&Path>, client: Client) -> Result<()> {
    local::private_dir(dir)?;
    sweep_departed(dir);
    let path = crate::root_paths::legacy_path(dir, &client.session);
    adopt_or_serve_at(&path, older, client)
}
fn adopt_or_serve_at(path: &Path, older: Option<&Path>, mut client: Client) -> Result<()> {
    if let Some(door) = adopted(path, &mut client)? {
        return say_line(&door);
    }
    if let Some(claim) = claim(path)? {
        return serve_claimed(claim, path, client);
    }
    let deadline = Instant::now() + CLAIMED;
    loop {
        thread::sleep(Duration::from_millis(50));
        if let Some(door) = adopted(path, &mut client)? {
            return say_line(&door);
        }
        if let Some(older) = older {
            if let Some(door) = adopted(older, &mut client)? {
                return say_line(&door);
            }
        }
        if Instant::now() >= deadline {
            return Err(err(format!(
                "a root holds this session and did not answer: {}; nothing was started",
                path.display()
            )));
        }
    }
}
const CLAIMED: Duration = Duration::from_secs(2);
fn claim(socket: &Path) -> Result<Option<std::fs::File>> {
    let lock = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .mode(0o600)
        .open(socket.with_extension("lock"))?;
    match lock.try_lock() {
        Ok(()) => Ok(Some(lock)),
        Err(std::fs::TryLockError::WouldBlock) => Ok(None),
        Err(std::fs::TryLockError::Error(error)) => Err(error.into()),
    }
}
fn adopted(path: &Path, client: &mut Client) -> Result<Option<Value>> {
    let Some(door) = living(path, &client.session)? else {
        return Ok(None);
    };
    let _ = client.detach();
    Ok(Some(door))
}
pub fn serve(client: Client) -> Result<()> {
    let paths = crate::root_paths::Locations::configured(&local::root()?)?;
    if paths.relocated() { return scoped::serve(&paths, client); }
    local::private_dir(paths.directory())?;
    serve_in(paths.directory(), client)
}
fn serve_in(dir: &Path, client: Client) -> Result<()> {
    sweep_departed(dir);
    let path = crate::root_paths::legacy_path(dir, &client.session);
    serve_at(&path, client)
}
fn serve_at(path: &Path, client: Client) -> Result<()> {
    let Some(claim) = claim(path)? else {
        return Err(err(format!(
            "a root is already serving this session: {}",
            path.display()
        )));
    };
    serve_claimed(claim, path, client)
}
fn serve_claimed(claim: std::fs::File, path: &Path, client: Client) -> Result<()> {
    let listener = bind(path)?;
    let _ = announce(path, &client.session, &client.cwd);
    detach_from_terminal()?;
    serve_on(listener, path, client, &claim)
}
pub(crate) fn living(path: &Path, session: &str) -> Result<Option<Value>> {
    if std::fs::symlink_metadata(path).is_err() {
        return Ok(None);
    }
    let Ok(mut stream) = ox_native::connect_root(path) else {
        return Ok(None);
    };
    stream.set_read_timeout(Some(HANDSHAKE))?;
    stream.set_write_timeout(Some(PACKET))?;
    let Some(raw) = read_line(&mut stream) else {
        return Ok(None);
    };
    let hello: Value = serde_json::from_slice(&raw)
        .map_err(|e| err(format!("the root at {} answered {e}", path.display())))?;
    let _ = say(&mut stream, &json!({"type":"probe"}));
    let (Some(id), Some(cwd)) = (
        hello["session"]["id"].as_str(),
        hello["session"]["cwd"].as_str(),
    ) else {
        return Err(err(format!(
            "the root at {} named no session; not adopted and not removed",
            path.display()
        )));
    };
    if id != session {
        return Err(err(format!(
            "the root at {} serves {id}, not {session}; not adopted and not removed",
            path.display()
        )));
    }
    Ok(Some(listening(path, id, cwd)))
}
fn serve_on(listener: RootListener, path: &Path, mut client: Client, claim: &std::fs::File) -> Result<()> {
    let occupied = Arc::new(AtomicBool::new(false));
    let activity = Arc::new(AtomicU8::new(crate::ACTIVITY_IDLE));
    let shown = Arc::new(AtomicU8::new(0));
    let (events, received) = mpsc::sync_channel(32);
    let events = Arc::new(events);
    let _ = client.stream_wake.set(Arc::downgrade(&events));
    let auth_available = client.auth_available();
    let native_info = client.info.clone();
    {
        let (session, cwd, occupied, activity, shown) = (
            client.session.clone(),
            client.cwd.clone(),
            Arc::clone(&occupied),
            Arc::clone(&activity),
            Arc::clone(&shown),
        );
        thread::spawn(move || accept(listener, session, cwd, occupied, activity, shown, (*events).clone(), auth_available, native_info));
    }
    let mut sink = Sink::detached();
    let served = crate::pump(&mut client, &mut sink, &received, Some(&occupied), Some(&activity), Some((&shown, claim)));
    let _ = client.detach();
    let _ = std::fs::remove_file(path);
    served
}
fn bind(path: &Path) -> Result<RootListener> {
    if std::fs::symlink_metadata(path).is_ok() {
        std::fs::remove_file(path)?;
    }
    let listener = ox_native::bind_root(path)?;
    ox_native::set_mode(path, 0o600)?;
    Ok(listener)
}
fn listening(path: &Path, session: &str, cwd: &str) -> Value {
    OutboundSignal::Listening {
        cwd: cwd.to_owned(),
        session_file: String::new(),
        session_id: session.to_owned(),
        socket: path.to_string_lossy().into_owned(),
    }
    .to_value()
}
fn say_line(value: &Value) -> Result<()> {
    let mut out = std::io::stdout().lock();
    write_line(&mut out, value)?;
    Ok(())
}
fn write_line(out: &mut impl Write, value: &Value) -> Result<()> {
    writeln!(out, "{value}")?;
    out.flush()?;
    Ok(())
}
fn announce(path: &Path, session: &str, cwd: &Path) -> Result<()> {
    say_line(&listening(path, session, &cwd.to_string_lossy()))
}
#[cfg(windows)]
fn detach_from_terminal() -> Result<()> {
    ox_native::leave_console();
    Ok(())
}
#[cfg(unix)]
fn detach_from_terminal() -> Result<()> {
    unsafe {
        libc::signal(libc::SIGHUP, libc::SIG_IGN);
        libc::signal(libc::SIGPIPE, libc::SIG_IGN);
        libc::setsid();
    }
    let null = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open("/dev/null")?;
    for fd in [libc::STDIN_FILENO, libc::STDOUT_FILENO, libc::STDERR_FILENO] {
        if unsafe { libc::dup2(null.as_raw_fd(), fd) } < 0 {
            return Err(std::io::Error::last_os_error().into());
        }
    }
    Ok(())
}
fn accept(
    listener: RootListener,
    session: String,
    cwd: PathBuf,
    occupied: Arc<AtomicBool>,
    activity: Arc<AtomicU8>,
    shown: Arc<AtomicU8>,
    events: mpsc::SyncSender<Event>,
    auth_available: bool,
    native_info: Value,
) {
    let mut generation = 0;
    let mut observer = 0;
    let mut controller: Option<(i64, String)> = None;
    loop {
        let Ok((mut stream, _)) = listener.accept() else {
            return;
        };
        let held = occupied.load(Ordering::SeqCst);
        let Ok(mut profile) = crate::hello_with_features(&session, &cwd, held, auth_available, &native_info) else {
            return;
        };
        profile["activity"] = json!(crate::activity_word(activity.load(Ordering::Acquire)));
        if let Some((pid, start)) = controller.as_ref().filter(|_| held) {
            let view = match shown.load(Ordering::Acquire) { 1 => json!(true), 2 => json!(false), _ => Value::Null };
            profile["controller"] = json!({"peer": {"pid": pid, "startIdentity": start}, "shown": view});
        }
        let handshake_deadline=Instant::now()+HANDSHAKE;
        if say_until(&mut stream, &profile,handshake_deadline).is_err() {
            continue;
        }
        let Ok(value) = read_line_until(&mut stream,handshake_deadline)
            .and_then(|raw|serde_json::from_slice::<Value>(&raw).map_err(std::io::Error::other)) else {
            continue;
        };
        let Some(first)=value["type"].as_str().map(str::to_owned) else {continue;};
        if matches!(first.as_str(), "observe" | "attach") {
            if stream.set_read_timeout(None).is_err() || stream.set_write_timeout(Some(PACKET)).is_err() {
                continue;
            }
        }
        match first.as_str() {
            "auth_context" => {
                let response = auth_context_response(&value, &events, Instant::now()+HANDSHAKE);
                let _ = say_bounded(&mut stream, &response);
            }
            "send_prompt"=>{
                use ox_wire::prompt::{PromptAccessRequest,PromptReceipt,PromptStatus};
                let Ok(PromptAccessRequest::SendPrompt{prompt,mode})=serde_json::from_value(value) else {continue;};
                if prompt.validate(&session).is_err() {
                    let receipt=PromptReceipt::for_prompt(&prompt,PromptStatus::Rejected,Some("invalid_prompt"));
                    let _=say_bounded(&mut stream,&serde_json::to_value(receipt).unwrap());continue;
                }
                let events=events.clone();
                thread::spawn(move || {
                    let (reply,received)=mpsc::sync_channel(1);
                    let receipt=if events.send(Event::Prompt(prompt.clone(),mode,reply)).is_err() {
                        PromptReceipt::for_prompt(&prompt,PromptStatus::Rejected,Some("busy"))
                    } else {
                        received.recv_timeout(Duration::from_secs(30)).unwrap_or_else(|_|PromptReceipt::for_prompt(&prompt,PromptStatus::Unknown,Some("acceptance_unknown")))
                    };
                    let _=say_bounded(&mut stream,&serde_json::to_value(receipt).unwrap());
                });
            }
            "abort" | "set_model" | "set_thinking_level" | "extension_ui_response" | "get_state" | "get_available_models" => {
                let events = events.clone();
                let cmd = first.clone();
                thread::spawn(move || {
                    let (reply, received) = mpsc::sync_channel(1);
                    let response = if events.send(Event::DirectCommand(value.clone(), reply)).is_err() {
                        json!({"type":"response","id":value["id"],"command":cmd,"success":false,"error":"busy"})
                    } else {
                        match received.recv_timeout(Duration::from_secs(15)) {
                            Ok(Ok(data)) => json!({"type":"response","id":value["id"],"command":cmd,"success":true,"data":data}),
                            Ok(Err(error)) => json!({"type":"response","id":value["id"],"command":cmd,"success":false,"error":error.to_string()}),
                            Err(_) => json!({"type":"response","id":value["id"],"command":cmd,"success":false,"error":"timeout"}),
                        }
                    };
                    let _ = say_bounded(&mut stream, &response);
                });
            }
            "probe" => {}
            "observe" => {
                let Ok(reader) = stream.try_clone() else {
                    continue;
                };
                let (queue, packets) = mpsc::sync_channel(128);
                observer += 1;
                if events.send(Event::Observer(observer, queue.clone())).is_err() {
                    return;
                }
                thread::spawn(move || watch(stream, packets));
                let (management, id) = (events.clone(), observer);
                thread::spawn(move || {
                    refuse(reader, queue, management.clone());
                    let _ = management.send(Event::Unobserved(id));
                });
            }
            "attach" => {
                if held || occupied.load(Ordering::SeqCst) {
                    let busy = OutboundSignal::Busy {
                        session_id: session.clone(),
                    }
                    .to_value();
                    let _ = say_bounded(&mut stream, &busy);
                    continue;
                }
                let Ok(reader) = stream.try_clone() else {
                    continue;
                };
                if stream.set_write_timeout(Some(PACKET)).is_err() {
                    continue;
                }
                generation += 1;
                controller = peer(&stream);
                occupied.store(true, Ordering::SeqCst);
                if events.send(Event::Occupant(generation, stream, crate::Terminal::said(&value))).is_err() {
                    return;
                }
                let (lines, generation) = (events.clone(), generation);
                thread::spawn(move || crate::lines(Box::new(reader), generation, lines));
            }
            "shutdown" => {
                let _ = events.send(Event::Stop);
                return;
            }
            _ => {}
        }
    }
}

fn auth_context_response(request: &Value, events: &mpsc::SyncSender<Event>, deadline: Instant) -> Value {
    let id = request["id"].as_str().filter(|id| id.len() <= 128).map(str::to_owned);
    let result = (|| -> Result<Value> {
        let (reply, received) = mpsc::sync_channel(1);
        events.send(Event::AuthContext(request.clone(), reply))
            .map_err(|_| err("selected authentication context unavailable: root busy or closed"))?;
        let wait = deadline.checked_duration_since(Instant::now()).ok_or_else(|| err("authentication context timed out"))?;
        received.recv_timeout(wait).map_err(|_| err("authentication context timed out or owner closed"))?
    })();
    match result {
        Ok(data) => json!({"type":"response","command":"auth_context","id":id,"success":true,"data":data}),
        Err(error) => json!({"type":"response","command":"auth_context","id":id,"success":false,"error":error.to_string()}),
    }
}
fn say(stream: &mut RootStream, value: &Value) -> Result<()> {
    let mut line = serde_json::to_vec(value)?;
    line.push(b'\n');
    stream.write_all(&line)?;
    stream.flush()?;
    Ok(())
}
fn say_until(stream: &mut RootStream, value: &Value, deadline: Instant) -> Result<()> {
    let mut line = serde_json::to_vec(value)?;
    line.push(b'\n');
    write_all_until(stream,&line,deadline)?;
    Ok(())
}
fn say_bounded(stream: &mut RootStream, value: &Value) -> Result<()> {
    say_until(stream,value,Instant::now()+PACKET)
}
#[cfg(target_os = "macos")]
fn peer(stream: &RootStream) -> Option<(i64, String)> {
    let mut pid: libc::pid_t = 0;
    let mut size = std::mem::size_of::<libc::pid_t>() as libc::socklen_t;
    let read = unsafe {
        libc::getsockopt(stream.as_raw_fd(), 0, libc::LOCAL_PEERPID, (&mut pid as *mut libc::pid_t).cast(), &mut size)
    };
    let pid = u32::try_from(pid).ok().filter(|pid| read == 0 && *pid > 0)?;
    crate::process_identity::sample(pid).ok().map(|start| (i64::from(pid), start))
}
#[cfg(target_os = "linux")]
fn peer(stream: &RootStream) -> Option<(i64, String)> {
    let mut credentials = libc::ucred { pid: 0, uid: 0, gid: 0 };
    let mut length = std::mem::size_of::<libc::ucred>() as libc::socklen_t;
    let read = unsafe {
        libc::getsockopt(stream.as_raw_fd(), libc::SOL_SOCKET, libc::SO_PEERCRED, (&mut credentials as *mut libc::ucred).cast(), &mut length)
    };
    let pid = u32::try_from(credentials.pid).ok().filter(|pid| read == 0 && *pid > 0)?;
    crate::process_identity::sample(pid).ok().map(|start| (i64::from(pid), start))
}
#[cfg(windows)]
fn peer(stream: &RootStream) -> Option<(i64, String)> {
    let pid = ox_native::root_peer_pid(stream)?;
    crate::process_identity::sample(pid).ok().map(|start| (i64::from(pid), start))
}
#[cfg(not(any(target_os = "macos", target_os = "linux", windows)))]
fn peer(_: &RootStream) -> Option<(i64, String)> {
    None
}
fn read_line(stream: &mut RootStream) -> Option<Vec<u8>> {
    let mut line = Vec::new();
    let mut byte = [0u8; 1];
    loop {
        match stream.read(&mut byte) {
            Ok(0) | Err(_) => return None,
            Ok(_) => {}
        }
        if byte[0] == b'\n' {
            return Some(line);
        }
        line.push(byte[0]);
        if take_ready(stream, &mut line).ok()? {
            return Some(line);
        }
    }
}
fn watch(mut stream: RootStream, packets: mpsc::Receiver<Vec<u8>>) {
    for packet in packets {
        if stream.write_all(&packet).and_then(|()| stream.flush()).is_err() {
            break;
        }
    }
    let _ = stream.shutdown(std::net::Shutdown::Both);
}
fn refuse(mut stream: RootStream, queue: mpsc::SyncSender<Vec<u8>>, events:mpsc::SyncSender<Event>) {
    let Ok(refused) = observer_refusal_line() else {
        let _ = stream.shutdown(std::net::Shutdown::Both);
        return;
    };
    while let Some(raw) = read_line(&mut stream) {
        let asked = serde_json::from_slice::<Value>(&raw).ok();
        if let Some(value)=asked.as_ref().filter(|v| matches!(v["type"].as_str(), Some("get_state" | "get_available_models" | "set_model" | "set_thinking_level"))) {
            let cmd = value["type"].as_str().unwrap_or("").to_owned();
            let (reply,received)=mpsc::sync_channel(1);
            if events.send(Event::DirectCommand(value.clone(),reply)).is_err() {break;}
            let response=match received.recv_timeout(Duration::from_secs(15)) {
                Ok(Ok(data))=>json!({"type":"response","id":value["id"],"command":cmd,"success":true,"data":data}),
                Ok(Err(error))=>json!({"type":"response","id":value["id"],"command":cmd,"success":false,"error":error.to_string()}),
                Err(_)=>break,
            };
            let Ok(mut bytes)=serde_json::to_vec(&response) else {break;};bytes.push(b'\n');
            if queue.try_send(bytes).is_err() {break;}continue;
        }
        if let Some(value)=asked.as_ref().filter(|v|v["type"]=="get_admission") {
            let (reply,received)=mpsc::sync_channel(1);
            if events.send(Event::Admission(value.clone(),reply)).is_err() {break;}
            let response=match received.recv_timeout(Duration::from_secs(15)) {
                Ok(Ok(data))=>json!({"type":"response","id":value["id"],"command":"get_admission","success":true,"data":data}),
                Ok(Err(error))=>json!({"type":"response","id":value["id"],"command":"get_admission","success":false,"error":error.to_string()}),
                Err(_)=>break,
            };
            let Ok(mut bytes)=serde_json::to_vec(&response) else {break;};bytes.push(b'\n');
            if queue.try_send(bytes).is_err() {break;}continue;
        }
        if let Some(value)=asked.as_ref().filter(|v|v["type"]=="agent") {
            let response=if value["request"]["op"]=="management_observe" {
                let (reply,received)=mpsc::sync_channel(1);
                if events.send(Event::Management(value.clone(),reply)).is_err() {break;}
                match received.recv_timeout(Duration::from_secs(15)) {
                    Ok(Ok(data))=>json!({"type":"response","id":value["id"],"command":"agent","success":true,"data":data}),
                    Ok(Err(error))=>json!({"type":"response","id":value["id"],"command":"agent","success":false,"error":error.to_string()}),
                    Err(_)=>break,
                }
            }else {json!({"type":"response","id":value["id"],"command":"agent","success":false,"error":"observer cannot mutate"})};
            let Ok(mut bytes)=serde_json::to_vec(&response) else {break;};bytes.push(b'\n');
            if queue.try_send(bytes).is_err() {break;}continue;
        }
        if asked.is_some_and(|value| value["type"] == "shutdown")
            && queue.try_send(refused.clone()).is_err()
        {
            break;
        }
    }
    let _ = stream.shutdown(std::net::Shutdown::Both);
}

