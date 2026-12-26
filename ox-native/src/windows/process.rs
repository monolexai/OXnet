use std::{
    ffi::OsString,
    io,
    os::windows::{ffi::OsStringExt, io::{AsRawHandle, FromRawHandle, OwnedHandle}, process::CommandExt},
    path::PathBuf,
    process::{Child, Command, Stdio},
    sync::{atomic::{AtomicBool, Ordering}, OnceLock},
    time::Duration,
};
use windows_sys::w;
use windows_sys::Wdk::System::SystemInformation::{NtQuerySystemInformation, SystemProcessInformation};
use windows_sys::Wdk::System::Threading::{NtQueryInformationProcess, ProcessHandleInformation};
use windows_sys::Win32::{
    Foundation::{SetHandleInformation, ERROR_BROKEN_PIPE, FILETIME, HANDLE_FLAG_INHERIT, STATUS_INFO_LENGTH_MISMATCH, WAIT_TIMEOUT},
    Security::{TOKEN_DUPLICATE, TOKEN_QUERY},
    System::{
        Console::{FreeConsole, SetConsoleCtrlHandler},
        Environment::{CreateEnvironmentBlock, DestroyEnvironmentBlock},
        Pipes::PeekNamedPipe,
        Registry::{RegGetValueW, HKEY_LOCAL_MACHINE, RRF_RT_REG_SZ},
        Threading::{
            GetCurrentProcess, GetProcessTimes, OpenProcess, OpenProcessToken, QueryFullProcessImageNameW, TerminateProcess, WaitForSingleObject,
            CREATE_BREAKAWAY_FROM_JOB, CREATE_NEW_PROCESS_GROUP, CREATE_NO_WINDOW, PROCESS_QUERY_LIMITED_INFORMATION,
            PROCESS_SYNCHRONIZE, PROCESS_TERMINATE,
        },
        WindowsProgramming::QueryInterruptTimePrecise,
    },
};

fn open(pid: u32, access: u32) -> io::Result<OwnedHandle> {
    let raw = unsafe { OpenProcess(access, 0, pid) };
    if raw.is_null() {
        return Err(io::Error::last_os_error());
    }
    Ok(unsafe { OwnedHandle::from_raw_handle(raw) })
}

pub fn new_terminal() -> Option<std::collections::BTreeMap<String, String>> {
    let (mut token, mut block) = (std::ptr::null_mut(), std::ptr::null_mut());
    if unsafe { OpenProcessToken(GetCurrentProcess(), TOKEN_QUERY | TOKEN_DUPLICATE, &mut token) } == 0 {
        return None;
    }
    let token = unsafe { OwnedHandle::from_raw_handle(token) };
    if unsafe { CreateEnvironmentBlock(&mut block, token.as_raw_handle(), 0) } == 0 {
        return None;
    }
    let mut found = std::collections::BTreeMap::new();
    let mut at = block as *const u16;
    loop {
        let length = (0..).take_while(|n| unsafe { *at.add(*n) } != 0).count();
        if length == 0 {
            break;
        }
        let line = String::from_utf16_lossy(unsafe { std::slice::from_raw_parts(at, length) });
        found.extend(line.split_once('=').map(|(name, value)| (name.to_owned(), value.to_owned())));
        at = unsafe { at.add(length + 1) };
    }
    unsafe { DestroyEnvironmentBlock(block) };
    Some(found)
}

fn ticks(time: FILETIME) -> u64 {
    u64::from(time.dwHighDateTime) << 32 | u64::from(time.dwLowDateTime)
}

fn times(process: &OwnedHandle) -> io::Result<(u64, u64)> {
    let mut read: [FILETIME; 4] = unsafe { std::mem::zeroed() };
    let [created, exited, kernel, user] = &mut read;
    if unsafe { GetProcessTimes(process.as_raw_handle(), created, exited, kernel, user) } == 0 {
        return Err(io::Error::last_os_error());
    }
    Ok((ticks(read[0]), ticks(read[2]) + ticks(read[3])))
}

pub fn process_birth(pid: u32) -> io::Result<String> {
    let process = open(pid, PROCESS_QUERY_LIMITED_INFORMATION | PROCESS_SYNCHRONIZE)?;
    let (created, _) = times(&process)?;
    if unsafe { WaitForSingleObject(process.as_raw_handle(), 0) } != WAIT_TIMEOUT {
        return Err(io::Error::other("process exited"));
    }
    Ok(format!("windows-filetime:v1:{created}"))
}

pub fn process_image(pid: u32) -> Option<PathBuf> {
    let process = open(pid, PROCESS_QUERY_LIMITED_INFORMATION).ok()?;
    let mut buffer = vec![0u16; 32768];
    let mut length = buffer.len() as u32;
    if unsafe { QueryFullProcessImageNameW(process.as_raw_handle(), 0, buffer.as_mut_ptr(), &mut length) } == 0 {
        return None;
    }
    Some(PathBuf::from(OsString::from_wide(&buffer[..length as usize])))
}

pub fn process_work(pid: u32) -> Option<Duration> {
    let (_, worked) = times(&open(pid, PROCESS_QUERY_LIMITED_INFORMATION).ok()?).ok()?;
    Some(Duration::from_nanos(worked.saturating_mul(100)))
}

pub fn end_process(pid: u32) {
    if let Ok(process) = open(pid, PROCESS_TERMINATE) {
        unsafe { TerminateProcess(process.as_raw_handle(), 1) };
    }
}

pub fn keep_handles() {
    let mut words = 8192;
    loop {
        let mut table = vec![0usize; words];
        let status = unsafe {
            NtQueryInformationProcess(GetCurrentProcess(), ProcessHandleInformation, table.as_mut_ptr().cast(),
                std::mem::size_of_val(table.as_slice()) as u32, std::ptr::null_mut())
        };
        if status == STATUS_INFO_LENGTH_MISMATCH {
            words *= 2;
            continue;
        }
        if status >= 0 {
            for entry in table[2..].chunks_exact(5).take(table[0]) {
                unsafe { SetHandleInformation(entry[0] as _, HANDLE_FLAG_INHERIT, 0) };
            }
        }
        return;
    }
}

pub fn spawn_detached(command: &mut Command) -> io::Result<Child> {
    let flags = CREATE_NO_WINDOW | CREATE_NEW_PROCESS_GROUP;
    command.creation_flags(flags | CREATE_BREAKAWAY_FROM_JOB).spawn().or_else(|_| command.creation_flags(flags).spawn())
}

static HANDED_OVER: AtomicBool = AtomicBool::new(false);

pub fn become_program(command: &mut Command) -> io::Error {
    on_console_stop(&HANDED_OVER);
    match command.status() {
        Ok(status) => std::process::exit(status.code().unwrap_or(1)),
        Err(error) => error,
    }
}

pub fn first_line(pipe: impl io::Read + Send + 'static, bound: Duration) -> io::Result<Vec<u8>> {
    let (send, receive) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let mut line = Vec::new();
        let read = io::BufRead::read_until(&mut io::BufReader::new(pipe), b'\n', &mut line);
        let _ = send.send(read.map(|_| line));
    });
    let mut line = receive.recv_timeout(bound).map_err(|_| io::Error::from(io::ErrorKind::TimedOut))??;
    if line.pop() == Some(b'\n') { Ok(line) } else { Err(io::ErrorKind::UnexpectedEof.into()) }
}

pub fn quiet(command: &mut Command) -> &mut Command {
    command.creation_flags(CREATE_NO_WINDOW)
}

static CONSOLE_STOP: OnceLock<&'static AtomicBool> = OnceLock::new();

unsafe extern "system" fn console_stop(_: u32) -> i32 {
    if let Some(stop) = CONSOLE_STOP.get() {
        stop.store(true, Ordering::Relaxed);
    }
    1
}

pub fn on_console_stop(stop: &'static AtomicBool) {
    let _ = CONSOLE_STOP.set(stop);
    unsafe { SetConsoleCtrlHandler(Some(console_stop), 1) };
}

static BOOT_IDENTITY: OnceLock<String> = OnceLock::new();

pub fn boot_identity() -> io::Result<String> {
    if let Some(known) = BOOT_IDENTITY.get() {
        return Ok(known.clone());
    }
    let machine = registry_text(w!("SOFTWARE\\Microsoft\\Cryptography"), w!("MachineGuid"))?;
    let boot = (system_birth()? / 10_000_000) as u32;
    let machine = machine.to_ascii_lowercase();
    let rest = machine.get(8..).filter(|rest| rest.len() == 28).ok_or_else(|| io::Error::other("machine identity unavailable"))?;
    Ok(BOOT_IDENTITY.get_or_init(|| format!("{boot:08x}{rest}")).clone())
}

fn registry_text(key: *const u16, name: *const u16) -> io::Result<String> {
    let mut text = [0u16; 64];
    let mut bytes = std::mem::size_of_val(&text) as u32;
    let read = unsafe {
        RegGetValueW(HKEY_LOCAL_MACHINE, key, name, RRF_RT_REG_SZ, std::ptr::null_mut(), text.as_mut_ptr().cast(), &mut bytes)
    };
    if read != 0 {
        return Err(io::Error::from_raw_os_error(read as i32));
    }
    let length = text.iter().position(|unit| *unit == 0).unwrap_or(text.len());
    String::from_utf16(&text[..length]).map_err(io::Error::other)
}

fn system_birth() -> io::Result<u64> {
    const CREATED: usize = 32;
    const PID: usize = 80;
    let mut bytes = 1u32 << 20;
    loop {
        let mut buffer = vec![0u64; bytes.div_ceil(8) as usize];
        let mut needed = 0u32;
        let status = unsafe {
            NtQuerySystemInformation(SystemProcessInformation, buffer.as_mut_ptr().cast(), bytes, &mut needed)
        };
        if status == STATUS_INFO_LENGTH_MISMATCH {
            bytes = needed.max(bytes).saturating_add(1 << 16);
            continue;
        }
        if status < 0 {
            return Err(io::Error::other("system process list unavailable"));
        }
        let base = buffer.as_ptr().cast::<u8>();
        let mut offset = 0usize;
        loop {
            let entry = unsafe { base.add(offset) };
            let (next, created, pid) = unsafe {
                (entry.cast::<u32>().read(), entry.add(CREATED).cast::<u64>().read(), entry.add(PID).cast::<usize>().read())
            };
            if pid == 4 {
                return Ok(created);
            }
            if next == 0 {
                return Err(io::Error::other("system process is not listed"));
            }
            offset += next as usize;
        }
    }
}

pub trait Pipe: AsRawHandle + Into<OwnedHandle> {}
impl<T: AsRawHandle + Into<OwnedHandle>> Pipe for T {}

pub fn unblock(_: &impl AsRawHandle) -> io::Result<()> {
    Ok(())
}

pub fn read_now(pipe: &mut (impl io::Read + AsRawHandle), bytes: &mut [u8]) -> io::Result<usize> {
    let mut waiting = 0u32;
    let read = unsafe {
        PeekNamedPipe(pipe.as_raw_handle(), std::ptr::null_mut(), 0, std::ptr::null_mut(), &mut waiting,
            std::ptr::null_mut())
    };
    if read == 0 {
        let error = io::Error::last_os_error();
        return if error.raw_os_error() == Some(ERROR_BROKEN_PIPE as i32) { Ok(0) } else { Err(error) };
    }
    if waiting == 0 {
        return Err(io::ErrorKind::WouldBlock.into());
    }
    let wanted = bytes.len().min(waiting as usize);
    pipe.read(&mut bytes[..wanted])
}

pub const READ_ON: &str = "read-on";

pub fn read_on(pipe: impl Pipe) {
    let pipe: OwnedHandle = pipe.into();
    start_reader(&[READ_ON], pipe.into());
}

pub fn read_on_alone() {
    start_reader(&[READ_ON, "alone"], Stdio::inherit());
}

fn start_reader(args: &[&str], pipe: Stdio) {
    let Ok(program) = std::env::current_exe() else { return };
    let mut reader = Command::new(&program);
    reader
        .args(args)
        .env_clear()
        .envs(["SystemRoot", "PATH"].into_iter().filter_map(|name| Some((name, std::env::var_os(name)?))))
        .stdin(pipe)
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    if let Some(folder) = program.parent() {
        reader.current_dir(folder);
    }
    let _ = spawn_detached(&mut reader);
}

pub fn user_number() -> u32 {
    0
}

pub fn leave_console() {
    unsafe { FreeConsole() };
}

pub fn since_boot() -> Duration {
    let mut ticks = 0u64;
    unsafe { QueryInterruptTimePrecise(&mut ticks) };
    Duration::from_nanos(ticks.saturating_mul(100))
}
