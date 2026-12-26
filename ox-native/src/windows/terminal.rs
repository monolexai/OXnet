use super::Job;
use std::{
    collections::BTreeMap,
    ffi::{c_void, OsStr, OsString},
    fs::File,
    io::{self, Read, Write},
    os::windows::{
        ffi::OsStrExt,
        io::{AsRawHandle, FromRawHandle, OwnedHandle},
        process::ExitStatusExt,
    },
    path::Path,
    process::ExitStatus,
    ptr::{null, null_mut},
    sync::{Arc, Mutex, MutexGuard},
    thread,
    time::Duration,
};
use windows_sys::Win32::{
    Foundation::{HANDLE, WAIT_OBJECT_0},
    System::{
        Console::{ClosePseudoConsole, CreatePseudoConsole, ResizePseudoConsole, COORD, HPCON},
        Pipes::CreatePipe,
        Threading::{
            CreateProcessW, DeleteProcThreadAttributeList, GetExitCodeProcess, InitializeProcThreadAttributeList, ResumeThread,
            TerminateProcess, UpdateProcThreadAttribute, WaitForSingleObject, CREATE_SUSPENDED, CREATE_UNICODE_ENVIRONMENT, EXTENDED_STARTUPINFO_PRESENT,
            INFINITE, LPPROC_THREAD_ATTRIBUTE_LIST, PROCESS_INFORMATION, PROC_THREAD_ATTRIBUTE_PSEUDOCONSOLE, STARTF_USESTDHANDLES,
            STARTUPINFOEXW,
        },
    },
};

pub struct Terminal {
    console: Arc<Mutex<Option<HPCON>>>,
    input: Mutex<File>,
    output: Mutex<File>,
    program: Arc<OwnedHandle>,
    job: Job,
}

fn held<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|error| error.into_inner())
}

fn done(result: i32) -> io::Result<()> {
    if result == 0 { Err(io::Error::last_os_error()) } else { Ok(()) }
}

fn console_done(result: i32, what: &str) -> io::Result<()> {
    if result < 0 { Err(io::Error::other(format!("{what} failed: 0x{:08x}", result as u32))) } else { Ok(()) }
}

fn owned(raw: HANDLE) -> OwnedHandle {
    unsafe { OwnedHandle::from_raw_handle(raw) }
}

fn pipe() -> io::Result<(OwnedHandle, OwnedHandle)> {
    let (mut read, mut write) = (null_mut(), null_mut());
    done(unsafe { CreatePipe(&mut read, &mut write, null(), 0) })?;
    Ok((owned(read), owned(write)))
}

fn size(rows: u16, cols: u16) -> COORD {
    COORD { X: cols.clamp(1, i16::MAX as u16) as i16, Y: rows.clamp(1, i16::MAX as u16) as i16 }
}

fn wide(text: &OsStr) -> Vec<u16> {
    text.encode_wide().chain([0]).collect()
}

fn quote(word: &OsStr, line: &mut Vec<u16>) {
    line.push(b'"' as u16);
    let mut slashes = 0;
    for unit in word.encode_wide() {
        if unit == b'\\' as u16 {
            slashes += 1;
            continue;
        }
        let quoted = unit == b'"' as u16;
        line.extend(std::iter::repeat_n(b'\\' as u16, if quoted { slashes * 2 + 1 } else { slashes }));
        slashes = 0;
        line.push(unit);
    }
    line.extend(std::iter::repeat_n(b'\\' as u16, slashes * 2));
    line.push(b'"' as u16);
}

fn block(variables: &BTreeMap<OsString, OsString>) -> Vec<u16> {
    let mut sorted: Vec<_> = variables.iter().collect();
    sorted.sort_by_key(|(name, _)| name.to_string_lossy().to_uppercase());
    let mut block: Vec<u16> = sorted.into_iter().flat_map(|(name, value)| name.encode_wide().chain([b'=' as u16]).chain(value.encode_wide()).chain([0])).collect();
    block.push(0);
    block
}

struct Attributes(Vec<usize>);

impl Attributes {
    fn of(console: HPCON) -> io::Result<Self> {
        let mut bytes = 0;
        unsafe { InitializeProcThreadAttributeList(null_mut(), 1, 0, &mut bytes) };
        let mut list = vec![0usize; bytes.div_ceil(std::mem::size_of::<usize>())];
        done(unsafe { InitializeProcThreadAttributeList(list.as_mut_ptr().cast(), 1, 0, &mut bytes) })?;
        let list = Self(list);
        done(unsafe {
            UpdateProcThreadAttribute(list.raw(), 0, PROC_THREAD_ATTRIBUTE_PSEUDOCONSOLE as usize, console as *const c_void,
                std::mem::size_of::<HPCON>(), null_mut(), null())
        })?;
        Ok(list)
    }

    fn raw(&self) -> LPPROC_THREAD_ATTRIBUTE_LIST {
        self.0.as_ptr() as LPPROC_THREAD_ATTRIBUTE_LIST
    }
}

impl Drop for Attributes {
    fn drop(&mut self) {
        unsafe { DeleteProcThreadAttributeList(self.raw()) };
    }
}

fn close(console: &Mutex<Option<HPCON>>) {
    let open = held(console).take();
    if let Some(console) = open {
        unsafe { ClosePseudoConsole(console) };
    }
}

fn launch(console: HPCON, line: &mut [u16], variables: &[u16], folder: &[u16]) -> io::Result<(OwnedHandle, OwnedHandle)> {
    let attributes = Attributes::of(console)?;
    let mut start: STARTUPINFOEXW = unsafe { std::mem::zeroed() };
    start.StartupInfo.cb = std::mem::size_of::<STARTUPINFOEXW>() as u32;
    start.StartupInfo.dwFlags = STARTF_USESTDHANDLES;
    start.lpAttributeList = attributes.raw();
    let mut started: PROCESS_INFORMATION = unsafe { std::mem::zeroed() };
    done(unsafe {
        CreateProcessW(null(), line.as_mut_ptr(), null(), null(), 0, CREATE_SUSPENDED | CREATE_UNICODE_ENVIRONMENT | EXTENDED_STARTUPINFO_PRESENT,
            variables.as_ptr().cast(), folder.as_ptr(), &start.StartupInfo, &mut started)
    })?;
    Ok((owned(started.hProcess), owned(started.hThread)))
}

impl Terminal {
    pub fn start(program: &OsStr, args: &[OsString], variables: &BTreeMap<OsString, OsString>, folder: &Path, rows: u16, cols: u16) -> io::Result<Self> {
        let mut line = Vec::new();
        quote(program, &mut line);
        for arg in args {
            line.push(b' ' as u16);
            quote(arg, &mut line);
        }
        line.push(0);
        let (typed, input) = pipe()?;
        let (output, printed) = pipe()?;
        let mut console = 0;
        console_done(unsafe { CreatePseudoConsole(size(rows, cols), typed.as_raw_handle(), printed.as_raw_handle(), 0, &mut console) }, "CreatePseudoConsole")?;
        drop((typed, printed));
        let shared = Arc::new(Mutex::new(Some(console)));
        let (program, first) = launch(console, &mut line, &block(variables), &wide(folder.as_os_str())).inspect_err(|_| close(&shared))?;
        let job = Job::holding(program.as_raw_handle()).and_then(|job| {
            if unsafe { ResumeThread(first.as_raw_handle()) } == u32::MAX { Err(io::Error::last_os_error()) } else { Ok(job) }
        }).inspect_err(|_| {
            unsafe { TerminateProcess(program.as_raw_handle(), 1) };
            close(&shared);
        })?;
        let program = Arc::new(program);
        let (watched, open) = (program.clone(), shared.clone());
        thread::Builder::new().name("ox-terminal-end".into()).spawn(move || {
            unsafe { WaitForSingleObject(watched.as_raw_handle(), INFINITE) };
            close(&open);
        })?;
        Ok(Self { console: shared, input: Mutex::new(input.into()), output: Mutex::new(output.into()), program, job })
    }

    pub fn read(&self, bytes: &mut [u8]) -> io::Result<usize> {
        match held(&self.output).read(bytes) {
            Err(error) if error.kind() == io::ErrorKind::BrokenPipe => Ok(0),
            read => read,
        }
    }

    pub fn write(&self, bytes: &[u8], _limit: Duration) -> io::Result<usize> {
        held(&self.input).write_all(bytes).map(|()| bytes.len())
    }

    pub fn resize(&self, rows: u16, cols: u16) -> io::Result<()> {
        match *held(&self.console) {
            Some(console) => console_done(unsafe { ResizePseudoConsole(console, size(rows, cols)) }, "ResizePseudoConsole"),
            None => Err(io::ErrorKind::BrokenPipe.into()),
        }
    }

    pub fn ended(&self) -> Option<ExitStatus> {
        if unsafe { WaitForSingleObject(self.program.as_raw_handle(), 0) } != WAIT_OBJECT_0 {
            return None;
        }
        let mut code = 0;
        done(unsafe { GetExitCodeProcess(self.program.as_raw_handle(), &mut code) }).ok().map(|()| ExitStatus::from_raw(code))
    }

    pub fn end(&self) {
        let _ = self.job.end();
    }
}
