use super::{bash, output_accumulator::OutputAccumulator, truncate::format_size, ToolOutput, ToolStatus};
use ox_native::Terminal;
use serde_json::Value;
use std::{
    collections::BTreeMap,
    ffi::{OsStr, OsString},
    process::Command,
    sync::{atomic::{AtomicU64, Ordering}, Arc, Condvar, Mutex, MutexGuard},
    thread,
    time::{Duration, Instant},
};
use unicode_width::UnicodeWidthChar;
use vte::{Params, Parser, Perform};

pub(crate) const NAME: &str = "terminal";
const ROWS: u16 = 24;
const COLS: u16 = 80;
const WAIT: f64 = 10.0;
const LONGEST: f64 = 300.0;
const QUIET: Duration = Duration::from_millis(300);
const IDLE: Duration = Duration::from_secs(30 * 60);
const KEPT: usize = 1024 * 1024;
const OWN: [(&str, &str); 4] = [("TERM", "xterm-256color"), ("PAGER", "cat"), ("GIT_PAGER", "cat"), ("GH_PAGER", "cat")];

struct Open {
    number: u64,
    conversation: String,
    command: String,
    native: Terminal,
    heard: Mutex<Heard>,
    moved: Condvar,
    used: Mutex<Instant>,
}

struct Heard {
    unread: Vec<u8>,
    said: bool,
    lost: usize,
    last: Instant,
    rows: u16,
    cols: u16,
    over: bool,
}

struct Said(bool);

impl Perform for Said {
    fn print(&mut self, _letter: char) {
        self.0 = true;
    }

    fn execute(&mut self, _byte: u8) {
        self.0 = true;
    }
}

static OPEN: Mutex<Vec<Arc<Open>>> = Mutex::new(Vec::new());
static LAST: AtomicU64 = AtomicU64::new(0);

fn held<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|error| error.into_inner())
}

pub(crate) fn types(asked: &Value) -> bool {
    matches!(asked["operation"].as_str(), Some("run" | "write"))
}

pub(crate) fn in_use() -> bool {
    OPEN.try_lock().map_or(true, |open| open.iter().any(|open| open.heard.try_lock().map_or(true, |heard| !heard.over)))
}

pub(crate) fn end_all() {
    let open = std::mem::take(&mut *held(&OPEN));
    thread::scope(|scope| {
        for open in &open {
            scope.spawn(|| open.native.end());
        }
    });
}

pub(super) fn execute(raw: &str) -> ToolOutput {
    let asked: Value = serde_json::from_str(raw).unwrap_or_default();
    let conversation = super::session_env().unwrap_or_default().session_id;
    let wait = Duration::from_secs_f64(asked["wait"].as_f64().unwrap_or(WAIT).clamp(0.0, LONGEST));
    let operation = asked["operation"].as_str().unwrap_or_default();
    if operation == "run" {
        return run(conversation, &asked, wait);
    }
    let mine: Vec<Arc<Open>> = held(&OPEN).iter().filter(|open| open.conversation == conversation).cloned().collect();
    if operation == "list" {
        return ToolOutput::text(if mine.is_empty() { "No terminal is open".to_owned() } else { listed(&mine) });
    }
    let number = asked["terminal"].as_u64();
    let Some(open) = mine.iter().find(|open| Some(open.number) == number).or(mine.first().filter(|_| number.is_none() && mine.len() == 1)) else {
        let named = number.map_or_else(|| "Say which terminal.".to_owned(), |number| format!("There is no terminal {number}."));
        return ToolOutput::failed(if mine.is_empty() { format!("{named} None is open") } else { format!("{named} Open are\n{}", listed(&mine)) });
    };
    *held(&open.used) = Instant::now();
    let mut note = String::new();
    match operation {
        "write" => {
            let input = asked["input"].as_str().unwrap_or_default().replace("\r\n", "\r").replace('\n', "\r");
            match open.native.write(input.as_bytes(), wait) {
                Ok(written) if written < input.len() => note = format!("The program took {written} of {} bytes\n", input.len()),
                Ok(_) => {}
                Err(error) => note = format!("Not typed: {error}\n"),
            }
            held(&open.heard).last = Instant::now();
        }
        "resize" => {
            let (rows, cols) = size(&asked);
            match open.native.resize(rows, cols) {
                Ok(()) => {
                    let mut heard = held(&open.heard);
                    (heard.rows, heard.cols) = (rows, cols);
                }
                Err(error) => note = format!("Not resized: {error}\n"),
            }
        }
        "close" => {
            open.native.end();
            return ToolOutput { status: ToolStatus::Succeeded, ..open.answer(wait, true, "") };
        }
        _ => {}
    }
    open.answer(wait, false, &note)
}

fn size(asked: &Value) -> (u16, u16) {
    let side = |key: &str, usual| asked[key].as_u64().map_or(usual, |side| side.clamp(1, 1000) as u16);
    (side("rows", ROWS), side("cols", COLS))
}

fn listed(open: &[Arc<Open>]) -> String {
    open.iter().map(|open| format!("{}  {}  {}", open.number, if held(&open.heard).over { "ended" } else { "running" }, open.called())).collect::<Vec<_>>().join("\n")
}

fn shell(command: &str) -> Result<(String, Vec<String>), String> {
    match bash::shell() {
        Ok(bash) => Ok((bash, vec!["-c".into(), command.into()])),
        #[cfg(windows)]
        Err(_) => super::powershell::line(command).map(|(shell, args)| (shell, args.into_iter().filter(|arg| arg != "-NonInteractive").collect())),
        #[cfg(not(windows))]
        Err(why) => Err(why),
    }
}

fn variables() -> BTreeMap<OsString, OsString> {
    let mut command = Command::new("");
    super::configure_external_child_env(&mut command);
    let mut all: BTreeMap<OsString, OsString> = if crate::host::environment::current().is_some() { BTreeMap::new() } else { std::env::vars_os().collect() };
    let changes = command.get_envs().map(|(name, value)| (name.to_owned(), value.map(OsStr::to_owned)));
    for (name, value) in changes.chain(OWN.map(|(name, value)| (name.into(), Some(value.into())))) {
        if cfg!(windows) {
            all.retain(|known, _| !known.eq_ignore_ascii_case(&name));
        }
        match value {
            Some(value) => all.insert(name, value),
            None => all.remove(&name),
        };
    }
    all
}

fn run(conversation: String, asked: &Value, wait: Duration) -> ToolOutput {
    let Some(command) = asked["command"].as_str().filter(|command| !command.trim().is_empty()) else {
        return ToolOutput::failed("run needs a command");
    };
    let (rows, cols) = size(asked);
    let started = shell(command).and_then(|(program, args)| {
        let args: Vec<OsString> = args.into_iter().map(OsString::from).collect();
        let folder = crate::execution_context::current_dir().map_err(|error| error.to_string())?;
        Terminal::start(OsStr::new(&program), &args, &variables(), &folder, rows, cols).map_err(|error| error.to_string())
    });
    let native = match started {
        Ok(native) => native,
        Err(why) => return ToolOutput::failed(format!("The terminal was not opened: {why}")),
    };
    let open = Arc::new(Open {
        number: LAST.fetch_add(1, Ordering::SeqCst) + 1,
        conversation,
        command: command.to_owned(),
        native,
        heard: Mutex::new(Heard { unread: Vec::new(), said: false, lost: 0, last: Instant::now(), rows, cols, over: false }),
        moved: Condvar::new(),
        used: Mutex::new(Instant::now()),
    });
    held(&OPEN).push(open.clone());
    let (listening, waiting) = (open.clone(), open.clone());
    let heard = thread::Builder::new().name("ox-terminal".into()).spawn(move || listening.listen());
    if let Err(error) = heard {
        open.native.end();
        held(&OPEN).retain(|known| known.number != open.number);
        return ToolOutput::failed(format!("The terminal was not opened: {error}"));
    }
    let _ = thread::Builder::new().name("ox-terminal-idle".into()).spawn(move || waiting.end_when_idle());
    open.answer(wait, false, "")
}

impl Open {
    fn called(&self) -> String {
        let mut lines = self.command.trim().lines();
        let first = lines.next().unwrap_or_default();
        let cut: String = first.chars().take(200).collect();
        if cut.len() < first.len() || lines.next().is_some() { format!("{cut} …") } else { cut }
    }

    fn listen(&self) {
        let mut bytes = [0u8; 16 * 1024];
        let mut parser = Parser::new();
        while let Ok(count @ 1..) = self.native.read(&mut bytes) {
            let mut said = Said(false);
            parser.advance(&mut said, &bytes[..count]);
            let mut heard = held(&self.heard);
            heard.unread.extend_from_slice(&bytes[..count]);
            let over = heard.unread.len().saturating_sub(KEPT);
            heard.unread.drain(..over);
            heard.lost += over;
            if said.0 {
                heard.said = true;
                heard.last = Instant::now();
            }
            self.moved.notify_all();
        }
        while self.native.ended().is_none() {
            thread::sleep(Duration::from_millis(50));
        }
        held(&self.heard).over = true;
        self.moved.notify_all();
    }

    fn end_when_idle(&self) {
        loop {
            thread::sleep(Duration::from_secs(60));
            if !held(&OPEN).iter().any(|open| open.number == self.number) {
                return;
            }
            if held(&self.used).elapsed() > IDLE {
                self.native.end();
                held(&OPEN).retain(|open| open.number != self.number);
                return;
            }
        }
    }

    fn answer(&self, wait: Duration, closed: bool, note: &str) -> ToolOutput {
        let until = Instant::now() + wait;
        let mut heard = held(&self.heard);
        while !heard.over && !super::abort_requested() {
            let next = if heard.said && !closed { until.min(heard.last + QUIET) } else { until };
            let left = next.saturating_duration_since(Instant::now());
            if left.is_zero() {
                break;
            }
            heard = self.moved.wait_timeout(heard, left.min(Duration::from_millis(50))).unwrap_or_else(|error| error.into_inner()).0;
        }
        let (unread, lost) = (std::mem::take(&mut heard.unread), std::mem::take(&mut heard.lost));
        let (rows, cols, over) = (heard.rows, heard.cols, heard.over);
        heard.said = false;
        drop(heard);
        let code = if over { self.native.ended().and_then(|status| status.code()) } else { None };
        if over {
            held(&OPEN).retain(|open| open.number != self.number);
        }
        let state = match code {
            _ if !over => "is running".to_owned(),
            _ if closed => "is closed".to_owned(),
            Some(code) => format!("has ended with exit code {code}"),
            None => "was ended".to_owned(),
        };
        let lost = if lost > 0 { format!("{} before this were not kept\n", format_size(lost)) } else { String::new() };
        let mut whole = OutputAccumulator::new("ox-terminal");
        whole.append(Lines::of(&unread, rows, cols).as_bytes());
        whole.finish();
        let mut out = bash::format_output(&mut whole, "(nothing new)").unwrap_or_else(|error| ToolOutput::failed(error.to_string()));
        out.text = format!("Terminal {} {state}: {}\n{note}{lost}\n{}", self.number, self.called(), out.text.as_str()).into();
        out.artifacts = whole.artifact().into_iter().collect();
        out.exit_code = code;
        if super::abort_requested() {
            out.status = ToolStatus::Cancelled;
        } else if over && code != Some(0) {
            out.status = ToolStatus::Failed;
        }
        out
    }
}

struct Lines {
    done: String,
    line: Vec<String>,
    at: usize,
    left: isize,
    row: Option<u16>,
    rows: u16,
    cols: usize,
}

impl Lines {
    fn of(bytes: &[u8], rows: u16, cols: u16) -> String {
        let mut lines = Self { done: String::new(), line: Vec::new(), at: 0, left: 0, row: None, rows, cols: usize::from(cols) };
        Parser::new().advance(&mut lines, bytes);
        lines.end();
        lines.done.truncate(lines.done.trim_end().len());
        lines.done
    }

    fn end(&mut self) {
        let line = std::mem::take(&mut self.line).concat();
        self.done.push_str(line.trim_end());
        self.done.push('\n');
        (self.at, self.left) = (0, 0);
    }

    fn down(&mut self) {
        self.row = self.row.map(|row| (row + 1).min(self.rows));
    }
}

impl Perform for Lines {
    fn print(&mut self, letter: char) {
        let next = self.at + letter.width().unwrap_or(0);
        if next == self.at {
            if let Some(before) = self.at.checked_sub(1).and_then(|at| self.line.get_mut(at)) {
                before.push(letter);
            }
            return;
        }
        if next as isize > self.left + self.cols as isize {
            self.left = self.at as isize;
            self.down();
        }
        if self.line.len() < next {
            self.line.resize(next, " ".into());
        }
        self.line[self.at..next].fill(String::new());
        self.line[self.at].push(letter);
        self.at = next;
    }

    fn execute(&mut self, byte: u8) {
        match byte {
            b'\n' => {
                self.end();
                self.down();
            }
            b'\r' => {
                let row = usize::try_from(self.left).ok().filter(|left| *left > 0).and_then(|left| self.line.get(left..));
                if row.is_some_and(|row| !row.is_empty() && row.iter().all(|cell| cell == " ")) {
                    self.end();
                }
                (self.at, self.left) = (0, 0);
            }
            8 => self.at = self.at.saturating_sub(1),
            b'\t' => self.at = (self.at / 8 + 1) * 8,
            _ => {}
        }
    }

    fn esc_dispatch(&mut self, _intermediates: &[u8], _ignore: bool, byte: u8) {
        if b"8DEMc".contains(&byte) {
            self.row = None;
        }
    }

    fn csi_dispatch(&mut self, params: &Params, intermediates: &[u8], _ignore: bool, action: char) {
        let mut numbers = params.iter().map(|group| group[0]);
        let (first, second) = (numbers.next().unwrap_or_default(), numbers.next().unwrap_or_default());
        if !intermediates.is_empty() {
            if matches!(first, 47 | 1047..=1049) {
                self.row = None;
            }
            return;
        }
        let count = usize::from(first.max(1));
        let last = self.cols.max(self.line.len());
        let end = (self.at + count).min(self.line.len());
        match action {
            'H' | 'f' => {
                let (row, column) = (first.clamp(1, self.rows), usize::from(second.max(1)).min(self.cols) as isize - 1);
                if self.row == Some(row) && !self.line.is_empty() && self.left + column >= 0 {
                    self.at = (self.left + column) as usize;
                } else {
                    if !self.line.is_empty() {
                        self.end();
                    }
                    (self.at, self.left, self.row) = (0, -column, Some(row));
                }
            }
            'A' | 'B' | 'E' | 'F' | 'd' => {
                if !self.line.is_empty() {
                    self.end();
                }
                self.row = None;
            }
            'L' | 'M' | 'S' | 'T' | 'r' | 'u' => self.row = None,
            'C' => self.at = (self.at + count).min(last),
            'D' => self.at = self.at.saturating_sub(count),
            'G' | '`' => self.at = (count - 1).min(last),
            'J' if first > 1 && !self.line.is_empty() => self.end(),
            'J' | 'K' if first == 0 => self.line.truncate(self.at),
            'K' if first == 1 => self.line.iter_mut().take(self.at + 1).for_each(|letter| *letter = " ".into()),
            'K' => self.line.clear(),
            'P' if self.at < end => drop(self.line.drain(self.at..end)),
            'X' if self.at < end => self.line[self.at..end].fill(" ".into()),
            '@' if self.at < self.line.len() => {
                self.line.splice(self.at..self.at, std::iter::repeat_n(" ".to_owned(), count.min(last)));
                self.line.truncate(last);
            }
            _ => {}
        }
    }
}
