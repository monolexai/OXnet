use std::fmt;
use std::io::{self, Write};
use std::sync::{mpsc, Arc, Mutex, OnceLock};
use std::thread;

#[derive(Clone)]
pub struct Writer {
    pending: Arc<Mutex<Vec<u8>>>,
    wake: mpsc::Sender<()>,
}

impl Writer {
    pub fn new(mut destination: impl Write + Send + 'static) -> Self {
        let pending = Arc::new(Mutex::new(Vec::<u8>::new()));
        let batch = Arc::clone(&pending);
        let (wake, ready) = mpsc::channel();
        let _ = thread::Builder::new().name("diagnostic-output".into()).spawn(move || {
            while ready.recv().is_ok() {
                let mut bytes = batch.lock().unwrap_or_else(|error| error.into_inner());
                let _ = destination.write_all(&bytes);
                let _ = destination.flush();
                bytes.clear();
            }
        });
        Self { pending, wake }
    }
}

impl Write for Writer {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if !bytes.is_empty() {
            if let Ok(mut pending) = self.pending.try_lock() {
                if !pending.is_empty() || self.wake.send(()).is_ok() {
                    pending.extend_from_slice(bytes);
                }
            }
        }
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

pub fn stderr() -> Writer {
    static OUTPUT: OnceLock<Writer> = OnceLock::new();
    OUTPUT.get_or_init(|| Writer::new(io::stderr())).clone()
}

pub fn stdout() -> Writer {
    static OUTPUT: OnceLock<Writer> = OnceLock::new();
    OUTPUT.get_or_init(|| Writer::new(io::stdout())).clone()
}

pub fn line(message: fmt::Arguments<'_>) {
    let _ = stderr().write_all(format!("{message}\n").as_bytes());
}
