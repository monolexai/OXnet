use std::{io, thread, time::{Duration, Instant}};

pub(super) fn wait_absent(mut probe: impl FnMut() -> io::Result<bool>, grace: Duration) -> io::Result<()> {
    let deadline = Instant::now() + grace;
    loop {
        let error = match probe() {
            Ok(false) => return Ok(()),
            Ok(true) => io::Error::other("tool process group still present after leader exit; reconciliation required"),
            Err(error) if error.kind() == io::ErrorKind::PermissionDenied => error,
            Err(error) => return Err(error),
        };
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() { return Err(error); }
        thread::sleep(remaining.min(Duration::from_millis(5)));
    }
}

