use std::{fs::File, fs::TryLockError, time::Duration};

const ATTEMPTS: u32 = 50;
const STEP: Duration = Duration::from_millis(10);

pub(crate) fn try_lock(file: &File) -> Result<(), TryLockError> {
    for _ in 1..ATTEMPTS {
        match file.try_lock() {
            Err(TryLockError::WouldBlock) => std::thread::sleep(STEP),
            other => return other,
        }
    }
    file.try_lock()
}

