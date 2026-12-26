use crate::{serialize_json_line, JsonlError};
use serde::Serialize;
use std::fmt;
use std::sync::{Arc, Condvar, Mutex};

#[derive(Debug)]
pub enum BudgetError {
    TooLarge,
    Closed,
    Poisoned,
    Frame(JsonlError),
}
impl fmt::Display for BudgetError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::TooLarge => write!(f, "buffer exceeds transport byte capacity"),
            Self::Closed => write!(f, "transport byte budget is closed"),
            Self::Poisoned => write!(f, "transport byte budget state poisoned"),
            Self::Frame(e) => write!(f, "{e}"),
        }
    }
}
impl std::error::Error for BudgetError {}
struct State {
    used: usize,
    closed: bool,
}
struct Pool {
    capacity: usize,
    state: Mutex<State>,
    ready: Condvar,
}
#[derive(Clone)]
pub struct ByteBudget(Arc<Pool>);
pub struct Permit {
    pool: Arc<Pool>,
    bytes: usize,
}
impl Drop for Permit {
    fn drop(&mut self) {
        let mut state = self
            .pool
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.used = state.used.saturating_sub(self.bytes);
        self.pool.ready.notify_all();
    }
}
pub struct CloseGuard(ByteBudget);
impl Drop for CloseGuard {
    fn drop(&mut self) {
        self.0.close();
    }
}

pub struct Frame {
    wire: String,
    _permit: Permit,
}
impl Frame {
    pub fn as_bytes(&self) -> &[u8] {
        self.wire.as_bytes()
    }
}
impl fmt::Debug for Frame {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Frame")
            .field("bytes", &self.wire.len())
            .finish()
    }
}

impl ByteBudget {
    pub fn new(capacity: usize) -> Self {
        Self(Arc::new(Pool {
            capacity,
            state: Mutex::new(State {
                used: 0,
                closed: false,
            }),
            ready: Condvar::new(),
        }))
    }
    pub fn capacity(&self) -> usize {
        self.0.capacity
    }
    pub fn used(&self) -> Result<usize, BudgetError> {
        Ok(self.0.state.lock().map_err(|_| BudgetError::Poisoned)?.used)
    }
    pub fn close_guard(&self) -> CloseGuard {
        CloseGuard(self.clone())
    }
    pub fn close(&self) {
        let mut s = self
            .0
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        s.closed = true;
        self.0.ready.notify_all();
    }
    pub fn acquire(&self, bytes: usize) -> Result<Permit, BudgetError> {
        if bytes > self.0.capacity {
            return Err(BudgetError::TooLarge);
        }
        let mut state = self.0.state.lock().map_err(|_| BudgetError::Poisoned)?;
        while !state.closed && state.used > self.0.capacity - bytes {
            state = self
                .0
                .ready
                .wait(state)
                .map_err(|_| BudgetError::Poisoned)?;
        }
        if state.closed {
            return Err(BudgetError::Closed);
        }
        state.used += bytes;
        Ok(Permit {
            pool: self.0.clone(),
            bytes,
        })
    }
    pub fn encode<T: Serialize>(&self, value: &T) -> Result<Frame, BudgetError> {
        let wire = serialize_json_line(value).map_err(BudgetError::Frame)?;
        let permit = self.acquire(wire.capacity().min(self.0.capacity))?;
        Ok(Frame {
            wire,
            _permit: permit,
        })
    }
}

