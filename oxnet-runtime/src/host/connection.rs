use rusqlite::Connection;
use std::{ops::{Deref,DerefMut},sync::{Arc,Mutex}};

#[derive(Default)]
pub(super) struct Cache(Mutex<Vec<Connection>>);
impl Cache {
    pub(super) fn take(&self)->Option<Connection> {
        self.0.lock().unwrap_or_else(|p|p.into_inner()).pop()
    }
}
pub(crate) struct Lease {db:Option<Connection>,cache:Arc<Cache>}
impl Lease {
    pub(super) fn new(db:Connection,cache:Arc<Cache>)->Self {
        Self {db:Some(db),cache}
    }
}
impl Deref for Lease {
    type Target=Connection;
    fn deref(&self)->&Connection {self.db.as_ref().expect("live connection lease")}
}
impl DerefMut for Lease {
    fn deref_mut(&mut self)->&mut Connection {self.db.as_mut().expect("live connection lease")}
}
impl Drop for Lease {
    fn drop(&mut self) {
        let Some(db)=self.db.take() else {return;};
        if !db.is_autocommit() {return;}
        let mut idle=self.cache.0.lock().unwrap_or_else(|p|p.into_inner());
        if idle.len()<4 {idle.push(db);}
    }
}

