use std::{cell::RefCell, sync::{Condvar,Mutex,mpsc}, thread};

type Job = Box<dyn FnOnce() + Send>;

thread_local! {
    static SENDER: RefCell<Option<mpsc::SyncSender<Job>>> = const { RefCell::new(None) };
}

fn queue(lane:&'static thread::LocalKey<RefCell<Option<mpsc::SyncSender<Job>>>>,name:&str,job:Job)->Result<(),Job> {
    lane.with(|slot| {
        let mut sender = slot.borrow_mut();
        if sender.is_none() {
            let (input, jobs) = mpsc::sync_channel::<Job>(1);
            if thread::Builder::new().name(name.into()).spawn(move || {
                while let Ok(job) = jobs.recv() {
                    job();
                }
            }).is_err() { return Err(job); }
            *sender = Some(input);
        }
        match sender.as_ref().unwrap().try_send(job) {
            Ok(()) => Ok(()),
            Err(mpsc::TrySendError::Full(job)) => Err(job),
            Err(mpsc::TrySendError::Disconnected(job)) => { *sender = None; Err(job) }
        }
    })
}

pub(crate) fn prepare<T: Send + 'static>(work: impl FnOnce() -> T + Send + 'static) -> Option<mpsc::Receiver<T>> {
    let (result, receiver) = mpsc::sync_channel(1);
    queue(&SENDER,"oxnet-worker-io",Box::new(move || { let _ = result.send(work()); })).ok()?;
    Some(receiver)
}

pub(crate) type FileNotice=Box<dyn FnOnce(Option<&crate::session::FileCursor>)+Send>;

pub(super) struct FileBatch {
    pub ready: std::sync::Arc<Publication>,
    pub terminal: bool,
    pub notices: Vec<FileNotice>,
}

pub(super) struct SessionFiles {
    pub latest: std::sync::Arc<Publication>,
    pub next: Option<FileBatch>,
    pub _memory: oxv1_memory::Grant,
}

type FileTask=Box<dyn FnMut()->bool+Send>;
pub(super) struct FileWorkers {
    sender:std::sync::Arc<mpsc::Sender<FileTask>>,
    receiver:std::sync::Arc<Mutex<mpsc::Receiver<FileTask>>>,
    threads:Mutex<usize>,
    retry:Mutex<Option<std::time::Instant>>,
}
impl FileWorkers {
    pub(super) fn new()->Self {
        let (sender,receiver)=mpsc::channel();
        Self {sender:std::sync::Arc::new(sender),receiver:std::sync::Arc::new(Mutex::new(receiver)),threads:Mutex::new(0),retry:Mutex::new(None)}
    }
    pub(super) fn retry(&self) {
        self.retry.lock().unwrap_or_else(|e|e.into_inner()).get_or_insert_with(||
            std::time::Instant::now()+std::time::Duration::from_secs(1));
    }
    pub(super) fn retry_due(&self)->bool {
        self.retry.lock().unwrap_or_else(|e|e.into_inner()).take_if(|at|*at<=std::time::Instant::now()).is_some()
    }
    pub(super) fn submit(&self,sessions:usize,job:impl FnMut()->bool+Send+'static)->bool {
        let mut threads=self.threads.lock().unwrap_or_else(|e|e.into_inner());
        if *threads<sessions {
            let input=self.receiver.clone();
            let output=std::sync::Arc::downgrade(&self.sender);
            if thread::Builder::new().name("oxnet-file-sync".into()).spawn(move ||loop {
                let next=input.lock().unwrap_or_else(|e|e.into_inner()).recv();
                let Ok(mut task)=next else {break};
                if task() {
                    if let Some(output)=output.upgrade() {let _=output.send(task);}
                }
            }).is_ok() {*threads+=1;}
        }
        let available=*threads!=0;
        drop(threads);
        available && self.sender.send(Box::new(job)).is_ok()
    }
}

#[derive(Default)]
pub(crate) struct Publication {
    pub(super) interval: Option<std::time::Duration>,
    state: Mutex<PublicationState>,
    ready: Condvar,
}
#[derive(Default)]
enum PublicationState {
    #[default]
    Pending,
    Requested,
    Finished(Option<crate::session::FileCursor>),
}
impl Publication {
    pub(super) fn new(interval:Option<std::time::Duration>)->Self {
        Self {interval,..Self::default()}
    }
    pub(super) fn finished(&self)->bool {
        matches!(*self.state.lock().unwrap_or_else(|e|e.into_inner()),PublicationState::Finished(_))
    }
    pub(crate) fn cursor(&self) -> Option<crate::session::FileCursor> {
        match &*self.state.lock().unwrap_or_else(|e|e.into_inner()) {
            PublicationState::Finished(cursor)=>cursor.clone(),
            _=>None,
        }
    }
    pub(super) fn finish(&self, cursor: Option<crate::session::FileCursor>) {
        *self.state.lock().unwrap_or_else(|e|e.into_inner())=PublicationState::Finished(cursor);
        self.ready.notify_all();
    }
    pub(crate) fn request(&self) {
        let mut state=self.state.lock().unwrap_or_else(|e|e.into_inner());
        if matches!(*state,PublicationState::Pending) {
            *state=PublicationState::Requested;
            self.ready.notify_all();
        }
    }
    pub(crate) fn coalesce(&self) {
        let state=self.state.lock().unwrap_or_else(|e|e.into_inner());
        drop(self.ready.wait_timeout_while(state,self.interval.unwrap_or(std::time::Duration::from_millis(250)),|state|matches!(state,PublicationState::Pending))
            .unwrap_or_else(|e|e.into_inner()));
    }
    pub(crate) fn wait(&self) -> Option<crate::session::FileCursor> {
        let mut state=self.state.lock().unwrap_or_else(|e|e.into_inner());
        loop {
            match &*state {
                PublicationState::Finished(cursor)=>return cursor.clone(),
                PublicationState::Pending=>{
                    *state=PublicationState::Requested;
                    self.ready.notify_all();
                }
                PublicationState::Requested=>{}
            }
            state=self.ready.wait(state).unwrap_or_else(|e|e.into_inner());
        }
    }
}
