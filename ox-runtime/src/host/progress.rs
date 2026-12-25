use crate::rpc::Emit;
use ox_host_wire::host::Work;
use std::{collections::{BTreeMap,VecDeque},sync::{mpsc,Arc,Mutex,Weak,atomic::{AtomicU64,AtomicBool,AtomicUsize,Ordering}}};
use ox_memory::{Quota,Resources};

const FRAME:usize=64*1024;
const QUEUE:usize=1024*1024;
#[derive(Clone)]
pub(crate) struct Frame {
    data: Arc<crate::bounded_json::ReservedJson>,
    hint: Option<Arc<crate::bounded_json::ReservedJson>>,
}
impl Frame {
    pub(crate) fn bytes(&self)->&[u8] {self.data.as_bytes()}
    pub(crate) fn len(&self)->usize {self.data.len()}
    fn queued_bytes(&self)->usize {self.len()+self.hint.as_ref().map_or(0,|hint|hint.len())}
    pub(crate) fn hint(&self)->Option<Self> {self.hint.as_ref().map(|hint|Self {data:hint.clone(),hint:None})}
}
struct Item {session:String,dispatch:u64,prior:Option<Arc<super::worker_io::Publication>>,wire:Frame}
struct Inbox {incoming:mpsc::Receiver<Item>,items:VecDeque<Item>}
struct Shared {wake:std::sync::OnceLock<std::sync::Arc<super::wake::PollWake>>,inbox:Mutex<Inbox>,interested:AtomicBool,quota:Arc<Quota>,
    sender:mpsc::Sender<Item>,bytes:AtomicUsize,
    publications:Mutex<BTreeMap<String,Weak<AtomicU64>>>,checkpoint:Weak<super::wal_maintenance::Checkpointer>}
#[derive(Clone)]
pub struct Progress(Arc<Shared>);

pub(super) struct Subscription {
    pub session: String,
    pub cursor: u64,
    publication: Arc<AtomicU64>,
    observed: u64,
    source: Weak<Shared>,
}

impl Subscription {
    pub fn changed(&mut self) -> bool {
        let current = self.publication.load(Ordering::Acquire);
        let changed = current != self.observed;
        self.observed = current;
        changed
    }
}

impl Drop for Subscription {
    fn drop(&mut self) {
        if let Some(source) = self.source.upgrade() {
            let mut watches = source.publications.lock().unwrap_or_else(|e|e.into_inner());
            if Arc::strong_count(&self.publication)==1 {
                watches.remove(&self.session);
            }
        }
    }
}
impl Progress {
    pub(super) fn bind_wake(&self,wake:std::sync::Arc<super::wake::PollWake>) {
        let _=self.0.wake.set(wake);
    }
    fn wake(&self) {
        if let Some(wake)=self.0.wake.get() {wake.notify();}
    }

    pub(super) fn new(parent:Arc<Quota>,checkpoint:Weak<super::wal_maintenance::Checkpointer>)->Result<Self,crate::Error> {
        let limit=parent.snapshot().limit;
        let quota=parent.child(Resources {bytes:limit.bytes.min(32*1024*1024),buffers:limit.buffers.min(1024)})
            .map_err(|e|crate::Error::Budget(e.to_string()))?;
        let (sender,incoming)=mpsc::channel();
        let inbox=Mutex::new(Inbox {incoming,items:VecDeque::new()});
        Ok(Self(Arc::new(Shared {wake:Default::default(),inbox,sender,bytes:AtomicUsize::new(0),interested:AtomicBool::new(false),quota,publications:Default::default(),checkpoint})))
    }
    pub(super) fn subscribe(&self, session: String, cursor: u64) -> Subscription {
        let mut watches = self.0.publications.lock().unwrap_or_else(|e|e.into_inner());
        let watch = watches.entry(session.clone()).or_default();
        let publication = watch.upgrade().unwrap_or_else(|| {
            let publication = Arc::new(AtomicU64::new(0));
            *watch = Arc::downgrade(&publication);
            publication
        });
        let observed = publication.load(Ordering::Acquire);
        Subscription {session,cursor,publication,observed,source:Arc::downgrade(&self.0)}
    }

    pub(super) fn published(&self, session: &str) {
        {
            let watches = self.0.publications.lock().unwrap_or_else(|e|e.into_inner());
            let Some(publication) = watches.get(session).and_then(Weak::upgrade) else {return};
            publication.fetch_add(1,Ordering::Release);
        }
        self.wake();
    }
    pub(crate) fn snapshot(&self)->serde_json::Value {super::domains::snapshot(&self.0.quota)}
    fn reserve(&self,bytes:usize)->bool {
        self.0.bytes.try_update(Ordering::Relaxed,Ordering::Relaxed,|used| {
            used.checked_add(bytes).filter(|total|*total<=QUEUE)
        }).is_ok()
    }
    pub fn emit(&self,work:Work,predecessor:Option<Arc<super::worker_io::Publication>>)->Emit {
        let queue=self.clone();let sequence=AtomicU64::new(0);let accepted=AtomicU64::new(0);let serial=Mutex::new(());
        let publish=move |queue:&Progress,work:&Work,event:crate::event_view::EventView<'_>,committed:bool| {
            if committed && predecessor.as_ref().is_some_and(|job|!job.finished()) {queue.published(&work.session);}
            let file_notice = matches!(event, crate::event_view::EventView::StoredMessageEnd {..});
            let _serial = if file_notice {
                serial.lock().unwrap_or_else(|error| error.into_inner())
            } else if let Ok(guard) = serial.try_lock() {
                guard
            } else {
                sequence.fetch_add(1,Ordering::Relaxed);
                return;
            };
            let seq=sequence.fetch_add(1,Ordering::Relaxed).saturating_add(1);
            if !queue.0.interested.load(Ordering::Relaxed) {return;}
            let prior=accepted.load(Ordering::Relaxed);
            #[derive(serde::Serialize)]
            struct WorkView<'a> {boot:&'a str,dispatch:u64,generation:u64,operation:&'a str,session:&'a str}
            #[derive(serde::Serialize)]
            struct Envelope<'a> {event:crate::event_view::EventView<'a>,gap_before:u64,stream_seq:u64,
                #[serde(skip_serializing_if="Option::is_none")] published_after:Option<i64>,
                #[serde(rename="type")]kind:&'static str,version:u8,work:WorkView<'a>}
            let published=match event {
                crate::event_view::EventView::PublishedReply {session,admission,after,..}
                | crate::event_view::EventView::StoredMessageEnd {published:Some((session,admission,after)),..}
                    if session==work.session && admission==work.operation=>Some(after),
                _=>None,
            };
            let mut message=Envelope {event,gap_before:seq.saturating_sub(prior).saturating_sub(1),stream_seq:seq,
                published_after:published,
                kind:"provisional",version:1,work:WorkView {boot:&work.boot,dispatch:work.dispatch,generation:work.generation,operation:&work.operation,session:&work.session}};
            let limit=if matches!(event,crate::event_view::EventView::CommittedReply {..}) {QUEUE} else {FRAME};
            let committed_hint=|| {
                let hint=serde_json::json!({"type":"provisional","version":1,"work":message.work,
                    "event":{"type":"reply_committed"},"stream_seq":seq,"gap_before":seq.saturating_sub(prior).saturating_sub(1)});
                crate::bounded_json::encode_line_exact(&hint,FRAME,queue.0.quota.clone())
            };
            let (wire,full)=match crate::bounded_json::encode_line_exact(&message,limit,queue.0.quota.clone()) {
                Ok(wire)=>(wire,true),
                Err(_) if committed=>{
                    let Ok(wire)=committed_hint() else{return;};
                    (wire,true)
                }
                Err(_) if published.is_some()=>{
                    queue.published(&work.session);
                    message.published_after=None;
                    match crate::bounded_json::encode_line_exact(&message,FRAME,queue.0.quota.clone()) {
                        Ok(wire)=>(wire,true),
                        Err(_)=>{
                            let pointer=serde_json::json!({"type":"provisional","version":1,"work":message.work,
                                "event":{"type":"reply_published"},"stream_seq":seq,"gap_before":seq.saturating_sub(prior)});
                            let Ok(wire)=crate::bounded_json::encode_line_exact(&pointer,FRAME,queue.0.quota.clone()) else{return;};
                            (wire,false)
                        }
                    }
                }
                Err(_)=>return,
            };
            let mut frame=if committed && wire.len()>FRAME {
                match committed_hint() {
                    Ok(hint)=>Frame {data:Arc::new(wire),hint:Some(Arc::new(hint))},
                    Err(_)=>{
                        drop(wire);
                        let Ok(hint)=committed_hint() else{return;};
                        Frame {data:Arc::new(hint),hint:None}
                    }
                }
            } else {Frame {data:Arc::new(wire),hint:None}};
            if !queue.reserve(frame.queued_bytes()) {
                let Some(hint)=frame.hint() else{return;};
                if !queue.reserve(hint.queued_bytes()) {return;}
                frame=hint;
            }
            let item=Item {session:work.session.clone(),dispatch:work.dispatch,
                prior:predecessor.as_ref().filter(|job|!job.finished()).cloned(),wire:frame};
            if let Err(error)=queue.0.sender.send(item) {
                queue.0.bytes.fetch_sub(error.0.wire.queued_bytes(),Ordering::Relaxed);
                return;
            }
            if full {accepted.store(seq,Ordering::Relaxed);}
            queue.wake();
        };
        Emit::new(move |event| {
            let committed=event.committed_route();
            if committed.is_some_and(|(s,a,_)|s!=work.session || a!=work.operation) {return;}
            publish(&queue,&work,event,committed.is_some());
            if let Some((_,_,bytes))=committed.filter(|(_,_,bytes)|*bytes>=super::wal_maintenance::LARGE_REPLY_BYTES) {
                if let Some(checkpoint)=queue.0.checkpoint.upgrade(){checkpoint.request(bytes);}
            }
        })
    }
    pub(crate) fn drain_frames(&self,interested:bool)->Vec<(String,Frame)> {
        self.0.interested.store(interested,Ordering::Relaxed);
        let mut result=Vec::new();let Ok(mut inbox)=self.0.inbox.try_lock() else {return result;};
        let Inbox {incoming,items}=&mut *inbox;
        if !interested {
            let bytes=items.drain(..).chain(incoming.try_iter()).map(|item|item.wire.queued_bytes()).sum();
            self.0.bytes.fetch_sub(bytes,Ordering::Relaxed);
            return result;
        }
        for item in incoming.try_iter() {
            if let Some(index)=items.iter().position(|other|other.session==item.session && other.dispatch>item.dispatch) {
                items.insert(index,item);
            } else {items.push_back(item);}
        }
        for _ in 0..8 {
            let Some(index)=items.iter().position(|item|item.prior.as_ref().is_none_or(|job|job.finished())) else {break;};
            let item=items.remove(index).unwrap();
            self.0.bytes.fetch_sub(item.wire.queued_bytes(),Ordering::Relaxed);
            result.push((item.session,item.wire));
        }
        if result.len()==8 && !items.is_empty() {self.wake();}
        result
    }
}

