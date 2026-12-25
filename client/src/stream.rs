use crate::{wire::Wire, Result, Sink};
use ox_wire::ui::OutboundSignal;
use serde_json::{json, Value};
use std::{path::Path, sync::{Arc, OnceLock, atomic::{AtomicBool, Ordering}, mpsc}, thread};
pub(super) type Wake = Arc<OnceLock<std::sync::Weak<mpsc::SyncSender<crate::Event>>>>;
const FRAMES: usize = 256;
pub struct Stream {
    frames: mpsc::Receiver<Value>,
    notified: Arc<AtomicBool>,
    reader: Option<thread::JoinHandle<()>>,
    work: Option<String>,
    dispatch: Option<(String, u64)>,
    open: bool,
    seq: u64,
    quiet: bool,
    ended: bool,
    tool_arguments: Vec<(String, String, usize)>,
    live: crate::live::Live,
    last_assistant_entry: Option<String>,
    completed_reply: Option<Value>,
    settled_dispatch: Option<(String, u64)>,
    committed_cursor: u64,
    committed_page: Option<(u64,Value)>,
    retry_open: Option<u64>,
    compaction_open: Option<String>,
    connection: Option<ox_native::UnixStream>,
}
impl Drop for Stream {
    fn drop(&mut self) {
        if let Some(connection) = self.connection.take() {
            let _ = connection.shutdown(std::net::Shutdown::Both);
        }
    }
}
impl Stream {
    pub fn subscribe(socket: &Path, session: &str, after: u64, wake: &Wake) -> Result<Self> {
        let mut wire = Wire::connect(socket)?;
        wire.call(json!({"type":"attach","session":session}))?;
        let first=wire.call(json!({"type":"subscribe","session":session,"after":after}))?;
        let connection = wire.handle()?;
        let _ = connection.set_read_timeout(None);
        let (frames, arrived) = mpsc::sync_channel(FRAMES);
        let mut stream = Self::over(arrived);
        stream.committed_cursor=after;
        stream.remember_page(first);
        let notified = stream.notified.clone();
        let wake = wake.clone();
        stream.reader = Some(thread::spawn(move || read(wire, &frames, &wake, &notified)));
        stream.connection = Some(connection);
        Ok(stream)
    }
    pub(crate) fn closed(&self) -> bool {
        self.reader.as_ref().is_some_and(thread::JoinHandle::is_finished)
    }
    pub(crate) fn over(frames: mpsc::Receiver<Value>) -> Self {
        Self {
            frames,
            notified: Arc::new(AtomicBool::new(false)),
            reader: None,
            work: None,
            dispatch: None,
            open: false,
            seq: 0,
            quiet: false,
            ended: false,
            tool_arguments: Vec::new(),
            live: Default::default(),
            last_assistant_entry: None,
            completed_reply: None,
            settled_dispatch: None,
            committed_cursor: 0,
            committed_page: None,
            retry_open: None,
            compaction_open: None,
            connection: None,
        }
    }
    pub fn drain(&mut self, sink: &mut Sink) -> Result<()> {
        self.drain_pending(sink, None).map(|_| ())
    }
    pub fn drain_pending(&mut self, sink: &mut Sink, pending: Option<&str>) -> Result<bool> {
        self.notified.store(false, Ordering::Release);
        let mut check = false;
        for _ in 0..FRAMES {
            let Ok(mut frame) = self.frames.try_recv() else {
                break;
            };
            if let Some(op) = pending {
                check |= match frame["type"].as_str() {
                    Some("provisional") => frame["work"]["operation"] == op
                        && (matches!(frame["event"]["type"].as_str(),Some("reply_committed" | "reply_published" | "reply_lookup")) || (frame["event"]["type"] == "message_end"
                        && frame["event"]["message"]["role"] == "assistant")),
                    Some("committed") => frame["result"]["events"].as_array().is_some_and(|events| events.iter().any(|event| {
                        let reference = &event["reference"];
                        event["kind"] == "admission" && reference["operation"] == op
                            && matches!(reference["kind"].as_str(), Some("completed" | "stopped" | "cancelled"))
                    })),
                    _ => false,
                };
            }
            if frame["type"]=="committed" {
                self.remember_page(frame["result"].take());
            } else {
                self.frame(&frame, sink)?;
            }
        }
        Ok(check)
    }
    fn remember_page(&mut self, page:Value) {
        if let Some(next)=page["next_cursor"].as_u64().filter(|next|*next>self.committed_cursor) {
            self.committed_page=Some((self.committed_cursor,page));
            self.committed_cursor=next;
        }
    }

    pub fn page_after(&mut self, cursor:u64)->Option<Value> {
        let (after,mut page)=self.committed_page.take()?;
        if cursor<after || cursor>=self.committed_cursor {return None;}
        if cursor>after {
            page["events"].as_array_mut()?.retain(|row|row["event_seq"].as_u64().is_some_and(|seq|seq>cursor));
        }
        Some(page)
    }
    fn frame(&mut self, frame: &Value, sink: &mut Sink) -> Result<()> {
        if frame["type"] != "provisional" {
            return Ok(());
        }
        if let Some((boot, through)) = &self.settled_dispatch {
            if frame["work"]["boot"] == boot.as_str()
                && frame["work"]["dispatch"].as_u64().is_some_and(|dispatch| dispatch <= *through) {
                return Ok(());
            }
        }
        let Some(work) = frame["work"]["operation"].as_str() else {
            return Ok(());
        };
        if self.work.as_deref() != Some(work) {
            self.close_maintenance(sink,"operation stream changed")?;
            self.work = Some(work.to_owned());
            self.dispatch = None;
            self.open = false;
            self.ended = false;
            self.live = Default::default();
            self.last_assistant_entry = None;
            self.completed_reply = None;
        }
        let dispatch = frame["work"]["boot"].as_str().map(str::to_owned).zip(frame["work"]["dispatch"].as_u64());
        if self.dispatch.is_none() || self.dispatch != dispatch {
            self.dispatch = dispatch;
            self.seq = 0;
            self.quiet = self.ended;
        }
        let Some(seq) = frame["stream_seq"].as_u64().filter(|seq| *seq > 0) else {
            self.quiet = true;
            self.close_maintenance(sink,"operation stream sequence was invalid")?;
            return Ok(());
        };
        let lost = frame["gap_before"].as_u64().unwrap_or_default() > 0
            || (self.seq != 0 && seq != 1 && seq != self.seq.saturating_add(1));
        self.seq = seq;
        self.quiet = if seq == 1 { self.ended } else { self.quiet || lost };
        let event = &frame["event"];
        let role = event["message"]["role"].as_str();
        if event["type"] == "message_start" && role == Some("assistant") {
            self.quiet = self.ended;
        }
        if self.quiet {
            self.close_maintenance(sink,"operation stream lost lifecycle evidence")?;
            return Ok(());
        }
        if crate::ui_bash::stream_event(event,sink)? {return Ok(());}
        if self.maintenance_event(event,sink)? {return Ok(());}
        self.live.receive(event);
        match event["type"].as_str() {
            Some("message_start") if role == Some("assistant") => {
                self.end_open(sink)?;
                self.open = true;
                self.tool_arguments.clear();
                sink.signal(&OutboundSignal::MessageStart)
            }
            Some("message_update") if matches!(
                event["assistantMessageEvent"]["type"].as_str(),
                Some("toolcall_start" | "toolcall_delta")
            ) => self.tool_argument(&event["assistantMessageEvent"], sink),
            Some("message_update") if matches!(
                event["assistantMessageEvent"]["type"].as_str(),
                Some("text_delta" | "thinking_delta")
            ) => {
                if !self.open {
                    self.open = true;
                    sink.signal(&OutboundSignal::MessageStart)?;
                }
                sink.emit(event)
            }
            Some("reply_committed") if role==Some("assistant") && event["operationId"]==work && event["session"]==frame["work"]["session"] => {
                if let (Some(id),Some(revision),Some(after),Some(execution))=(event["historyEntryId"].as_str(),
                    event["historyRevision"].as_i64(),event["after"].as_i64(),event["executionId"].as_str()) {
                    let receipt=json!({"operationId":work,"executionId":execution,"state":"completed",
                        "completionEntry":{"id":id,"revision":revision,"after":after}});
                    if !self.delivered_entry(work,id) { self.complete_message(work,&receipt,&event["message"],sink)?; }
                    self.completed_reply=Some(receipt);
                }
                Ok(())
            }
            Some("message_end") if role == Some("assistant") => {
                self.open = false;
                let delivered = event["historyEntryId"].as_str().is_some_and(|id|self.delivered_entry(work,id));
                self.last_assistant_entry = event["historyEntryId"].as_str().map(str::to_owned);
                if let Some(after)=frame["published_after"].as_i64().filter(|after|*after>=0) {
                    if let (Some(id),Some(revision),Some(execution))=(event["historyEntryId"].as_str(),
                        event["historyRevision"].as_i64(),event["executionId"].as_str()) {
                        self.completed_reply=Some(json!({"operationId":work,"executionId":execution,"state":"completed",
                            "completionEntry":{"id":id,"revision":revision,"after":after}}));
                    }
                }
                if delivered {Ok(())} else {sink.emit(event)}
            }
            Some("message_start" | "message_end") if role == Some("user") => {
                self.end_open(sink)?;
                sink.emit(event)
            }
            Some("tool_execution_start" | "tool_execution_update" | "tool_execution_end") => {
                self.end_open(sink)?;
                sink.emit(event)
            }
            Some("hook_start" | "hook_completed" | "hook_error" | "thinking_resolved") => sink.emit(event),
            Some("language_server") => sink.note(event["text"].as_str().unwrap_or_default()),
            _ => Ok(()),
        }
    }
    fn tool_argument(&mut self, event: &Value, sink: &mut Sink) -> Result<()> {
        let id = event["id"].as_str().unwrap_or("");
        if event["type"] == "toolcall_start" {
            self.tool_arguments.push((id.to_owned(), event["toolName"].as_str().unwrap_or("").to_owned(), 0));
        }
        let Some((id, name, sent)) = self.tool_arguments.iter_mut().find(|(known, _, _)| known == id) else {
            return Ok(());
        };
        let delta = event["delta"].as_str().unwrap_or("");
        let offset = std::mem::replace(sent, *sent + delta.len());
        sink.emit(&json!({"type":"tool_argument_preview","tool_call_id":id,"tool_name":name,
            "field":"arguments","offset":offset,"delta":delta}))
    }

    pub fn live(&self) -> Option<Value> {
        self.work.as_deref().filter(|_| !self.quiet).and_then(|work| self.live.value(work))
    }

    pub fn asks(&self) -> bool {
        !self.quiet && self.live.asks()
    }

    pub fn delivered_entry(&self, work: &str, entry: &str) -> bool {
        self.work.as_deref() == Some(work) && self.last_assistant_entry.as_deref() == Some(entry)
    }

    pub fn has_assistant_entry(&self, work: &str) -> bool {
        self.work.as_deref() == Some(work) && self.last_assistant_entry.is_some()
    }

    pub fn completion_receipt(&mut self, work: &str) -> Option<Value> {
        if self.quiet || self.work.as_deref()!=Some(work) {return None;}
        self.completed_reply.take().filter(|receipt|self.last_assistant_entry.as_deref()==receipt["completionEntry"]["id"].as_str())
    }

    pub fn complete_message(&mut self, work: &str, receipt: &Value, message: &Value, sink: &mut Sink) -> Result<()> {
        let entry = &receipt["completionEntry"];
        sink.emit(&json!({
            "type": "message_end", "message": message, "executionId": receipt["executionId"],
            "historyRevision": entry["revision"], "historyEntryId": entry["id"],
        }))?;
        self.open = false;
        self.work = Some(work.to_owned());
        self.last_assistant_entry = entry["id"].as_str().map(str::to_owned);
        Ok(())
    }

    fn end_open(&mut self, sink: &mut Sink) -> Result<()> {
        if std::mem::take(&mut self.open) {
            sink.signal(&OutboundSignal::MessageEnd)?;
        }
        Ok(())
    }
    pub fn settled(&mut self, work: &str, receipt: &Value, reason: &str, sink: &mut Sink) -> Result<()> {
        self.close_maintenance(sink,reason)?;
        let route = &receipt["executionParameters"]["workerExecution"]["work"];
        if let (Some(boot), Some(dispatch)) = (route["boot"].as_str(), route["dispatch"].as_u64()) {
            self.settled_dispatch = Some((boot.to_owned(), dispatch));
        }
        self.work = Some(work.to_owned());
        self.seq = 0;
        self.quiet = true;
        self.ended = true;
        if std::mem::take(&mut self.open) {
            sink.signal(&OutboundSignal::MessageEnd)?;
        }
        Ok(())
    }
    fn maintenance_event(&mut self,event:&Value,sink:&mut Sink)->Result<bool> {
        let Some(kind)=event["type"].as_str() else {return Ok(false);};
        let valid=match kind {
            "auto_retry_start"=>event["attempt"].as_u64().is_some() && event["maxAttempts"].as_u64().is_some()
                && event["delayMs"].as_u64().is_some() && event["errorMessage"].is_string(),
            "auto_retry_end"=>event["success"].is_boolean() && event["attempt"].as_u64().is_some(),
            "compaction_start"=>matches!(event["reason"].as_str(),Some("threshold"|"overflow")),
            "compaction_end"=>matches!(event["reason"].as_str(),Some("threshold"|"overflow"))
                && event["aborted"].is_boolean() && event["willRetry"].is_boolean()
                && (event["result"].is_null() || (event["result"]["summary"].is_string()
                    && event["result"]["firstKeptEntryId"].is_string() && event["result"]["tokensBefore"].as_u64().is_some())),
            _=>return Ok(false),
        };
        if !valid {return Ok(true);}
        match kind {
            "auto_retry_start"=>self.retry_open=event["attempt"].as_u64(),
            "auto_retry_end"=>self.retry_open=None,
            "compaction_start"=>self.compaction_open=event["reason"].as_str().map(str::to_owned),
            "compaction_end"=>self.compaction_open=None,
            _=>unreachable!(),
        }
        sink.emit(event)?;Ok(true)
    }
    fn close_maintenance(&mut self,sink:&mut Sink,reason:&str)->Result<()> {
        if let Some(attempt)=self.retry_open.take() {
            sink.emit(&json!({"type":"auto_retry_end","success":false,"attempt":attempt,"finalError":reason}))?;
        }
        if let Some(compaction_reason)=self.compaction_open.take() {
            sink.emit(&json!({"type":"compaction_end","reason":compaction_reason,"aborted":true,"willRetry":false,"result":null,"errorMessage":reason}))?;
        }
        Ok(())
    }
}
fn read(mut wire: Wire, frames: &mpsc::SyncSender<Value>, wake: &Wake, notified: &AtomicBool) {
    loop {
        match wire.listen() {
            Ok(Some(frame)) => {
                if frame["type"] == "resync_required" || frames.send(frame).is_err() {
                    return;
                }
                if let Some(sender) = wake.get().and_then(std::sync::Weak::upgrade) {
                    if !notified.swap(true, Ordering::AcqRel) {
                        let _ = sender.try_send(crate::Event::StreamReady);
                    }
                }
            }
            Ok(None) => {}
            Err(_) => return,
        }
    }
}

