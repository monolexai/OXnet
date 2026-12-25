use crate::{err,Client,Result};
use serde_json::{Value,json};

fn entries(rows:&Value)->Option<Vec<(String,String)>> {
    Some(rows.as_array()?.iter().filter_map(|row|Some((row["id"].as_str()?.to_owned(),row["text"].as_str()?.to_owned()))).collect())
}

type Rows=Vec<(String,String)>;
type FollowRows=std::collections::VecDeque<(String,String)>;

fn settled_update(snapshot:&Value,revision:&mut u64)->Option<(Rows,FollowRows,crate::OutboundSignal)> {
    let steering=entries(&snapshot["steeringEntries"])?;
    let follow:FollowRows=entries(&snapshot["followUpEntries"])?.into();
    *revision=revision.saturating_add(1);
    let signal=crate::OutboundSignal::QueueUpdate {revision:crate::SignalField::Present(*revision),
        steering:steering.iter().map(|(_,text)|text.clone()).collect(),follow_up:follow.iter().map(|(_,text)|text.clone()).collect()};
    Some((steering,follow,signal))
}

fn restored_drafts(result:&mut Value) {
    let (steering,follow_up)={
        let removed=&result["clearedEntries"];
        let drafts=|key:&str|->Vec<ox_queue::Draft> {
            removed[key].as_array().into_iter().flatten().filter_map(|row|{
                let text=row["text"].as_str()?.to_owned();
                let images=row["images"].as_array().into_iter().flatten().filter_map(|image|{
                    Some(json!({"type":"image","data":image["data"].as_str()?,
                        "mimeType":image["mime_type"].as_str()?}))
                }).collect();
                Some(ox_queue::Draft {text,images})
            }).collect()
        };
        (drafts("steering"),drafts("followUp"))
    };
    let receipt=ox_queue::cleared(&steering,&follow_up,0);
    for key in ["steering","followUp","steeringImages","followUpImages"] {
        match receipt.get(key) {
            Some(value)=>result[key]=value.clone(),
            None=>{if let Some(object)=result.as_object_mut() {object.remove(key);}}
        }
    }
}

impl Client {
    pub(crate) fn settled_queue(&mut self)->Option<crate::OutboundSignal> {
        if self.steering.is_empty() {return None;}
        let writer=self.writer().ok()?;
        let snapshot=self.wire.call(json!({"type":"submit_queued","writer":writer})).ok()?;
        let (steering,follow,signal)=settled_update(&snapshot,&mut self.queue_revision)?;
        self.steering=steering;self.follow_ups=follow;
        Some(signal)
    }
    pub(crate) fn read_queue(&mut self) {
        let Ok(snapshot)=self.wire.call(json!({"type":"get_queue","session":self.session})) else {return;};
        if let Some((steering,mut follow,_))=settled_update(&snapshot,&mut self.queue_revision) {
            follow.retain(|(operation,_)|self.pending.as_ref()!=Some(operation));
            self.steering=steering;self.follow_ups=follow;
        }
    }
    pub(crate) fn send_left(&mut self,sink:&mut crate::Sink)->Result<()> {
        if self.steering.is_empty() || !self.follow_ups.is_empty() || !self.admitted.is_empty()
            || !self.steering.iter().all(|(steer,_)|self.typed.contains(steer)) {return Ok(());}
        let left=self.ui_queue_command(&json!({"type":"clear_queue"}))?;
        for (index,text) in left["steering"].as_array().into_iter().flatten().filter_map(Value::as_str).enumerate() {
            let images=left["steeringImages"][index].as_array().cloned().unwrap_or_default();
            if let Err(error)=self.command(&json!({"type":"submit_queued","followUp":true,"message":text,"images":images}),sink) {
                sink.note(format!("Not sent ({error}): {text}"))?;
            }
        }
        sink.signal(&crate::OutboundSignal::QueueUpdate {revision:crate::SignalField::Present(self.queue_revision),
            steering:self.steering.iter().map(|(_,text)|text.clone()).collect(),follow_up:self.follow_ups.iter().map(|(_,text)|text.clone()).collect()})
    }
    pub(crate) fn ui_queue_command(&mut self,request:&Value)->Result<Value> {
        let mut command=match request["type"].as_str() {
            Some("clear_queue")=>json!({"type":"clear_queue"}),
            Some("set_steering_mode"|"set_follow_up_mode")=>{
                let mode=request["mode"].as_str().filter(|v|matches!(*v,"all"|"one-at-a-time")).ok_or_else(||err("invalid queue mode"))?;
                json!({"type":"set_queue_mode","queue":if request["type"]=="set_steering_mode" {"steering"}else{"follow_up"},"mode":mode})
            },
            _=>return Err(err("unsupported queue command")),
        };
        command["writer"]=self.writer()?;
        let mut result=self.wire.call(command.clone())?;
        while request["type"]=="clear_queue" && result["more"]==true {
            let next=self.wire.call(command.clone())?;
            let mut added=0;
            for key in ["steering","followUp"] {
                if let (Some(all),Some(rows))=(result["clearedEntries"][key].as_array_mut(),next["clearedEntries"][key].as_array()) {
                    added+=rows.len();all.extend(rows.iter().cloned());
                }
            }
            result["more"]=next["more"].clone();
            if added==0 {break;}
        }
        if let (Some(steering),Some(follow))=(result["steeringEntries"].as_array(),result["followUpEntries"].as_array()) {
            let entries=|rows:&Vec<Value>|->Vec<(String,String)> {rows.iter().filter_map(|row|Some((row["id"].as_str()?.into(),row["text"].as_str()?.into()))).collect()};
            let steers=entries(steering);let follows=entries(follow);
            self.steering=steers;self.follow_ups=follows.into();self.queue_moved();
        }
        if request["type"]=="clear_queue" {restored_drafts(&mut result);}
        Ok(result)
    }
}

