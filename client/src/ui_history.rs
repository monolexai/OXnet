use crate::{err,wire,Client,Result};
use base64::{engine::general_purpose::STANDARD,Engine};
use serde_json::{json,Value};
use std::{collections::{HashMap,HashSet},io::{BufWriter,Write},path::Path};

fn save_export(path: &Path, write: impl FnOnce(&mut dyn Write) -> Result<()>) -> Result<()> {
    let mut file = tempfile::NamedTempFile::new_in(path.parent().unwrap_or(Path::new(".")))?;
    {
        let mut out = BufWriter::new(file.as_file_mut());
        write(&mut out)?;
        out.flush()?;
    }
    file.as_file().sync_all()?;
    file.persist_noclobber(path)?;
    Ok(())
}

fn append_part(page: &Value, bytes: &mut Vec<u8>) -> Result<bool> {
    let start = bytes.len();
    if let Some(encoded) = page["entryPartLz4"].as_str() {
        let block = STANDARD.decode(encoded)?;
        bytes.resize(start + wire::LIMIT / 2, 0);
        let size = lz4_flex::block::decompress_into(&block, &mut bytes[start..])?;
        bytes.truncate(start + size);
    } else if let Some(encoded) = page["entryPart"].as_str() {
        STANDARD.decode_vec(encoded, bytes)?;
    }
    Ok(bytes.len() > start)
}

fn tree_preview(entry: &Value) -> Value {
    let message = &entry["message"];
    let content = &message["content"];
    let text = content[0]["text"].as_str().or_else(|| content.as_str()).unwrap_or("");
    let preview: String = text.chars().take(40).collect();
    json!({"id":entry["id"],"parentId":entry["parentId"],"type":entry["type"],
        "timestamp":entry["timestamp"],"preview":true,
        "message":{"role":message["role"],"toolName":message["toolName"],
            "toolCallId":message["toolCallId"],"content":[{"type":"text","text":preview}]}})
}

fn last_assistant_text(entries:&[Value],leaf:Option<&str>)->Result<Option<String>> {
    let mut nodes=HashMap::new();
    for entry in entries {
        let Some(id)=entry["id"].as_str() else {continue};
        if nodes.insert(id,entry).is_some(){return Err(err("duplicate history entry identity"));}
    }
    let mut cursor=leaf;let mut seen=HashSet::new();let mut answer=None;
    while let Some(id)=cursor {
        if !seen.insert(id){return Err(err("history contains a cycle"));}
        let Some(entry)=nodes.get(id) else {break};
        if answer.is_none() && entry["type"]=="message" && entry["message"]["role"]=="assistant" {
            let content=&entry["message"]["content"];
            answer=Some(if let Some(text)=content.as_str(){text.to_owned()}else{
                content.as_array().into_iter().flatten().filter(|block|block["type"]=="text")
                    .filter_map(|block|block["text"].as_str()).collect::<String>()
            });
        }
        cursor=entry["parentId"].as_str();
    }
    Ok(answer)
}
impl Client {
    fn with_history_snapshot<T>(&mut self, mut read: impl FnMut(&mut Self, &Value) -> Result<T>) -> Result<T> {
        loop {
            let snapshot = self.snapshot()?;
            match read(self, &snapshot) {
                Err(e) if wire::refusal(e.as_ref()) == Some("stale") => continue,
                result => return result,
            }
        }
    }

    fn visit_history(&mut self, snapshot: &Value, mut visit: impl FnMut(Value, bool) -> Result<()>) -> Result<()> {
        let revision = snapshot["history_revision"].as_i64().ok_or_else(|| err("host snapshot named no history revision"))?;
        let mut after = 0i64;
        let mut partial = Vec::new();
        loop {
            let mut request = json!({"type":"get_history","session":self.session,"revision":revision,
                "after":after,"limit":32,"lz4":true});
            if !partial.is_empty() { request["offset"] = json!(partial.len()); }
            let mut page = self.wire.call(request)?;
            if append_part(&page, &mut partial)? {
                if page["moreParts"] == true { continue; }
                let entry = serde_json::from_slice(&partial)?;
                partial.clear();
                visit(entry, true)?;
                after += 1;
            } else {
                let Value::Array(entries) = page["entries"].take() else { break };
                if entries.is_empty() { break; }
                for entry in entries {
                    visit(entry, false)?;
                    after += 1;
                }
            }
            if page["nextAfter"].is_null() { break; }
        }
        Ok(())
    }

    pub(crate) fn history_entries(&mut self, preview: bool) -> Result<(Vec<Value>, Option<String>)> {
        self.with_history_snapshot(|client, snapshot| {
            let mut entries = Vec::new();
            client.visit_history(snapshot, |entry, fragmented| {
                entries.push(if preview && fragmented { tree_preview(&entry) } else { entry });
                Ok(())
            })?;
            Ok((entries, snapshot["history_head"]["leaf_id"].as_str().map(str::to_owned)))
        })
    }

    pub(crate) fn last_committed_assistant_text(&mut self)->Result<Value> {
        let (entries,leaf)=self.history()?;
        Ok(json!({"text":last_assistant_text(&entries,leaf.as_deref())?}))
    }
    pub(crate) fn import_archive(&mut self,q:&Value)->Result<Value> {
        let input=q["inputPath"].as_str().filter(|s|!s.is_empty()).ok_or_else(||err("inputPath required"))?;
        let path=Path::new(input);let path=if path.is_absolute(){path.to_path_buf()}else{self.cwd.join(path)};
        let target=uuid::Uuid::new_v4().to_string();let writer=self.writer()?;
        self.wire.call(json!({"type":"import_session","writer":writer,"target":target,"input_path":path,"cwd":q["cwd"]}))
            .map_err(|error|err(format!("import {target}: {error}; inspect this ID before retrying")))?;
        self.ui_switch_session(&target)
    }
    pub(crate) fn label_history(&mut self,q:&Value)->Result<Value> {
        let entry=q["entryId"].as_str().ok_or_else(||err("entryId required"))?;
        let label=q["label"].as_str().ok_or_else(||err("label required"))?;
        let writer=self.writer()?;
        self.wire.call(json!({"type":"set_entry_label","writer":writer,"session":self.session,"entry":entry,"label":label}))
    }
    pub(crate) fn export_archive(&mut self,q:&Value)->Result<Value> {
        let default=format!("session-{}.jsonl",self.session);let requested=q["outputPath"].as_str().unwrap_or(&default);
        if requested.is_empty(){return Err(err("outputPath is empty"));}
        let path=Path::new(requested);let path=if path.is_absolute(){path.to_path_buf()}else{self.cwd.join(path)};
        self.with_history_snapshot(|client, snapshot| {
            let mut header = snapshot["history_head"]["header"].clone();
            if !header.is_object() {return Err(err("archive header missing"));}
            let metadata = &snapshot["metadata"];
            header["oxv1Archive"] = json!({"version":1,"leafId":snapshot["history_head"]["leaf_id"],"metadata":{
                "provider":metadata["provider"],"model":metadata["model"],
                "thinking":metadata["thinking"],"title":metadata["title"]}});
            save_export(&path, |out| {
                serde_json::to_writer(&mut *out, &header)?;
                out.write_all(b"\n")?;
                client.visit_history(snapshot, |entry, _| {
                    serde_json::to_writer(&mut *out, &entry)?;
                    out.write_all(b"\n")?;
                    Ok(())
                })
            })
        })?;
        Ok(json!({"path":path,"archive":true,"allBranches":true}))
    }
    pub(crate) fn rewind_history(&mut self,q:&Value)->Result<Value> {
        let turn=match q.get("turn") {
            None|Some(Value::Null)=>None,
            Some(value)=>Some(value.as_u64().filter(|n|*n>0).ok_or_else(||err("turn must be a positive number"))?),
        };
        let writer=self.writer()?;
        self.wire.call(json!({"type":"rewind_session","writer":writer,"session":self.session,"turn":turn}))
    }
    pub(crate) fn rewind_exact_history(&mut self, q: &Value) -> Result<Value> {
        let entry_id = q["entryId"]
            .as_str()
            .filter(|id| !id.is_empty())
            .ok_or_else(|| err("rewind_exact requires entryId"))?;
        let (entries, leaf) = self.history()?;
        let mut by_id = HashMap::with_capacity(entries.len());
        for entry in &entries {
            if let Some(id) = entry["id"].as_str() {
                by_id.insert(id, entry);
            }
        }
        let mut users = Vec::new();
        let mut seen = HashSet::new();
        let mut cursor = leaf.as_deref();
        while let Some(id) = cursor {
            if !seen.insert(id) {
                break;
            }
            let Some(entry) = by_id.get(id) else { break };
            if entry["type"] == "message" && entry["message"]["role"] == "user" {
                users.push(id);
            }
            cursor = entry["parentId"].as_str();
        }
        users.reverse();
        let pos = users
            .iter()
            .position(|id| *id == entry_id)
            .ok_or_else(|| err("Selected native turn is no longer on the active branch"))?;
        let writer = self.writer()?;
        self.wire.call(json!({
            "type": "rewind_session",
            "writer": writer,
            "session": self.session,
            "turn": (pos + 1) as u64,
        }))
    }
    pub(crate) fn export_history(&mut self,q:&Value)->Result<Value> {
        let (entries,leaf)=self.history()?;
        let default=format!("session-{}.html",self.session);
        let requested=q["outputPath"].as_str().unwrap_or(&default);
        if requested.is_empty() {return Err(err("export path is empty"));}
        let requested=Path::new(requested);
        let path=if requested.is_absolute(){requested.to_path_buf()}else{self.cwd.join(requested)};
        let header = json!({ "id": self.session });
        save_export(&path, |out| {
            crate::session_html::write_html(out, &header, leaf.as_deref(), None, None,
                |visit| entries.iter().try_for_each(visit))?;
            Ok(())
        })?;
        Ok(json!({"path":path}))
    }
    pub(crate) fn name_history(&mut self,q:&Value)->Result<Value> {
        let name=q["name"].as_str().ok_or_else(||err("name required"))?;
        let writer=self.writer()?;
        self.wire.call(json!({"type":"set_session_name","writer":writer,"session":self.session,"name":name}))?;
        Ok(json!({}))
    }
    pub(crate) fn clone_history(&mut self)->Result<String> {
        let target=uuid::Uuid::new_v4().to_string();let writer=self.writer()?;
        self.wire.call(json!({"type":"clone_session","writer":writer,"session":self.session,"target":target}))
            .map_err(|error|if crate::wire::refusal(error.as_ref())==Some("busy") {error} else {err(format!("clone {target}: {error}; inspect this ID before retrying"))})?;
        Ok(target)
    }
}
