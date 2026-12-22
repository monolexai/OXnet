use super::truncate::{truncate_tail_view, TruncationResult, DEFAULT_MAX_BYTES, DEFAULT_MAX_LINES};
use std::fs::{self, File};
use std::io::Write;
use std::path::PathBuf;
use std::os::unix::fs::OpenOptionsExt;
use sha2::{Digest,Sha256};

struct RawChunks {
    owner: Option<std::sync::Arc<oxv1_memory::Quota>>,
    managed: Option<oxv1_memory::OwnedBuffer>,
    legacy: Vec<u8>,
    maximum: usize,
}
impl RawChunks {
    fn into_text(self) -> std::io::Result<monolex_ai::InputText> {
        if let Some(backing)=self.managed {
            oxv1_memory::ChargedText::from_buffer(backing).map(Into::into).map_err(std::io::Error::other)
        } else if let Some(owner)=self.owner {
            oxv1_memory::ChargedText::new(owner,"",1).map(Into::into).map_err(std::io::Error::other)
        } else {String::from_utf8(self.legacy).map(Into::into).map_err(std::io::Error::other)}
    }
    fn new(owner: Option<std::sync::Arc<oxv1_memory::Quota>>, maximum: usize) -> Self {
        Self {owner, managed: None, legacy: Vec::new(), maximum}
    }
    fn bytes(&self) -> &[u8] {
        self.managed.as_ref().map_or(self.legacy.as_slice(), |b| b.as_slice())
    }
    fn clear(&mut self) {
        self.managed = None;
        self.legacy = Vec::new();
    }
    fn append(&mut self, data: &[u8]) -> std::io::Result<()> {
        if data.is_empty() {return Ok(());}
        let next = self.bytes().len().checked_add(data.len())
            .filter(|n| *n <= self.maximum)
            .ok_or_else(|| std::io::Error::other("raw tool output retention limit"))?;
        if let Some(owner) = &self.owner {
            if self.managed.is_none() {
                let mut buffer = oxv1_memory::OwnedBuffer::new(owner.clone(), self.maximum)
                    .map_err(|e| std::io::Error::other(format!("raw tool output quota: {e}")))?;
                buffer.try_reserve_capacity(self.maximum)
                    .map_err(|e| std::io::Error::other(format!("raw tool output allocation: {e}")))?;
                self.managed = Some(buffer);
            }
            self.managed.as_mut().unwrap().try_append(data)
                .map_err(|e| std::io::Error::other(format!("raw tool output append: {e}")))?;
        } else {
            self.legacy.try_reserve_exact(next - self.legacy.len())
                .map_err(|e| std::io::Error::other(format!("raw tool output allocation: {e}")))?;
            self.legacy.extend_from_slice(data);
        }
        Ok(())
    }
}

pub struct OutputChunk { model: RawChunks, presentation: Option<RawChunks> }
impl OutputChunk {
    fn empty()->Self {Self {model:RawChunks::new(None,0),presentation:None}}
    pub(super) fn display(&self)->&str {
        std::str::from_utf8(self.presentation.as_ref().unwrap_or(&self.model).bytes()).expect("display UTF8")
    }
}
impl std::ops::Deref for OutputChunk {
    type Target=str;
    fn deref(&self)->&str {std::str::from_utf8(self.model.bytes()).expect("clean UTF8 only")}
}

fn clean_chunk(owner:Option<std::sync::Arc<oxv1_memory::Quota>>,text:&str)->std::io::Result<OutputChunk> {
    let mut stripped=RawChunks::new(owner.clone(),text.len());
    if stripped.owner.is_none() {stripped.legacy.try_reserve_exact(text.len()).map_err(std::io::Error::other)?;}
    super::ansi::strip_ansi_to(text,|bytes|stripped.append(bytes))?;
    let limit=stripped.bytes().len().checked_mul(3).ok_or_else(||std::io::Error::other("clean output bound overflow"))?;
    let mut normalized=RawChunks::new(owner.clone(),limit);
    if normalized.owner.is_none() {normalized.legacy.try_reserve_exact(limit).map_err(std::io::Error::other)?;}
    append_lossy(&mut normalized,stripped.bytes())?;
    drop(stripped);
    let text=std::str::from_utf8(normalized.bytes()).expect("normalized UTF8");
    let mut cleaned=RawChunks::new(owner,text.len());
    if cleaned.owner.is_none() {cleaned.legacy.try_reserve_exact(text.len()).map_err(std::io::Error::other)?;}
    for ch in text.chars() {
        let code=ch as u32;
        if ch=='\r' || (code<=0x1f && ch!='\t' && ch!='\n') || (0xfff9..=0xfffb).contains(&code) {continue;}
        let mut bytes=[0;4];cleaned.append(ch.encode_utf8(&mut bytes).as_bytes())?;
    }
    Ok(OutputChunk {model:cleaned,presentation:None})
}

struct RollingTail {
    bytes: RawChunks,
    rolling: usize,
    starts_at_line_boundary: bool,
    rendition: Option<super::presentation::Rendition>,
}
impl RollingTail {
    fn new(owner: Option<std::sync::Arc<oxv1_memory::Quota>>, rolling: usize) -> Self {
        Self {bytes:RawChunks::new(owner,rolling.saturating_mul(2)),rolling,starts_at_line_boundary:true,rendition:None}
    }
    fn text(&self)->&str {std::str::from_utf8(self.bytes.bytes()).expect("only UTF8 slices retained")}
    fn snapshot(&self)->&str {
        let text=self.text();
        if self.starts_at_line_boundary {text} else {text.find('\n').map_or(text,|i|&text[i+1..])}
    }
    fn append(&mut self,text:&str)->std::io::Result<()> {
        if text.is_empty() {return Ok(());}
        let old=self.bytes.bytes();
        let total=old.len().checked_add(text.len()).ok_or_else(||std::io::Error::other("tool tail length overflow"))?;
        if total<=self.bytes.maximum {return self.bytes.append(text.as_bytes());}
        let at=|index:usize|if index<old.len(){old[index]}else{text.as_bytes()[index-old.len()]};
        let mut start=total-self.rolling;
        while start<total && at(start)&0xc0==0x80 {start+=1;}
        let mut rendition=self.rendition;
        if let Some(state)=&mut rendition {
            start=super::presentation::safe_cut(old,text.as_bytes(),start);
            state.advance(&old[..start.min(old.len())],&text.as_bytes()[..start.saturating_sub(old.len())]);
        }
        let boundary=if start==0 {self.starts_at_line_boundary}else{at(start-1)==b'\n'};
        let mut next=RawChunks::new(self.bytes.owner.clone(),self.bytes.maximum);
        if start<old.len() {
            next.append(&old[start..])?;
            next.append(text.as_bytes())?;
        } else {next.append(&text.as_bytes()[start-old.len()..])?;}
        self.bytes=next;self.starts_at_line_boundary=boundary;self.rendition=rendition;Ok(())
    }
}

pub struct OutputSnapshot {
    pub content: monolex_ai::InputText,
    pub truncation: TruncationResult<()>,
    pub full_output_path: Option<String>,
    pub display_content: Option<monolex_ai::InputText>,
    pub display_truncated: bool,
}

pub struct OutputAccumulator {
    max_lines: usize,
    max_bytes: usize,
    temp_file_prefix: String,
    pending: [u8;3],
    pending_len: usize,
    decoder_owner: Option<std::sync::Arc<oxv1_memory::Quota>>,
    decoder_failed: bool,
    raw_chunks: RawChunks,
    tail: RollingTail,
    tail_failed: bool,
    total_raw_bytes: usize,
    total_decoded_bytes: usize,
    completed_lines: usize,
    total_lines: usize,
    current_line_bytes: usize,
    has_open_line: bool,
    finished: bool,
    temp_file_path: Option<PathBuf>,
    temp_file: Option<File>,
    persistence_error: Option<String>,
    raw_hash:Sha256,
    presentation_filter: super::presentation::Filter,
    display_tail: Option<RollingTail>,
    display_bytes: usize,
}

impl OutputAccumulator {
    pub fn new(temp_file_prefix: &str) -> Self {
        let owner=crate::host::worker::request_memory().map(|b|b.quota());
        Self::with_owner(temp_file_prefix,owner)
    }
    fn with_owner(temp_file_prefix:&str,owner:Option<std::sync::Arc<oxv1_memory::Quota>>)->Self {
        let max_bytes = DEFAULT_MAX_BYTES;
        Self {
            max_lines: DEFAULT_MAX_LINES,
            max_bytes,
            temp_file_prefix: temp_file_prefix.to_string(),
            pending: [0;3],
            pending_len:0,
            decoder_owner:owner.clone(),
            decoder_failed:false,
            raw_chunks: RawChunks::new(owner.clone(), max_bytes),
            tail: RollingTail::new(owner,(max_bytes*2).max(1)),
            tail_failed:false,
            total_raw_bytes: 0,
            total_decoded_bytes: 0,
            completed_lines: 0,
            total_lines: 0,
            current_line_bytes: 0,
            has_open_line: false,
            finished: false,
            temp_file_path: None,
            temp_file: None,
            persistence_error: None,
            raw_hash:Sha256::new(),
            presentation_filter:Default::default(),
            display_tail:None,
            display_bytes:0,
        }
    }

    pub fn append(&mut self, data: &[u8]) -> OutputChunk {
        if self.finished {
            return OutputChunk::empty();
        }
        self.total_raw_bytes = self.total_raw_bytes.saturating_add(data.len());
        self.raw_hash.update(data);
        let text = match self.decode_chunk(data, true) {
            Ok(text)=>text,
            Err(error)=>{self.decoder_failed=true;self.pending_len=0;self.fail_persistence(error);return OutputChunk::empty();},
        };
        let cleaned = match self.clean_decoded(&text) {
            Ok(cleaned)=>cleaned,
            Err(error)=>{self.decoder_failed=true;self.pending_len=0;self.fail_persistence(error);return OutputChunk::empty();},
        };
        drop(text);
        if let Err(error)=self.append_display(&cleaned) {self.decoder_failed=true;self.pending_len=0;self.fail_persistence(error);return OutputChunk::empty();}
        self.append_decoded_text(&cleaned);
        if self.temp_file.is_some() || self.should_use_temp_file() {
            self.ensure_temp_file();
            if let Some(f) = self.temp_file.as_mut() {
                if let Err(error)=f.write_all(data) {self.fail_persistence(error);}
            }
        } else if !data.is_empty() && self.persistence_error.is_none() {
            if let Err(error) = self.raw_chunks.append(data) {self.fail_persistence(error);}
        }
        cleaned
    }

    pub fn finish(&mut self) {
        if self.finished {
            return;
        }
        self.finished = true;
        let rest = match self.decode_chunk(&[], false) {
            Ok(text)=>text,
            Err(error)=>{self.decoder_failed=true;self.pending_len=0;self.fail_persistence(error);return;},
        };
        let cleaned=match self.clean_decoded(&rest) {
            Ok(cleaned)=>cleaned,
            Err(error)=>{self.decoder_failed=true;self.pending_len=0;self.fail_persistence(error);return;},
        };
        drop(rest);
        if let Err(error)=self.append_display(&cleaned) {self.decoder_failed=true;self.pending_len=0;self.fail_persistence(error);return;}
        self.append_decoded_text(&cleaned);
        if self.should_use_temp_file() {
            self.ensure_temp_file();
        }
    }

    pub fn snapshot(&mut self, persist_if_truncated: bool) -> std::io::Result<OutputSnapshot> {
        let tail = truncate_tail_view(self.tail.snapshot(), self.max_lines, self.max_bytes);
        let truncated =
            self.total_lines > self.max_lines || self.total_decoded_bytes > self.max_bytes;
        let truncated_by = if truncated {
            tail.truncated_by
                .or(if self.total_decoded_bytes > self.max_bytes {
                    Some("bytes")
                } else {
                    Some("lines")
                })
        } else {
            None
        };
        let mut content=RawChunks::new(self.decoder_owner.clone(),tail.content.len());
        content.append(tail.content.as_bytes())?;
        let mut content=content.into_text()?;
        let mut truncation = tail.map_content(|_|());
        truncation.truncated = truncated;
        truncation.truncated_by = truncated_by;
        truncation.total_lines = self.total_lines;
        truncation.total_bytes = self.total_decoded_bytes;
        truncation.max_lines = self.max_lines;
        truncation.max_bytes = self.max_bytes;
        let display_truncated=self.display_tail.is_some() && (self.total_lines>self.max_lines || self.display_bytes>self.max_bytes);
        if persist_if_truncated && (truncation.truncated || display_truncated) {
            self.ensure_temp_file();
        }
        if self.finished {self.close_temp_file();}
        if let Some(error)=&self.persistence_error {
            let suffix=format!("\n\n[Full output unavailable: {error}]");
            let maximum=content.len().checked_add(suffix.len()).ok_or_else(||std::io::Error::other("tool output length overflow"))?;
            content.try_append(&suffix,maximum).map_err(std::io::Error::other)?;
        }
        let display_content=if self.persistence_error.is_none() && self.total_decoded_bytes!=0 {
            self.display_snapshot()?
        } else {None};
        Ok(OutputSnapshot {
            content,
            truncation,
            full_output_path: self.persistence_error.is_none().then(|| self
                .temp_file_path
                .as_ref()
                .map(|p| p.display().to_string())).flatten(),
            display_content,
            display_truncated,
        })
    }

    fn clean_decoded(&mut self,text:&RawChunks)->std::io::Result<OutputChunk> {
        let input=std::str::from_utf8(text.bytes()).expect("decoded UTF8");
        if !self.presentation_filter.needed(input) {return clean_chunk(self.decoder_owner.clone(),input);}
        let maximum=input.len().checked_mul(3).and_then(|n|n.checked_add(super::presentation::SGR_BYTES))
            .ok_or_else(||std::io::Error::other("presentation chunk bound overflow"))?;
        let mut safe=RawChunks::new(self.decoder_owner.clone(),maximum);let mut sgr=false;
        self.presentation_filter.feed(input,|s,style| {sgr|=style;safe.append(s.as_bytes())})?;
        let mut output=clean_chunk(self.decoder_owner.clone(),std::str::from_utf8(safe.bytes()).expect("safe UTF8"))?;
        if sgr {output.presentation=Some(safe);}
        Ok(output)
    }

    fn append_display(&mut self,chunk:&OutputChunk)->std::io::Result<()> {
        if self.display_tail.is_none() && chunk.presentation.is_some() {
            let mut tail=RollingTail::new(self.decoder_owner.clone(),(self.max_bytes*2).max(1));
            tail.rendition=Some(Default::default());
            tail.append(self.tail.snapshot())?;
            self.display_tail=Some(tail);self.display_bytes=self.total_decoded_bytes;
        }
        if let Some(tail)=&mut self.display_tail {
            let text=chunk.display();tail.append(text)?;
            self.display_bytes=self.display_bytes.saturating_add(text.len());
        }
        Ok(())
    }

    fn display_snapshot(&self)->std::io::Result<Option<monolex_ai::InputText>> {
        let Some(tail)=&self.display_tail else {return Ok(None);};
        let source=tail.text();
        let lines=self.max_lines.saturating_add(usize::from(!self.has_open_line && !source.ends_with('\n')));
        let view=truncate_tail_view(tail.snapshot(),lines,self.max_bytes);
        if view.content.is_empty() {return Ok(None);}
        let offset=view.content.as_ptr() as usize-source.as_ptr() as usize;
        let end=offset+view.content.len();
        let start=super::presentation::safe_cut(source.as_bytes(),&[],offset).min(end);
        let mut rendition=tail.rendition.unwrap_or_default();rendition.advance(&source.as_bytes()[..start],&[]);
        let prefix=rendition.prefix();
        let maximum=prefix.as_str().len().checked_add(end-start).and_then(|n|n.checked_add(4))
            .ok_or_else(||std::io::Error::other("presentation snapshot bound overflow"))?;
        let mut text=RawChunks::new(self.decoder_owner.clone(),maximum);
        text.append(prefix.as_str().as_bytes())?;text.append(&source.as_bytes()[start..end])?;text.append(b"\x1b[0m")?;
        text.into_text().map(Some)
    }

    pub fn close_temp_file(&mut self) {
        if let Some(mut f) = self.temp_file.take() {
            if let Err(error)=f.flush().and_then(|_|f.sync_all()) {self.fail_persistence(error);}
        }
    }

    fn fail_persistence(&mut self,error:std::io::Error) {
        if self.persistence_error.is_none() {
            self.persistence_error=Some(error.to_string().chars().take(256).collect());
        }
        self.temp_file.take();self.raw_chunks.clear();self.display_tail=None;
    }

    pub fn last_line_bytes(&self) -> usize {
        self.current_line_bytes
    }

    pub fn persistence_failed(&self)->bool {self.persistence_error.is_some()}

    pub fn artifact(&self)->Option<super::OutputArtifact> {
        if !self.finished || self.temp_file.is_some() || self.persistence_failed() {return None;}
        Some(super::OutputArtifact {path:self.temp_file_path.as_ref()?.display().to_string(),bytes:self.total_raw_bytes as u64,
            sha256:format!("{:x}",self.raw_hash.clone().finalize()),partial:false})
    }

    fn decode_chunk(&mut self, data: &[u8], stream: bool) -> std::io::Result<RawChunks> {
        if self.decoder_failed {return Err(std::io::Error::other("tool output decoder already failed"));}
        let length=self.pending_len+data.len();
        let mut raw=RawChunks::new(self.decoder_owner.clone(),length);
        raw.append(&self.pending[..self.pending_len])?;raw.append(data)?;
        let end=utf8_valid_end(raw.bytes());
        let decoded_limit=length.checked_mul(3).ok_or_else(||std::io::Error::other("tool decoder output overflow"))?;
        let mut decoded=RawChunks::new(self.decoder_owner.clone(),decoded_limit);
        if decoded.owner.is_none() {decoded.legacy.try_reserve_exact(decoded_limit).map_err(std::io::Error::other)?;}
        append_lossy(&mut decoded,&raw.bytes()[..end])?;
        if !stream {append_lossy(&mut decoded,&raw.bytes()[end..])?;}
        let pending=if stream {&raw.bytes()[end..]}else{&[]};
        if pending.len()>self.pending.len() {return Err(std::io::Error::other("tool decoder suffix invariant"));}
        self.pending[..pending.len()].copy_from_slice(pending);
        self.pending_len=pending.len();
        Ok(decoded)
    }

    fn append_decoded_text(&mut self, text: &str) {
        if text.is_empty() {
            return;
        }
        let bytes = text.len();
        self.total_decoded_bytes += bytes;
        if !self.tail_failed {
            if let Err(error)=self.tail.append(text) {
                self.tail_failed=true;
                self.fail_persistence(error);
            }
        }
        let mut newlines = 0usize;
        let mut last_newline = None;
        for (i, b) in text.bytes().enumerate() {
            if b == b'\n' {
                newlines += 1;
                last_newline = Some(i);
            }
        }
        if newlines == 0 {
            self.current_line_bytes += bytes;
            self.has_open_line = true;
        } else {
            self.completed_lines += newlines;
            let tail = &text[last_newline.unwrap() + 1..];
            self.current_line_bytes = tail.len();
            self.has_open_line = !tail.is_empty();
        }
        self.total_lines = self.completed_lines + usize::from(self.has_open_line);
    }

    fn should_use_temp_file(&self) -> bool {
        self.total_raw_bytes > self.max_bytes
            || self.total_decoded_bytes > self.max_bytes
            || self.total_lines > self.max_lines
    }

    fn ensure_temp_file(&mut self) {
        if self.temp_file_path.is_some() || self.persistence_error.is_some() {
            return;
        }
        let id = uuid::Uuid::new_v4().simple().to_string();
        let path = std::env::temp_dir().join(format!("{}-{id}.log", self.temp_file_prefix));
        let mut f = match fs::OpenOptions::new().write(true).create_new(true).mode(0o600).open(&path) {
            Ok(f) => f,
            Err(error) => {self.fail_persistence(error);return;},
        };
        if let Err(error)=f.write_all(self.raw_chunks.bytes()) {self.fail_persistence(error);return;}
        self.raw_chunks.clear();
        self.temp_file_path = Some(path);
        self.temp_file = Some(f);
    }
}

fn append_lossy(out:&mut RawChunks,mut bytes:&[u8])->std::io::Result<()> {
    while !bytes.is_empty() {
        match std::str::from_utf8(bytes) {
            Ok(text)=>{out.append(text.as_bytes())?;break;},
            Err(error)=>{
                let valid=error.valid_up_to();out.append(&bytes[..valid])?;
                out.append("\u{fffd}".as_bytes())?;
                match error.error_len() {Some(n)=>bytes=&bytes[valid+n..],None=>break,}
            },
        }
    }
    Ok(())
}

fn utf8_valid_end(buf: &[u8]) -> usize {
    let mut i = 0;
    while i < buf.len() {
        let width = match buf[i] {
            0x00..=0x7f => 1,
            0xc0..=0xdf => 2,
            0xe0..=0xef => 3,
            0xf0..=0xf7 => 4,
            _ => {
                i += 1;
                continue;
            }
        };
        if i + width > buf.len() {
            break;
        }
        i += width;
    }
    i
}

