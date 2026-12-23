use crate::Error;
use std::io::{self,BufRead,BufReader,Read};

pub(crate) fn encode(value:&impl serde::Serialize,limit:usize,pretty:bool)->Result<String,Error> {
    struct Output {bytes:Vec<u8>,limit:usize,limited:bool}
    impl io::Write for Output {
        fn write(&mut self,bytes:&[u8])->io::Result<usize> {
            if bytes.len()>self.limit.saturating_sub(self.bytes.len()) {
                self.limited=true;return Err(io::Error::other("JSON output byte limit exceeded"));
            }
            let next=self.bytes.len()+bytes.len();
            if next>self.bytes.capacity() {
                let target=next.max(self.bytes.capacity().saturating_mul(2)).min(self.limit);
                if self.bytes.try_reserve_exact(target-self.bytes.len()).is_err() {
                    self.limited=true;return Err(io::Error::other("JSON output allocation unavailable"));
                }
            }
            self.bytes.extend_from_slice(bytes);Ok(bytes.len())
        }
        fn flush(&mut self)->io::Result<()> {Ok(())}
    }
    let mut out=Output {bytes:Vec::new(),limit,limited:false};
    let result=if pretty {serde_json::to_writer_pretty(&mut out,value)}else{serde_json::to_writer(&mut out,value)};
    if out.limited {return Err(Error::Budget(format!("JSON output exceeds {limit} bytes or allocation is unavailable")));}
    result?;String::from_utf8(out.bytes).map_err(|e|Error::Io(e.to_string()))
}

pub(crate) struct ReservedJson {
    backing:RequestBacking,
}
enum RequestBacking {Legacy(String),Managed(oxv1_memory::OwnedBuffer)}
impl ReservedJson {
    pub(crate) fn as_str(&self)->&str {
        std::str::from_utf8(self.as_bytes()).expect("JSON writer produced validated UTF-8")
    }
    pub(crate) fn as_bytes(&self)->&[u8] {match &self.backing {
        RequestBacking::Legacy(text)=>text.as_bytes(),RequestBacking::Managed(buffer)=>buffer.as_slice(),
    }}
    pub(crate) fn len(&self)->usize {self.as_bytes().len()}
}
pub(crate) fn encode_request(value:&impl serde::Serialize)->Result<ReservedJson,Error> {
    let Some(budget)=crate::host::worker::request_memory() else {
        return Ok(ReservedJson {backing:RequestBacking::Legacy(serde_json::to_string(value)?)});
    };
    Ok(ReservedJson {backing:RequestBacking::Managed(write_managed(value,budget.owned_buffer(0)?)?)})
}
pub(crate) fn encode_exact(value:&impl serde::Serialize,owner:Option<std::sync::Arc<oxv1_memory::Quota>>)->Result<ReservedJson,Error> {
    encode_framed(value,owner,"","")
}
pub(crate) fn encode_framed(value:&impl serde::Serialize,owner:Option<std::sync::Arc<oxv1_memory::Quota>>,prefix:&str,suffix:&str)->Result<ReservedJson,Error> {
    let framing=prefix.len()+suffix.len();
    let length=measure(value,usize::MAX)?+framing;
    let backing=if let Some(owner)=owner {
        let mut buffer=oxv1_memory::OwnedBuffer::new(owner,length.max(1)).map_err(|e|Error::Budget(e.to_string()))?;
        buffer.try_reserve_capacity(length).map_err(|e|Error::Budget(e.to_string()))?;
        buffer.try_append(prefix.as_bytes()).map_err(|e|Error::Budget(e.to_string()))?;
        let mut buffer=write_managed(value,buffer)?;
        buffer.try_append(suffix.as_bytes()).map_err(|e|Error::Budget(e.to_string()))?;
        RequestBacking::Managed(buffer)
    }else{
        let text=encode(value,length-framing,false)?;
        RequestBacking::Legacy(if framing==0 {text} else {format!("{prefix}{text}{suffix}")})
    };
    Ok(ReservedJson {backing})
}
pub(crate) fn encode_checkpoint(value:&impl serde::Serialize)->Result<ReservedJson,Error> {
    let Some(quota)=crate::host::worker::checkpoint_memory() else {return Ok(ReservedJson {backing:RequestBacking::Legacy(encode(value,16384,false)?)});};
    encode_checkpoint_in(value,quota)
}
pub(crate) fn encode_line_exact(value:&impl serde::Serialize,limit:usize,owner:std::sync::Arc<oxv1_memory::Quota>)->Result<ReservedJson,Error> {
    let json_limit=limit.checked_sub(1).ok_or_else(||Error::Budget("JSONL byte limit is zero".into()))?;
    let length=measure(value,json_limit)?;
    let capacity=length.checked_add(1).ok_or_else(||Error::Budget("JSONL length overflow".into()))?;
    let mut buffer=oxv1_memory::OwnedBuffer::new(owner,capacity).map_err(|e|Error::Budget(e.to_string()))?;
    buffer.try_reserve_capacity(capacity).map_err(|e|Error::Budget(e.to_string()))?;
    let mut buffer=write_managed(value,buffer)?;
    buffer.try_append(b"\n").map_err(|e|Error::Budget(e.to_string()))?;
    Ok(ReservedJson {backing:RequestBacking::Managed(buffer)})
}

pub(crate) fn encode_checkpoint_in(value:&impl serde::Serialize,quota:std::sync::Arc<oxv1_memory::Quota>)->Result<ReservedJson,Error> {
    let mut buffer=oxv1_memory::OwnedBuffer::new(quota,16384).map_err(|e|Error::Budget(e.to_string()))?;
    buffer.try_reserve_capacity(16384).map_err(|e|Error::Budget(e.to_string()))?;
    Ok(ReservedJson {backing:RequestBacking::Managed(write_managed(value,buffer)?)})
}
pub(crate) fn encode_charged(value:&impl serde::Serialize,quota:std::sync::Arc<oxv1_memory::Quota>,limit:usize)->Result<oxv1_memory::ChargedText,Error> {
    let buffer=oxv1_memory::OwnedBuffer::new(quota,limit).map_err(|e|Error::Budget(e.to_string()))?;
    oxv1_memory::ChargedText::from_buffer(write_managed(value,buffer)?).map_err(|e|Error::Budget(e.to_string()))
}
fn write_managed(value:&impl serde::Serialize,buffer:oxv1_memory::OwnedBuffer)->Result<oxv1_memory::OwnedBuffer,Error> {
    struct Output {buffer:oxv1_memory::OwnedBuffer,failure:Option<oxv1_memory::Error>}
    impl io::Write for Output {
        fn write(&mut self,bytes:&[u8])->io::Result<usize> {
            self.buffer.try_append(bytes).map_err(|error| {
                self.failure=Some(error);io::Error::other(error)
            })?;
            Ok(bytes.len())
        }
        fn flush(&mut self)->io::Result<()> {Ok(())}
    }
    let mut output=Output {buffer,failure:None};
    let result=serde_json::to_writer(&mut output,value);
    if let Some(error)=output.failure {return Err(Error::Budget(error.to_string()));}
    result?;
    std::str::from_utf8(output.buffer.as_slice()).map_err(|e|Error::Io(e.to_string()))?;
    Ok(output.buffer)
}

pub(crate) fn read_lines(reader:impl Read)->Result<Vec<serde_json::Value>,Error> {
    let mut input=BufReader::with_capacity(8192,reader);
    let mut entries=Vec::new();let mut line=String::new();
    loop {
        line.clear();
        if input.read_line(&mut line)?==0 {break;}
        if !line.trim().is_empty() {entries.push(serde_json::from_str(&line)?);}
    }
    Ok(entries)
}

pub(crate) fn measure(value:&impl serde::Serialize,limit:usize)->Result<usize,Error> {
    struct Count {used:usize,limit:usize,exceeded:bool}
    impl io::Write for Count {
        fn write(&mut self,bytes:&[u8])->io::Result<usize> {
            if bytes.len()>self.limit.saturating_sub(self.used) {self.exceeded=true;return Err(io::Error::other("JSON measurement byte limit exceeded"));}
            self.used+=bytes.len();Ok(bytes.len())
        }
        fn flush(&mut self)->io::Result<()> {Ok(())}
    }
    let mut out=Count {used:0,limit,exceeded:false};let result=serde_json::to_writer(&mut out,value);
    if out.exceeded {return Err(Error::Budget(format!("JSON value exceeds {limit} byte budget")));}
    result?;Ok(out.used)
}

