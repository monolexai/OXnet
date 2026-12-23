use oxv1_memory::{OwnedBuffer, Quota};
use std::sync::Arc;

pub const MAX_BYTES: usize = 64 * 1024;
pub const STOPPED: &str = "[Live preview stopped at its memory limit; command continues. Final tool result is pending.]";
pub enum Update<'a> { Text(&'a str), Stopped }
pub struct Preview {
    owner: Option<Arc<Quota>>,
    managed: Option<OwnedBuffer>,
    legacy: Vec<u8>,
    stopped: bool,
}
impl Preview {
    pub fn new(owner: Option<Arc<Quota>>) -> Self {
        Self {owner,managed:None,legacy:Vec::new(),stopped:false}
    }
    fn bytes(&self)->&[u8] {self.managed.as_ref().map_or(self.legacy.as_slice(),|b|b.as_slice())}
    fn append(&mut self,delta:&str)->Result<(),()> {
        let next=self.bytes().len().checked_add(delta.len()).filter(|n|*n<=MAX_BYTES).ok_or(())?;
        if let Some(owner)=&self.owner {
            if self.managed.is_none() {
                let mut buffer=OwnedBuffer::new(owner.clone(),MAX_BYTES).map_err(|_|())?;
                buffer.try_reserve_capacity(MAX_BYTES).map_err(|_|())?;
                self.managed=Some(buffer);
            }
            self.managed.as_mut().unwrap().try_append(delta.as_bytes()).map_err(|_|())?;
        } else {
            self.legacy.try_reserve_exact(next-self.legacy.len()).map_err(|_|())?;
            self.legacy.extend_from_slice(delta.as_bytes());
        }
        Ok(())
    }
    pub fn push(&mut self,delta:&str)->Option<Update<'_>> {
        if self.stopped || delta.is_empty() {return None;}
        match self.append(delta) {
            Ok(())=>Some(Update::Text(std::str::from_utf8(self.bytes()).expect("preview appends UTF-8 strings"))),
            Err(())=>{
                self.stopped=true;self.managed=None;self.legacy=Vec::new();
                Some(Update::Stopped)
            },
        }
    }
}

