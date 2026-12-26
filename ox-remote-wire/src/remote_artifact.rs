use serde::{Deserialize,Serialize};
use sha2::{Digest,Sha256};
pub const CHUNK_BYTES:usize=1024*1024;
pub const MAX_BYTES:u64=128*1024*1024;
pub const MAX_CHUNKS:usize=128;
pub const OFFER_RESERVE_BYTES:u64=65536;
pub fn digest(bytes:&[u8])->String {format!("sha256:{:x}",Sha256::digest(bytes))}
#[derive(Debug,Clone,PartialEq,Eq,Serialize,Deserialize)]
pub struct Chunk {pub index:u32,pub bytes:u64,pub digest:String}
#[derive(Debug,Clone,PartialEq,Eq,Serialize,Deserialize)]
pub struct Offer {pub operation_id:String,pub artifact_digest:String,pub bytes:u64,pub chunks:Vec<Chunk>}
impl Offer {
    pub fn validate(&self)->Result<(),String> {
        if self.bytes>MAX_BYTES
            || self.chunks.len()>MAX_CHUNKS {return Err("invalid artifact offer".into());}
        for c in &self.chunks {
            if c.bytes>CHUNK_BYTES as u64 {return Err("invalid artifact chunk manifest".into());}
        }
        Ok(())
    }
}
#[derive(Debug,Clone,PartialEq,Eq,Serialize,Deserialize)]
pub struct Status {pub offer:Offer,pub received:Vec<u32>,pub sealed:bool}
