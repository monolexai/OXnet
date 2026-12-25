use super::{OutputArtifact,ToolOutput,ToolStatus};
use sha2::{Digest,Sha256};
use std::{fs::{self,OpenOptions},io::{Read,Write},path::Path};
use ox_native::{DirBuilderExt,OpenOptionsExt};

fn execution_check()->Result<(),&'static str> {
    if super::abort_requested() {return Err("artifact_cancelled");}
    Ok(())
}

pub(crate) fn report(references:Vec<OutputArtifact>)->serde_json::Value {
    report_checked(references,||false)
}
pub(crate) fn report_checked(references:Vec<OutputArtifact>,cancelled:impl Fn()->bool)->serde_json::Value {
    let errors:Vec<String>=references.iter().enumerate().filter_map(|(i,r)|verify_checked(r,&cancelled).err().map(|e|format!("{i}:{e}"))).collect();
    serde_json::json!({"available":errors.is_empty(),"artifacts":references,"errors":errors,"observation_only":true})
}

fn verify(reference:&OutputArtifact)->Result<(),&'static str> {
    verify_checked(reference,&||false)
}
fn verify_checked(reference:&OutputArtifact,cancelled:&impl Fn()->bool)->Result<(),&'static str> {
    if cancelled() {return Err("observation_cancelled");}
    execution_check()?;
    OpenOptions::new().read(true).custom_flags(ox_native::O_NONBLOCK).open(&reference.path)
        .map_err(|e|if e.kind()==std::io::ErrorKind::NotFound {"missing"}else{"unavailable"})?;
    if cancelled() {return Err("observation_cancelled");}
    execution_check()
}

impl ToolOutput {
    pub(crate) fn publish_artifacts(&mut self,root:&Path) {
        self.verify_artifacts();
        if self.artifacts.is_empty() {return;}
        for index in 0..self.artifacts.len() {
            match publish(root,&self.artifacts[index]) {
                Ok(reference)=>{
                    if self.text.try_replace(&format!("Full output: {}]",self.artifacts[index].path),&format!("Full output: {}]",reference.path),usize::MAX).is_err() {
                        self.artifact_errors.push(format!("{index}:output_text_allocation"));
                        if self.status==ToolStatus::Succeeded {self.status=ToolStatus::Failed;}
                    }
                    let _=fs::remove_file(&self.artifacts[index].path);
                    self.artifacts[index]=reference;
                },
                Err(code)=>{
                    self.artifact_errors.push(format!("{index}:{code}"));
                    if self.status==ToolStatus::Succeeded {self.status=ToolStatus::Failed;}
                    self.append_artifact_diagnostic("\n\n[Durable output publication failed. The command already executed; do not repeat it.]");
                }
            }
        }
    }
    pub(crate) fn artifact_root_unavailable(&mut self) {
        self.artifact_errors.push("root:artifact_root_unavailable".into());
        if self.status==ToolStatus::Succeeded {self.status=ToolStatus::Failed;}
        self.append_artifact_diagnostic("\n\n[Durable output publication failed. The command already executed; do not repeat it.]");
    }
    pub(crate) fn verify_artifacts(&mut self) {
        if self.artifacts.is_empty() {return;}
        self.artifact_errors=self.artifacts.iter().enumerate().filter_map(|(i,r)|verify(r).err().map(|e|format!("{i}:{e}"))).collect();
        if !self.artifact_errors.is_empty() {
            if self.status==ToolStatus::Succeeded {self.status=ToolStatus::Failed;}
            self.append_artifact_diagnostic("\n\n[Output artifact verification failed; referenced files are unavailable or corrupt. The command already executed; do not repeat it to recover output.]");
        }
    }
    fn append_artifact_diagnostic(&mut self,suffix:&str) {
        let maximum=self.text.len().checked_add(suffix.len());
        if maximum.is_none() || self.text.try_append(suffix,maximum.unwrap()).is_err() {
            self.artifact_errors.push("output_text_allocation".into());
        }
    }
}

fn publish(root:&Path,reference:&OutputArtifact)->Result<OutputArtifact,&'static str> {
    execution_check()?;
    let directory=root.join("artifacts");
    match fs::DirBuilder::new().mode(0o700).create(&directory) {
        Ok(())=>{},Err(e) if e.kind()==std::io::ErrorKind::AlreadyExists=>{},Err(_)=>return Err("artifact_directory_failed"),
    }
    let mut source=OpenOptions::new().read(true).custom_flags(ox_native::O_NONBLOCK).open(&reference.path).map_err(|_|"artifact_source_unavailable")?;
    let id=uuid::Uuid::new_v4();let pending=directory.join(format!("{id}.partial"));let final_path=directory.join(format!("{id}.blob"));
    let mut output=OpenOptions::new().write(true).create_new(true).mode(0o600).open(&pending).map_err(|_|"artifact_create_failed")?;
    let mut bytes=0u64;let mut hash=Sha256::new();let mut buffer=[0;8192];
    loop {
        execution_check()?;
        let count=source.read(&mut buffer).map_err(|_|"artifact_read_failed")?;
        if count==0 {break;}
        output.write_all(&buffer[..count]).map_err(|_|"artifact_write_failed")?;
        hash.update(&buffer[..count]);bytes+=count as u64;
    }
    output.sync_all().map_err(|_|"artifact_sync_failed")?;drop(output);
    execution_check()?;
    fs::hard_link(&pending,&final_path).map_err(|_|"artifact_publish_failed")?;
    ox_native::sync_folder(&directory).map_err(|_|"artifact_directory_sync_failed")?;
    fs::remove_file(&pending).map_err(|_|"artifact_staging_cleanup_failed")?;
    ox_native::sync_folder(&directory).map_err(|_|"artifact_directory_sync_failed")?;
    ox_native::sync_folder(root).map_err(|_|"artifact_root_sync_failed")?;
    execution_check()?;
    Ok(OutputArtifact {path:final_path.display().to_string(),bytes,sha256:format!("{:x}",hash.finalize()),partial:false})
}

