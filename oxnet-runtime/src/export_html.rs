use serde_json::Value;
use std::io::{self,Write};
use std::path::Path;
use std::path::PathBuf;

fn export_stream(session_id:&str,output_path:Option<&str>,write_document:impl FnOnce(&mut dyn Write)->io::Result<()>)->Result<String,String> {
    let path=output_path.map(PathBuf::from).unwrap_or_else(||PathBuf::from(format!("ox-session-{session_id}.html")));
    crate::atomic_file::replace(&path,|file| {
        let mut out=io::BufWriter::with_capacity(8192,file);
        write_document(&mut out)?;out.flush()
    }).map_err(|e|e.to_string())?;
    Ok(path.display().to_string())
}

pub(crate) fn export_canonical(root:&Path,session_id:&str,output_path:Option<&str>)->Result<Option<String>,String> {
    if crate::tape::canonical_revisions(root,session_id).map_err(|e|e.to_string())?.1.is_none() {return Ok(None);}
    if let Some(output)=output_path {
        let target=Path::new(output);let database=crate::tape::path(root);
        let direct=std::fs::canonicalize(target).ok().zip(std::fs::canonicalize(&database).ok()).is_some_and(|(a,b)|a==b);
        let parent=target.parent().filter(|p|!p.as_os_str().is_empty()).unwrap_or(Path::new("."));
        let reserved=std::fs::canonicalize(parent).ok().zip(std::fs::canonicalize(root).ok()).is_some_and(|(a,b)|a==b)
            && target.file_name().and_then(|s|s.to_str()).is_some_and(|name|["threads.db","threads.db-wal","threads.db-shm"].contains(&name));
        if direct || reserved {return Err("export target is the canonical database or its sidecar".into());}
    }
    export_stream(session_id,output_path,|out|crate::session::Session::write_export_html(root,session_id,out)
        .map_err(|e|io::Error::other(e.to_string()))).map(Some)
}

pub fn export_session(
    session_data: &Value,
    session_id: &str,
    output_path: Option<&str>,
) -> Result<String, String> {
    let entries = session_data["entries"].as_array().map(Vec::as_slice).unwrap_or_default();
    export_stream(session_id, output_path, |out| crate::session_html::write_html(
        out, &session_data["header"], session_data["leafId"].as_str(),
        session_data.get("systemPrompt"), session_data.get("tools"),
        |visit| entries.iter().try_for_each(visit),
    ))
}
