use super::*;

pub(crate) fn state(db:&Connection,op:&str,call:&str,references:&[crate::tools::OutputArtifact])->Result<&'static str,Error> {
    let head:Option<(i64,i64)>=db.query_row("SELECT version,reference_count FROM artifact_manifest_heads WHERE operation_id=?1 AND call_id=?2",
        params![op,call],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
    let Some((version,count))=head else {return Ok("legacy_unverified");};
    let mut statement=db.prepare("SELECT ordinal,substr(path,1,4097),bytes,substr(sha256,1,65) FROM artifact_references WHERE operation_id=?1 AND call_id=?2 ORDER BY ordinal LIMIT 9")?;
    let rows=statement.query_map(params![op,call],|r|Ok((r.get::<_,i64>(0)?,r.get::<_,String>(1)?,r.get::<_,i64>(2)?,r.get::<_,String>(3)?)))?.collect::<Result<Vec<_>,_>>()?;
    Ok(if version==1 && count==references.len() as i64 && rows.len()==references.len() && rows.len()<=8
        && rows.iter().zip(references).enumerate().all(|(index,((ordinal,path,bytes,hash),reference))|
            *ordinal==index as i64 && path==&reference.path && *bytes>=0 && *bytes as u64==reference.bytes && hash==&reference.sha256) {"verified"}else{"corrupt"})
}

pub(super) fn init(db:&Connection)->Result<(),Error> {
    db.execute_batch("CREATE TABLE IF NOT EXISTS artifact_references (
        operation_id TEXT NOT NULL,call_id TEXT NOT NULL,ordinal INTEGER NOT NULL,
        path TEXT NOT NULL,bytes INTEGER NOT NULL,sha256 TEXT NOT NULL,
        PRIMARY KEY(operation_id,call_id,ordinal));
        CREATE INDEX IF NOT EXISTS artifact_references_path ON artifact_references(path);
        CREATE TABLE IF NOT EXISTS artifact_manifest_heads (
            operation_id TEXT NOT NULL,call_id TEXT NOT NULL,version INTEGER NOT NULL,reference_count INTEGER NOT NULL,
            PRIMARY KEY(operation_id,call_id));")?;
    Ok(())
}

pub(super) fn record(tx:&Transaction<'_>,op:&str,call:&str,outcome:crate::tools::OutcomeView<'_>)->Result<(),Error> {
    use crate::tools::ArtifactView;
    let insert=|ordinal:usize,reference:&crate::tools::OutputArtifact|->Result<(),Error> {
        if reference.path.len()>4096 || reference.bytes>i64::MAX as u64 {
            return Err(Error::Custody("artifact manifest field bounds exceeded".into()));
        }
        tx.execute("INSERT INTO artifact_references(operation_id,call_id,ordinal,path,bytes,sha256) VALUES(?1,?2,?3,?4,?5,?6)",
            params![op,call,ordinal as i64,reference.path,reference.bytes as i64,reference.sha256])?;
        Ok(())
    };
    let count=match outcome.artifacts() {
        None=>return Ok(()),
        Some(ArtifactView::Legacy(value))=>{
            let values=value.as_array().filter(|v|v.len()<=8).ok_or_else(||Error::Custody("invalid artifact manifest reference count".into()))?;
            for (ordinal,value) in values.iter().enumerate() {
                let reference:crate::tools::OutputArtifact=serde_json::from_value(value.clone()).map_err(|_|Error::Custody("invalid artifact manifest reference".into()))?;
                insert(ordinal,&reference)?;
            }
            values.len()
        },
        Some(ArtifactView::Native(values))=>{
            if values.len()>8 {return Err(Error::Custody("invalid artifact manifest reference count".into()));}
            for (ordinal,reference) in values.iter().enumerate() {insert(ordinal,reference)?;}
            values.len()
        },
    };
    tx.execute("INSERT INTO artifact_manifest_heads(operation_id,call_id,version,reference_count) VALUES(?1,?2,1,?3)",params![op,call,count as i64])?;
    Ok(())
}

