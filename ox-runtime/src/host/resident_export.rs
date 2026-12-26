use crate::Error;
use ox_host_wire::resident_transfer::{
    ArtifactInventory, ExecutionAuthority, ExportKind, ExportSchema, ResidentExport,
    ResidentFrontier, ResidentIdentity,
};
use rusqlite::Connection;
use serde_json::Value;

fn malformed() -> Error {
    Error::Custody("validated resident observation cannot produce inert export metadata".into())
}

pub(super) fn build(db: &Connection) -> Result<ResidentExport, Error> {
    let tx = db.unchecked_transaction()?;
    let observed = super::residency::observe_in(&tx)?;
    if observed["resident"].is_null() {
        return Err(Error::Conflict(
            "resident is not enrolled; export is unavailable".into(),
        ));
    }
    let resident = &observed["resident"];
    let frontier = &observed["frontier"];
    let string = |value: &Value| value.as_str().map(str::to_owned).ok_or_else(malformed);
    let number = |value: &Value| value.as_u64().ok_or_else(malformed);
    let result = ResidentExport {
        schema: ExportSchema::V1,
        kind: ExportKind::MetadataOnly,
        execution_authority: ExecutionAuthority::None,
        continuation_available: false,
        resident: ResidentIdentity {
            agent_id: string(&resident["agent_id"])?,
            lineage_root: string(&resident["lineage_root"])?,
            enrolled_boot: string(&resident["enrolled_boot"])?,
            revision: number(&resident["revision"])?,
            desired_mode: serde_json::from_value(resident["desired_mode"].clone())
                .map_err(|_| malformed())?,
        },
        frontier: ResidentFrontier {
            boot: string(&observed["boot"])?,
            event_revision: number(&frontier["event_revision"])?,
            host_epoch: number(&frontier["host_epoch"])?,
        },
        artifact_inventory: ArtifactInventory::NotIncluded,
        artifact_refs: Vec::new(),
    };
    tx.commit()?;
    Ok(result)
}

pub(super) fn observation(db: &Connection) -> Result<Value, Error> {
    Ok(serde_json::to_value(build(db)?)?)
}

