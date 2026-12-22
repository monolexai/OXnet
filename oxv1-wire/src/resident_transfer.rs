use crate::host::ResidentMode;
use serde::{Deserialize, Serialize};
use std::fmt;

pub const MAX_MANIFEST_BYTES: usize = 16 * 1024;
pub const MAX_ARTIFACT_REFS: usize = 64;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ExportSchema {
    #[serde(rename = "oxv1.resident-export.v1")]
    V1,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExportKind {
    MetadataOnly,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExecutionAuthority {
    None,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ArtifactInventory {
    NotIncluded,
    ContentAddressesOnly,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResidentIdentity {
    pub agent_id: String,
    pub lineage_root: String,
    pub enrolled_boot: String,
    pub revision: u64,
    pub desired_mode: ResidentMode,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResidentFrontier {
    pub boot: String,
    pub event_revision: u64,
    pub host_epoch: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ArtifactRef {
    pub sha256: String,
    pub bytes: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "RawManifest")]
pub struct ResidentExport {
    pub schema: ExportSchema,
    pub kind: ExportKind,
    pub execution_authority: ExecutionAuthority,
    pub continuation_available: bool,
    pub resident: ResidentIdentity,
    pub frontier: ResidentFrontier,
    pub artifact_inventory: ArtifactInventory,
    pub artifact_refs: Vec<ArtifactRef>,
}

#[derive(Deserialize)]
struct RawManifest {
    schema: ExportSchema,
    kind: ExportKind,
    execution_authority: ExecutionAuthority,
    continuation_available: bool,
    resident: ResidentIdentity,
    frontier: ResidentFrontier,
    artifact_inventory: ArtifactInventory,
    artifact_refs: Vec<ArtifactRef>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InvalidManifest;
impl fmt::Display for InvalidManifest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("invalid inert resident export manifest")
    }
}
impl std::error::Error for InvalidManifest {}

impl TryFrom<RawManifest> for ResidentExport {
    type Error = InvalidManifest;
    fn try_from(raw: RawManifest) -> Result<Self, Self::Error> {
        let result = Self {
            schema: raw.schema,
            kind: raw.kind,
            execution_authority: raw.execution_authority,
            continuation_available: raw.continuation_available,
            resident: raw.resident,
            frontier: raw.frontier,
            artifact_inventory: raw.artifact_inventory,
            artifact_refs: raw.artifact_refs,
        };
        result.validate()?;
        Ok(result)
    }
}

fn canonical_uuid(value: &str) -> bool {
    value.len() == 36
        && value.bytes().enumerate().all(|(i, c)| {
            if [8, 13, 18, 23].contains(&i) {
                c == b'-'
            } else {
                c.is_ascii_digit() || (b'a'..=b'f').contains(&c)
            }
        })
        && value.bytes().any(|c| c != b'0' && c != b'-')
}

impl ResidentExport {
    pub fn validate(&self) -> Result<(), InvalidManifest> {
        let id = &self.resident;
        let frontier = &self.frontier;
        if !canonical_uuid(&id.agent_id)
            || !canonical_uuid(&id.enrolled_boot)
            || !canonical_uuid(&frontier.boot)
            || id.revision == 0
            || id.revision > i64::MAX as u64
            || frontier.host_epoch == 0
            || frontier.host_epoch > i64::MAX as u64
            || self.artifact_refs.len() > MAX_ARTIFACT_REFS
        {
            return Err(InvalidManifest);
        }
        for artifact in &self.artifact_refs {
            if artifact.sha256.len() != 64
                || !artifact
                    .sha256
                    .bytes()
                    .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c))
                || artifact.bytes > i64::MAX as u64
            {
                return Err(InvalidManifest);
            }
        }
        Ok(())
    }

    pub fn from_slice(bytes: &[u8]) -> Result<Self, InvalidManifest> {
        if bytes.len() > MAX_MANIFEST_BYTES {
            return Err(InvalidManifest);
        }
        serde_json::from_slice(bytes).map_err(|_| InvalidManifest)
    }

    pub fn permit(&self, intent: TransferIntent) -> Result<HistoricalUse, TransferDenied> {
        self.validate()
            .map_err(|_| TransferDenied::InvalidManifest)?;
        match intent {
            TransferIntent::Inspect => Ok(HistoricalUse::Inspect),
            TransferIntent::Backup => Ok(HistoricalUse::Backup),
            TransferIntent::Restore => Err(TransferDenied::ExternalIdentityCustodyRequired),
            TransferIntent::Clone => Err(TransferDenied::FreshRegistrationRequired),
            TransferIntent::Move => Err(TransferDenied::SemanticTransferUnavailable),
        }
    }

    #[must_use]
    pub fn authority_after_transport_ack(&self) -> ExecutionAuthority {
        ExecutionAuthority::None
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TransferIntent {
    Inspect,
    Backup,
    Restore,
    Clone,
    Move,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HistoricalUse {
    Inspect,
    Backup,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TransferDenied {
    InvalidManifest,
    ExternalIdentityCustodyRequired,
    FreshRegistrationRequired,
    SemanticTransferUnavailable,
}
impl fmt::Display for TransferDenied {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::InvalidManifest => "invalid inert resident export manifest",
            Self::ExternalIdentityCustodyRequired => "same-identity restore requires external execution custody; this metadata grants none",
            Self::FreshRegistrationRequired => "clone requires a separate fresh resident registration owner",
            Self::SemanticTransferUnavailable => "semantic resident move is not implemented; transport acknowledgement is not execution custody",
        })
    }
}
impl std::error::Error for TransferDenied {}

