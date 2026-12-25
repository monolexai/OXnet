use super::*;
use ox_host_wire::remote_continuation::{
    ContinuationAuthorization, ContinuationTerms, MAX_CONTINUATIONS,
};
use std::collections::BTreeSet;

#[derive(Debug, Clone)]
pub(crate) struct ContinuationIssue {
    pub intent: MessageIntent,
    pub terms: ContinuationTerms,
}

pub(super) fn init_schema(tx: &Transaction<'_>) -> Result<(), Error> {
    tx.execute_batch(
        "CREATE TABLE IF NOT EXISTS remote_continuation_authorizations(
        authorization_id TEXT NOT NULL UNIQUE,
        source_account TEXT NOT NULL,source_device TEXT NOT NULL,source_endpoint TEXT NOT NULL,
        operation_id TEXT NOT NULL,binding_revision INTEGER NOT NULL CHECK(binding_revision>0),
        intent TEXT NOT NULL,digest TEXT NOT NULL CHECK(length(digest)=71),
        authorization TEXT NOT NULL,authorization_digest TEXT NOT NULL CHECK(length(authorization_digest)=71),
        PRIMARY KEY(source_account,source_device,source_endpoint,operation_id,binding_revision));",
    )?;
    Ok(())
}

struct Retained {
    intent: MessageIntent,
    authorization: ContinuationAuthorization,
}

fn retained(db: &Connection, id: &str) -> Result<Option<Retained>, Error> {
    let row: Option<(String, String)> = db
        .query_row(
            "SELECT intent,authorization
             FROM remote_continuation_authorizations WHERE authorization_id=?1",
            [id],
            |r| {
                Ok((
                    row_text(r, 0, MAX_STORED_JSON)?,
                    row_text(r, 1, MAX_STORED_JSON)?,
                ))
            },
        )
        .optional()?;
    let Some((intent, authorization)) = row else {
        return Ok(None);
    };
    let intent: MessageIntent = decode(&intent)?;
    let authorization: ContinuationAuthorization = decode(&authorization)?;
    Ok(Some(Retained {
        intent,
        authorization,
    }))
}

pub(crate) fn authorization(
    db: &Connection,
    id: &str,
) -> Result<Option<ContinuationAuthorization>, Error> {
    Ok(retained(db, id)?.map(|row| row.authorization))
}

fn original_authority(db: &Connection, intent: &MessageIntent) -> Result<GrantSpec, Error> {
    let grant = grant_revision(db, &intent.grant.grant_id, intent.grant.revision.0)?
        .ok_or_else(|| Error::Deny("original grant history coverage is unknown".into()))?;
    if !matches!(grant.kind, GrantRevisionKind::Issued) {
        return Err(Error::Deny("original grant revision was not issued".into()));
    }
    grant
        .spec
        .validate_for(intent)
        .map_err(|_| Error::Deny("original issued grant does not cover unchanged intent".into()))?;
    let binding = conversation_revision(db, &intent.conversation_id, intent.binding_revision.0)?
        .ok_or_else(|| Error::Deny("original conversation history coverage is unknown".into()))?;
    if binding.source != intent.source_work.endpoint
        || binding.target != intent.target
        || binding.target_scope != intent.target_scope
        || binding.revision != intent.binding_revision.0
    {
        return Err(Error::Deny(
            "original conversation binding does not cover intent".into(),
        ));
    }
    Ok(grant.spec)
}

fn exact_work_eligible(
    db: &Connection,
    scope: &TargetScope,
    target: &HostBinding,
) -> Result<(), Error> {
    let TargetScope::ExactWork { work_ref } = scope else {
        return Ok(());
    };
    registered_endpoint(db, &work_ref.endpoint)?;
    let row: Option<(String, Option<String>)> = db
        .query_row(
            "SELECT state,execution_id FROM admissions WHERE session_id=?1 AND id=?2",
            params![work_ref.session_id, work_ref.admission_id],
            |r| Ok((row_text(r, 0, 16)?, row_optional_text(r, 1, 128)?)),
        )
        .optional()?;
    let (state, execution) = row.ok_or_else(|| Error::Deny("exact work is absent".into()))?;
    if !matches!(state.as_str(), "queued" | "running") {
        return Err(Error::Deny("exact work is closed".into()));
    }
    let enrolled: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM resident_admission_acceptance
         WHERE session_id=?1 AND admission_id=?2 AND agent_id=?3)",
        params![
            work_ref.session_id,
            work_ref.admission_id,
            target.endpoint.agent_id
        ],
        |r| r.get(0),
    )?;
    if !enrolled {
        return Err(Error::Deny(
            "exact work has no matching native resident acceptance".into(),
        ));
    }
    if let Some(execution) = execution {
        let current: bool = db.query_row(
            "SELECT EXISTS(SELECT 1 FROM execution_segments s JOIN host_incarnation h ON h.boot=s.boot
             WHERE s.operation_id=?1 AND s.session_id=?2 AND s.boot=?3 AND s.cancel_revision=0
             AND s.state IN('running','yielded','returned'))",
            params![execution, work_ref.session_id, target.host_boot], |r| r.get(0),
        )?;
        if !current {
            return Err(Error::Deny(
                "exact work awaits native recovery eligibility".into(),
            ));
        }
    }
    Ok(())
}

fn current_authority(
    db: &Connection,
    intent: &MessageIntent,
    value: &ContinuationAuthorization,
    proof: Option<&str>,
    now: u64,
) -> Result<(), Error> {
    super::retention::require_live_namespaces(db, &intent.source_work.endpoint, &intent.target)?;
    registered(db, &value.current_target)?;
    conversation(
        db,
        &intent.conversation_id,
        &value.current_source.endpoint,
        &value.current_target.endpoint,
        &value.current_grant.target_scope,
    )?;
    let row: Option<(String, String, bool)> = db
        .query_row(
            "SELECT spec,proof_hash,revoked FROM remote_grants WHERE grant_id=?1",
            [&value.current_grant.grant_id],
            |r| Ok((row_text(r, 0, 16384)?, row_text(r, 1, 64)?, r.get(2)?)),
        )
        .optional()?;
    let (raw, stored_proof, revoked) =
        row.ok_or_else(|| Error::Deny("current grant is absent".into()))?;
    let current: GrantSpec = decode(&raw)?;
    if current != value.current_grant
        || revoked
        || proof.is_some_and(|proof| !same_hash(proof, &stored_proof))
        || now < value.authorized_at_ms.0
        || now >= value.expires_at_ms.0
        || now < current.created_at_ms.0
        || now >= current.expires_at_ms.0
    {
        return Err(Error::Deny(
            "continuation current grant, proof or deadline is stale".into(),
        ));
    }
    exact_work_eligible(db, &current.target_scope, &value.current_target)
}

pub(crate) fn issue_continuations(
    tx: &Transaction<'_>,
    issues: &[ContinuationIssue],
    now: u64,
) -> Result<Vec<ContinuationAuthorization>, Error> {
    issue_continuations_at(tx, issues, now, || Ok(now))
}

pub(crate) fn issue_continuations_at(
    tx: &Transaction<'_>,
    issues: &[ContinuationIssue],
    now: u64,
    final_clock: impl FnOnce() -> Result<u64, Error>,
) -> Result<Vec<ContinuationAuthorization>, Error> {
    if issues.is_empty() || issues.len() > MAX_CONTINUATIONS {
        return Err(invalid("continuation batch must contain 1..64 operations"));
    }
    let mut ids = BTreeSet::new();
    let mut operations = BTreeSet::new();
    let mut prepared = Vec::with_capacity(issues.len());
    let mut fresh = 0_usize;
    for issue in issues {
        let source = &issue.intent.source_work.endpoint;
        if !ids.insert(&issue.terms.authorization_id)
            || !operations.insert((
                &source.account_subject,
                &source.device_id,
                &source.endpoint_id,
                &issue.intent.operation_id,
            ))
        {
            return Err(invalid(
                "duplicate continuation authorization or original operation",
            ));
        }
        if let Some(old) = retained(tx, &issue.terms.authorization_id)? {
            let desired = ContinuationAuthorization::new(
                &issue.intent,
                old.authorization.original_ceiling.clone(),
                issue.terms.clone(),
            )
            .map_err(|_| invalid("invalid continuation retry terms"))?;
            if old.intent != issue.intent || old.authorization != desired {
                return Err(Error::Conflict(
                    "continuation authorization ID conflicts with original terms".into(),
                ));
            }
            prepared.push((desired, false));
            continue;
        }
        let occupied: Option<String> = tx
            .query_row(
                "SELECT authorization_id FROM remote_continuation_authorizations WHERE source_account=?1
             AND source_device=?2 AND source_endpoint=?3 AND operation_id=?4 AND binding_revision=?5",
                params![source.account_subject, source.device_id, source.endpoint_id, issue.intent.operation_id,
                    integer(issue.terms.current_binding_revision.0)?], |r| row_text(r, 0, 36),
            )
            .optional()?;
        if let Some(old) = occupied.map(|id| retained(tx, &id)).transpose()?.flatten() {
            prepared.push((old.authorization, false));
            continue;
        }
        if super::decision::original_decision(tx, &issue.intent)?.is_some() {
            continue;
        }
        let original = original_authority(tx, &issue.intent)?;
        let value = ContinuationAuthorization::new(&issue.intent, original, issue.terms.clone())
            .map_err(|_| invalid("continuation would expand or alter original intent"))?;
        current_authority(tx, &issue.intent, &value, None, now)?;
        prepared.push((value, true));
        fresh += 1;
    }
    event_room(tx, fresh as i64)?;
    if fresh != 0 {
        let final_now = final_clock()?;
        if final_now < now
            || prepared.iter().any(|(value, is_new)| {
                *is_new
                    && (final_now < value.authorized_at_ms.0
                        || final_now >= value.expires_at_ms.0
                        || final_now >= value.current_grant.expires_at_ms.0)
            })
        {
            return Err(Error::Deny(
                "continuation deadline elapsed or wall clock moved backwards during preflight"
                    .into(),
            ));
        }
    }
    for (issue, (value, is_new)) in issues.iter().zip(&prepared) {
        if !is_new {
            continue;
        }
        let source = &issue.intent.source_work.endpoint;
        tx.execute(
            "INSERT INTO remote_continuation_authorizations(authorization_id,source_account,source_device,
             source_endpoint,operation_id,binding_revision,intent,digest,authorization,authorization_digest)
             VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10)",
            params![value.authorization_id, source.account_subject, source.device_id, source.endpoint_id,
                issue.intent.operation_id, integer(value.current_binding_revision.0)?, encode(&issue.intent)?,
                value.original_intent_digest, encode(value)?, value.authorization_digest],
        )?;
        event(
            tx,
            &issue.intent.operation_id,
            "continuation_authorized",
            &value.authorization_digest,
        )?;
    }
    Ok(prepared.into_iter().map(|(value, _)| value).collect())
}

pub(crate) fn verify_for_delivery(
    db: &Connection,
    peer: &VerifiedRemotePeer,
    intent: &MessageIntent,
    authorization: &ContinuationAuthorization,
    now: u64,
) -> Result<ContinuationAuthorization, Error> {
    let row = retained(db, &authorization.authorization_id)?
        .ok_or_else(|| Error::Deny("continuation authorization was not locally issued".into()))?;
    if row.intent != *intent || row.authorization != *authorization {
        return Err(Error::Conflict(
            "continuation differs from immutable original authorization".into(),
        ));
    }
    if peer.source != authorization.current_source || peer.target != authorization.current_target {
        return Err(Error::Deny(
            "authenticated peer does not match exact continued bindings".into(),
        ));
    }
    current_authority(db, intent, authorization, Some(&peer.proof_hash), now)?;
    Ok(row.authorization)
}
