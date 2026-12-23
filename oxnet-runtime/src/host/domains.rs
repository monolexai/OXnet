use super::memory;
use crate::Error;
use oxv1_memory::{Quota, Resources};
use oxv1_wire::host::Work;
use rusqlite::{params, Connection};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex, Weak},
};
const MIB: usize = 1024 * 1024;
pub(crate) const POLICY:&str="managed-domains-v1:data192MiB:req64MiB:ctx128MiB:family-data128MiB:workers2:tools2:services2:checkpoint16KiB:control1MiB";
fn limited(e: oxv1_memory::Error) -> Error {
    Error::Budget(e.to_string())
}
fn vector(s: Resources) -> serde_json::Value {
    serde_json::json!({"bytes":s.bytes,"buffers":s.buffers})
}
pub(crate) fn snapshot(q: &Quota) -> serde_json::Value {
    let s = q.snapshot();
    serde_json::json!({"limit":vector(s.limit),"used":vector(s.used),"peak":vector(s.peak),"denials":s.denials,"poisoned":s.poisoned})
}
#[derive(Default)]
struct State {
    families: BTreeMap<String, FamilyRef>,
    executions: BTreeMap<u64, Arc<Execution>>,
}
struct Family {
    total: Arc<Quota>,
    data: Arc<Quota>,
}
struct FamilyRef {
    total: Weak<Quota>,
    data: Weak<Quota>,
}
pub(crate) struct Domains {
    total: Arc<Quota>,
    pub request: Arc<memory::Budget>,
    pub context: Arc<Quota>,
    checkpoint: Arc<Quota>,
    state: Mutex<State>,
}
pub(crate) struct Execution {
    work: Work,
    pub request: Arc<memory::Budget>,
    pub context: Arc<Quota>,
    pub checkpoint: Arc<Quota>,
    _family: Arc<Family>,
}
impl Domains {
    pub(crate) fn checkpoint_owner(&self,work:&Work)->Result<Arc<Quota>,Error> {
        let state=self.state.lock().map_err(|_|Error::Custody("resource registry poisoned".into()))?;
        state.executions.get(&work.dispatch).filter(|e|e.work==*work)
            .map(|e|e.checkpoint.clone()).ok_or_else(||Error::Custody("parent checkpoint owner missing or stale".into()))
    }
    pub fn new() -> Self {
        let total = Quota::new(Resources {
            bytes: 193 * MIB,
            buffers: 33856,
        });
        let request = total
            .child(Resources {
                bytes: memory::DEFAULT_LIMIT,
                buffers: 1024,
            })
            .expect("static request domain");
        let context = total
            .child(Resources {
                bytes: 128 * MIB,
                buffers: 32768,
            })
            .expect("static context domain");
        let checkpoint = total
            .child(Resources {
                bytes: MIB,
                buffers: 64,
            })
            .expect("static checkpoint domain");
        Self {
            total,
            request: memory::Budget::from_quota(request),
            context,
            checkpoint,
            state: Mutex::new(State::default()),
        }
    }
    pub fn bind(
        &self,
        db: &Connection,
        work: &Work,
    ) -> Result<Arc<Execution>, Error> {
        let family:String=db.query_row("SELECT f.family
            FROM admission_families f JOIN execution_families e ON e.id=f.family
            WHERE f.session_id=?1 AND f.admission_id=?2 AND e.boot=?3 AND length(f.family)<=128",
            params![work.session,work.operation,work.boot],|r|r.get(0))?;
        self.bind_identity(work, &family)
    }
    pub(super) fn bind_identity(
        &self,
        work: &Work,
        family: &str,
    ) -> Result<Arc<Execution>, Error> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| Error::Custody("resource registry poisoned".into()))?;
        if let Some(current) = state.executions.get(&work.dispatch) {
            if current.work != *work {
                return Err(Error::Custody(
                    "resource domain rebind differs from accepted Work".into(),
                ));
            }
            return Ok(current.clone());
        }
        state
            .families
            .retain(|_, weak| weak.total.strong_count() > 0);
        let family_quota =
            if let Some(total) = state.families.get(family).and_then(|f| f.total.upgrade()) {
                let data =
                    if let Some(data) = state.families.get(family).and_then(|f| f.data.upgrade()) {
                        data
                    } else {
                        total
                            .child(Resources {
                                bytes: 128 * MIB,
                                buffers: 33792,
                            })
                            .map_err(limited)?
                    };
                state.families.insert(
                    family.to_owned(),
                    FamilyRef {
                        total: Arc::downgrade(&total),
                        data: Arc::downgrade(&data),
                    },
                );
                Arc::new(Family { total, data })
            } else {
                let total = self
                    .total
                    .child(Resources {
                        bytes: 128 * MIB + 2 * 16384,
                        buffers: 33856,
                    })
                    .map_err(limited)?;
                let data = total
                    .child(Resources {
                        bytes: 128 * MIB,
                        buffers: 33792,
                    })
                    .map_err(limited)?;
                let q = Arc::new(Family { total, data });
                state.families.insert(
                    family.to_owned(),
                    FamilyRef {
                        total: Arc::downgrade(&q.total),
                        data: Arc::downgrade(&q.data),
                    },
                );
                q
            };
        let limit = family_quota.total.snapshot().limit;
        let quota = family_quota
            .total
            .child(Resources {
                bytes: 128 * MIB + 16384,
                ..limit
            })
            .map_err(limited)?;
        let data = Quota::with_parents(
            Resources {
                bytes: 128 * MIB,
                buffers: 33792,
            },
            &[quota.clone(), family_quota.data.clone()],
        )
        .map_err(limited)?;
        let request = Quota::with_parents(
            Resources {
                bytes: memory::DEFAULT_LIMIT,
                buffers: 1024,
            },
            &[data.clone(), self.request.quota()],
        )
        .map_err(limited)?;
        let context = Quota::with_parents(
            Resources {
                bytes: 128 * MIB,
                buffers: 32768,
            },
            &[data, self.context.clone()],
        )
        .map_err(limited)?;
        let checkpoint = Quota::with_parents(
            Resources {
                bytes: 16384,
                buffers: 1,
            },
            &[quota, self.checkpoint.clone()],
        )
        .map_err(limited)?;
        let execution = Arc::new(Execution {
            work: work.clone(),
            request: memory::Budget::from_quota(request),
            context,
            checkpoint,
            _family: family_quota,
        });
        state.executions.insert(work.dispatch, execution.clone());
        Ok(execution)
    }
    pub fn release(&self, work: &Work) -> Result<(), Error> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| Error::Custody("resource registry poisoned".into()))?;
        if state
            .executions
            .get(&work.dispatch)
            .is_some_and(|e| e.work != *work)
        {
            return Err(Error::Custody("resource release Work mismatch".into()));
        }
        state.executions.remove(&work.dispatch);
        state.families.retain(|_, q| q.total.strong_count() > 0);
        Ok(())
    }
    pub fn snapshot(&self) -> serde_json::Value {
        let mut result = snapshot(&self.total);
        result["checkpoint"] = snapshot(&self.checkpoint);
        if let Ok(state) = self.state.try_lock() {
            result["executions"] = state.executions.len().into();
            result["families"] = state
                .families
                .values()
                .filter(|q| q.total.strong_count() > 0)
                .count()
                .into();
        } else {
            result["registry_busy"] = true.into();
        }
        result["scope"] = "managed_request_context_and_checkpoint".into();
        result["heap_accounting"] = false.into();
        result["policy"] = POLICY.into();
        result
    }
}

