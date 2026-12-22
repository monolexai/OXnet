use crate::Error;
use monolex_ai::model_store::{self as store, preferences, Model};
use serde_json::{json, Map, Value};
use std::{path::{Path, PathBuf}, sync::mpsc, time::{Duration, Instant}};

const DISCOVERY: Duration = Duration::from_secs(15);

fn config() -> Result<ox_resources::Config, Error> {
    ox_resources::Config::from_env(&std::env::current_dir()?).map_err(Error::Usage)
}
pub fn agent_dir() -> Result<PathBuf, Error> { Ok(config()?.agent_dir) }
pub fn display_path() -> Result<PathBuf, Error> { Ok(config()?.display_settings_path()) }

#[derive(Clone, Debug)]
pub struct Store {
    agent_dir: PathBuf,
    display: PathBuf,
}

impl Store {
    pub fn at(agent_dir: PathBuf, display: PathBuf) -> Self {
        Self { agent_dir, display,   }
    }
    pub fn from_env() -> Result<Self, Error> { Ok(Self::at(agent_dir()?, display_path()?)) }
    pub fn current() -> Result<Self, Error> { Self::from_env() }
    pub fn registry(&self) -> Vec<Model> {
        self.composed().models
    }
    fn composed(&self) -> store::Registry {
        store::compose(&self.agent_dir)
    }
    pub fn passive_catalog(&self) -> Result<Value, Error> {
        let registry = self.composed();
        let total = registry.models.len();
        let mut rows = Vec::new();
        let mut bytes = 0usize;
        for model in registry.models {
            let row = json!({"provider":model.provider,"id":model.id,"name":model.name,
                "thinkingLevels":model.thinking_levels,"defaultThinking":model.default_thinking,
                "catalogUnverified":model.catalog_unverified});
            let size = serde_json::to_vec(&row)?.len();
            if rows.len() >= 2048 || bytes.saturating_add(size) > 768 * 1024 { continue; }
            bytes += size;
            rows.push(row);
        }
        let shown = rows.len();
        Ok(json!({"schema":"ox.passive-model-catalog.v1",
            "scope":{"agentDir":self.agent_dir,"authContext":crate::auth_context::host_value()},
            "models":rows,"complete":false,
            "source":{"kind":"nativeStoreMetadata","knownRows":total,"shownRows":shown,
                "rowLimit":2048,"byteBudget":768*1024,"diagnosticCount":registry.unread.len() + registry.diagnostics.len(),
                "meaning":"Composed metadata only; no live account, current model or saved default claim"}}))
    }
    pub fn available(&self) -> Vec<Model> { store::available::available(&self.registry()).0 }
    pub fn listed(&self) -> (Vec<Model>, Vec<String>) {
        let registry = self.composed();
        let (available, refused) = store::available::available(&registry.models);
        let mut warnings = registry.unread;
        warnings.extend(crate::load_settings().err().map(|error| error.to_string()));
        warnings.extend(refused);
        (available, warnings)
    }
    pub fn rows(&self) -> Vec<(String, String)> {
        self.available().into_iter().map(|model| (model.provider, model.id)).collect()
    }
    pub fn signed_in(&self, provider: &str) -> bool {
        monolex_auth::probe_for_request(provider).is_ok_and(|auth| auth.is_some())
    }
    pub fn thinking(&self, provider: &str, id: &str) -> Result<Option<(Vec<String>, String)>, Error> {
        if let Some(model) = self.available().into_iter().find(|model| model.provider == provider && model.id == id) {
            return Ok(Some((model.thinking_levels, model.default_thinking)));
        }
        let Ok(found) = monolex_ai::providers::catalog::catalog_model(provider, id) else { return Ok(None); };
        found.map(monolex_ai::model_catalog::CatalogModel::from_embedded).transpose()
            .map(|catalog| catalog.map(|catalog| (catalog.supported_thinking_levels, catalog.default_thinking)))
            .map_err(|error| Error::Usage(error.to_string()))
    }
    pub fn recent(&self) -> Vec<String> { store::recent::load(&self.agent_dir).unwrap_or_default() }
    pub fn chose(&self, provider: &str, model: &str) {
        if let Err(error) = store::recent::record(&self.agent_dir, provider, model) { eprintln!("recent models were not saved: {error}"); }
    }
    pub fn saved(&self) -> Value {
        preferences::visible(&preferences::load(&self.agent_dir, &self.display))
    }
    pub fn default_thinking(&self) -> Option<String> {
        preferences::default_thinking(&self.saved()).and_then(|level| crate::rpc::parse_thinking_level(&level).ok())
    }
    pub fn save_default(&self, updates: Map<String, Value>) -> Result<Value, Error> {
        Ok(preferences::visible(&preferences::save(&self.agent_dir, &self.display, updates).map_err(Error::Usage)?))
    }
    pub fn default_pair(&self) -> Result<(String, String), Error> {
        if let Some(pair) = preferences::default_pair(&self.saved()).filter(|(provider, _)| self.signed_in(provider)) { return Ok(pair); }
        let mut rows = self.available();
        if let Some(pair) = store::recent::used_last(&self.agent_dir, |provider, id| rows.iter().any(|row| row.provider == provider && row.id == id)) { return Ok(pair); }
        if rows.is_empty() { rows = store::curated(); }
        let first = rows.first().ok_or_else(|| Error::Usage("the curated model list is empty".into()))?;
        let chosen = rows.iter().find(|row| row.provider == first.provider && row.default_model == Some(true)).unwrap_or(first);
        Ok((chosen.provider.clone(), chosen.id.clone()))
    }
    pub fn boot_pair(&self, provider: Option<String>, model: Option<String>) -> Result<(String, String), Error> {
        if provider.is_none() && model.is_none() { return self.default_pair(); }
        let saved = preferences::default_pair(&self.saved());
        let listed: Vec<_> = self.rows().into_iter().filter(|(p, m)|
            provider.as_ref().is_none_or(|named| named == p) && model.as_ref().is_none_or(|named| named == m)).collect();
        let preferred = listed.iter().find(|(p, m)| saved.as_ref().is_some_and(|(sp, sm)| sp == p && (model.is_some() || sm == m)));
        if let Some(found) = preferred.or(listed.first()).cloned() { return Ok(found); }
        match (provider, model) {
            (Some(provider), Some(model)) => Ok((provider, model)),
            (provider, model) => match self.registry().into_iter().find(|entry|
                provider.as_ref().is_none_or(|named| named == &entry.provider)
                    && model.as_ref().is_none_or(|named| named == &entry.id)) {
                Some(entry) => Ok((entry.provider, entry.id)),
                None => self.default_pair(),
            },
        }
    }
    pub fn refresh_all(&self) -> Value {
        let (sender, receiver) = mpsc::channel();
        let asked = store::refresh::signed_in();
        for provider in asked.iter().cloned() {
            let (found, dir, asking) = (sender.clone(), self.agent_dir.clone(), provider.clone());
            let started = std::thread::Builder::new().name(format!("oxv1-models-{provider}"))
                .spawn(move || { let outcome = discover(&asking, &dir); let _ = found.send((asking, outcome)); });
            if let Err(error) = started {
                let outcome = json!({"provider":provider,"status":"failed","error":error.to_string()});
                let _ = sender.send((provider, outcome));
            }
        }
        drop(sender);
        let deadline = Instant::now() + DISCOVERY;
        let mut outcomes = std::collections::BTreeMap::new();
        while outcomes.len() < asked.len() {
            let Ok((provider, outcome)) = receiver.recv_timeout(deadline.saturating_duration_since(Instant::now())) else { break };
            outcomes.insert(provider, outcome);
        }
        let providers: Vec<Value> = asked.iter().map(|provider| outcomes.remove(provider)
            .unwrap_or_else(|| json!({"provider":provider,"status":"failed","error":"Model discovery timed out"}))).collect();
        let failed = providers.iter().any(|outcome| outcome["status"] == "failed");
        json!({"status":if failed {"failed"} else {"ready"},"providers":providers})
    }
    pub fn refresh_within(&self, bound: Duration) -> Value {
        let (sender, receiver) = mpsc::channel();
        let store = self.clone();
        match std::thread::Builder::new().name("oxv1-models-refresh".into()).spawn(move || { let _ = sender.send(store.refresh_all()); }) {
            Ok(_) => receiver.recv_timeout(bound).unwrap_or_else(|_| refresh_timed_out()),
            Err(error) => json!({"status":"failed","providers":[],"error":error.to_string()}),
        }
    }
}

pub fn refresh_timed_out() -> Value { json!({"status":"failed","providers":[],"error":"Model discovery timed out"}) }

fn discover(provider: &str, dir: &Path) -> Value {
    use monolex_ai::model_store::refresh;
    match refresh::due(provider, dir, 60_000) {
        Ok(false) => json!({"provider":provider,"status":"cached"}),
        Ok(true) => match refresh::fetch(provider, dir) {
            Ok(count) => json!({"provider":provider,"status":"refreshed","models":count}),
            Err(error) => {
                let _ = crate::host::ui_auth_policy::resolve(provider);
                crate::host::ui_auth_policy::heard(provider, &error);
                json!({"provider":provider,"status":"failed","error":error})
            },
        },
        Err(error) => json!({"provider":provider,"status":"failed","error":error}),
    }
}

pub fn listed() -> Result<(Vec<Model>, Vec<String>), Error> { Ok(Store::current()?.listed()) }
pub fn rows() -> Result<Vec<(String, String)>, Error> { Ok(Store::current()?.rows()) }
pub fn named_pair(current: &str, model: &str) -> Option<(String, String)> {
    let (provider, id) = model.split_once('/')?;
    (!id.is_empty() && (monolex_ai::get_builtin_providers().contains(&provider) || monolex_auth::server(provider).is_some())
        && !rows().is_ok_and(|rows| rows.iter().any(|(listed, listed_id)| listed == current && listed_id == model)))
        .then(|| (provider.to_owned(), id.to_owned()))
}
pub fn passive_catalog() -> Result<Value, Error> { Store::current()?.passive_catalog() }
pub fn thinking(provider: &str, id: &str) -> Result<Option<(Vec<String>, String)>, Error> { Store::current()?.thinking(provider, id) }
pub(crate) fn codex_effort(provider: &str, model: &str, selected: Option<&str>) -> Option<String> {
    if provider != "openai-codex" { return None; }
    Store::current().ok()?.registry().into_iter()
        .find(|row| row.provider == provider && row.id == model)?.codex_effort(selected)
}
pub fn saved() -> Result<Value, Error> { Ok(Store::current()?.saved()) }
pub fn default_thinking() -> Result<Option<String>, Error> { Ok(Store::current()?.default_thinking()) }
pub(crate) fn request_thinking(provider: &str, id: &str, selected: &str) -> Option<String> {
    if provider == "openrouter" {
        if let Some(row) = Store::current().ok()
            .and_then(|store| store.registry().into_iter().find(|row| row.provider == provider && row.id == id)) {
            return row.openrouter_effort(Some(selected));
        }
    }
    (!selected.is_empty()).then(|| selected.to_owned())
}
pub fn default_pair() -> Result<(String, String), Error> { Store::current()?.default_pair() }
pub fn boot_pair(provider: Option<String>, model: Option<String>) -> Result<(String, String), Error> { Store::current()?.boot_pair(provider, model) }
pub fn refresh_all() -> Value {
    Store::current().map_or_else(|error| json!({"status":"failed","providers":[],"error":error.to_string()}), |store| store.refresh_all())
}

