use super::worker::Config;
use crate::{auto_thinking, models::Store, Error};
use monolex_ai::model_store::preferences;
use serde::Deserialize;
use serde_json::{json, Map, Value};

#[derive(Debug, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub(super) enum Change {
    Model { provider: String, model: String },
    Thinking { level: String },
    ModelThinking { model_key: String, level: Value },
    ModelRole { role: String, model: Value },
    Prediction { enabled: bool },
}

fn name(value: &str) -> Result<(), Error> {
    if value.is_empty() || value.len() > 256 || value.trim() != value
        || value.chars().any(char::is_control)
    { return Err(Error::Usage("model/provider identifier must be 1..256 non-control bytes".into())); }
    Ok(())
}

fn pair(provider: &str, model: &str) -> Result<(), Error> {
    name(provider)?;
    name(model)?;
    if provider.contains('/') { return Err(Error::Usage("provider identifier cannot contain /".into())); }
    Ok(())
}

fn split_key(key: &str) -> Result<(&str, &str), Error> {
    let (provider, model) = key.split_once('/').ok_or_else(|| Error::Usage("model key must be provider/model".into()))?;
    pair(provider, model)?;
    Ok((provider, model))
}

fn effort(value: &str) -> Result<String, Error> {
    crate::rpc::parse_thinking_level(value).map_err(Error::Usage)
}

pub(super) fn parse(value: &Value) -> Result<Change, Error> {
    if value.to_string().len() > 2048 { return Err(Error::Usage("model default change is too large".into())); }
    let mut change: Change = serde_json::from_value(value.clone())
        .map_err(|_| Error::Usage("invalid model default change".into()))?;
    match &mut change {
        Change::Model { provider, model } => pair(provider, model)?,
        Change::Thinking { level } if level == "auto" => {}
        Change::Thinking { level } => *level = effort(level)?,
        Change::ModelThinking { model_key, level } => {
            split_key(model_key)?;
            if !level.is_null() {
                *level = json!(effort(level.as_str().ok_or_else(|| Error::Usage("model effort must be a string or null".into()))?)?);
            }
        }
        Change::ModelRole { role, model } => {
            if !matches!(role.as_str(), "task" | "compact" | "plan") {
                return Err(Error::Usage("model role must be task, compact, or plan".into()));
            }
            if !model.is_null() {
                let text = model.as_str().ok_or_else(|| Error::Usage("model role target must be provider/model or null".into()))?;
                split_key(text)?;
            }
        }
        Change::Prediction { .. } => {}
    }
    Ok(change)
}

pub(super) fn read(store: &Store) -> Value { with_levels(store.saved()) }

fn with_levels(mut saved: Value) -> Value {
    if saved.get("modelThinkingLevels").is_none() { saved["modelThinkingLevels"] = json!({}); }
    if saved.get("modelRoles").is_none() { saved["modelRoles"] = json!({}); }
    if saved.get("predictionEnabled").is_none() { saved["predictionEnabled"] = json!(false); }
    saved
}

fn saved_level(saved: &Value, provider: &str, model: &str) -> Option<String> {
    preferences::model_thinking(saved, provider, model).and_then(|level| effort(level.as_str()?).ok())
}

pub(super) fn save(store: &Store, change: &Change) -> Result<Value, Error> {
    let mut updates = Map::new();
    match change {
        Change::Model { provider, model } => {
            updates.insert("defaultProvider".into(), json!(provider));
            updates.insert("defaultModel".into(), json!(model));
        }
        Change::Thinking { level } => {
            if level == "auto" { auto_thinking::chosen(&["low".into()], "").map_err(|why| Error::Usage(why.into()))?; }
            updates.insert("defaultThinkingLevel".into(), json!(level));
        }
        Change::ModelThinking { model_key, level } => {
            let mut levels = read(store)["modelThinkingLevels"].as_object().cloned().unwrap_or_default();
            if level.is_null() { levels.remove(model_key); }
            else { levels.insert(model_key.clone(), level.clone()); }
            updates.insert("modelThinkingLevels".into(), Value::Object(levels));
        }
        Change::ModelRole { role, model } => {
            let mut roles = read(store)["modelRoles"].as_object().cloned().unwrap_or_default();
            if model.is_null() { roles.remove(role); }
            else { roles.insert(role.clone(), model.clone()); }
            updates.insert("modelRoles".into(), Value::Object(roles));
        }
        Change::Prediction { enabled } => {
            updates.insert("predictionEnabled".into(), json!(enabled));
        }
    }
    Ok(json!({"savedOnly":true,"savedDefaults":with_levels(store.save_default(updates)?)}))
}

pub(super) fn fresh_model(store: &Store, boot: &Config) -> Result<(String, String, String), Error> {
    let saved = read(store);
    let (provider, model) = match preferences::default_pair(&saved).filter(|(provider, _)| store.signed_in(provider)) {
        Some(pair) => pair,
        None if boot.local_runtime.is_some() || boot.named && store.signed_in(&boot.provider) => (boot.provider.clone(), boot.model.clone()),
        None => store.default_pair()?,
    };
    let inherited = |level: &str| crate::selected_thinking(&provider, &model, &effort(level)?);
    let level = match (saved_level(&saved, &provider, &model), store.default_thinking()) {
        (Some(level), _) => level,
        (None, Some(level)) => inherited(&level)?,
        (None, None) if provider == boot.provider && model == boot.model => effort(&boot.thinking)?,
        (None, None) if boot.named => inherited(&boot.thinking)?,
        (None, None) => super::transport::startup_thinking(&provider, &model, None, "")?,
    };
    Ok((provider, model, level))
}

pub(super) fn starts_automatically(store: &Store, provider: &str, model: &str, level: &str) -> bool {
    let saved = read(store);
    let levels = || store.thinking(provider, model).ok().flatten().map(|(levels, _)| levels).unwrap_or_default();
    saved["defaultThinkingLevel"] == "auto" && saved_level(&saved, provider, model).is_none() && auto_thinking::chosen(&levels(), level).is_ok()
}

pub(super) fn select_thinking(store: &Store, provider: &str, model: &str, current: &str) -> Result<String, Error> {
    pair(provider, model)?;
    if let Some(level) = saved_level(&read(store), provider, model) { return Ok(level); }
    let retained = effort(current)?;
    crate::selected_thinking(provider, model, &retained)
}

