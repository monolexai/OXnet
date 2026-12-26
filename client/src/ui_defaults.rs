use crate::{err, Client, Result};
use serde_json::{json, Value};

fn persist(request: &Value) -> Result<bool> {
    match request.get("persist") {
        None | Some(Value::Bool(false)) => Ok(false),
        Some(Value::Bool(true)) => Ok(true),
        _ => Err(err("persist must be a boolean")),
    }
}

fn text<'a>(request: &'a Value, key: &str) -> Result<&'a str> {
    request[key].as_str().filter(|value| !value.is_empty() && value.trim() == *value)
        .ok_or_else(|| err(format!("{key} must be a nonempty string")))
}

fn default_change(request: &Value, current_provider: &str) -> Result<Value> {
    if !persist(request)? { return Err(err("saving model defaults requires persist:true")); }
    match request["type"].as_str() {
        Some("set_model") => {
            let model = text(request, "modelId")?;
            let provider = match request.get("provider") {
                None => current_provider,
                Some(_) => text(request, "provider")?,
            };
            Ok(json!({"kind":"model","provider":provider,"model":model}))
        }
        Some("set_thinking_level") => Ok(json!({"kind":"thinking","level":text(request,"level")?})),
        Some("set_model_thinking_level") => {
            let key = text(request, "modelKey")?;
            let (provider, model) = key.split_once('/').filter(|(provider, model)| !provider.is_empty() && !model.is_empty())
                .ok_or_else(|| err("modelKey must contain the exact provider/model"))?;
            let level = match request.get("level") {
                Some(Value::Null) => Value::Null,
                Some(Value::String(level)) if !level.is_empty() => json!(level),
                _ => return Err(err("level must be a string or explicit null")),
            };
            Ok(json!({"kind":"model_thinking","model_key":format!("{provider}/{model}"),"level":level}))
        }
        Some("set_model_role") => {
            let role = text(request, "role")?;
            let model = match request.get("model") {
                Some(Value::Null) => Value::Null,
                Some(Value::String(value)) if !value.is_empty() => json!(value),
                _ => return Err(err("model must be provider/model or null")),
            };
            Ok(json!({"kind":"model_role","role":role,"model":model}))
        }
        Some("set_prediction") => {
            let enabled = request["enabled"].as_bool().ok_or_else(|| err("enabled must be boolean"))?;
            Ok(json!({"kind":"prediction","enabled":enabled}))
        }
        _ => Err(err("unsupported model default action")),
    }
}

impl Client {
    pub(crate) fn ui_defaults_state(&mut self) -> Result<Value> {
        self.wire.call(json!({"type":"get_model_defaults","session":self.session}))
    }

    pub(crate) fn apply_session_model(&mut self, provider: &str, model: &str, explicit_thinking: Option<&str>) -> Result<Value> {
        let receipt = if let Some(level) = explicit_thinking {
            self.set_session_model(provider, model, level)?
        } else if self.info["common_ui"]["model_defaults"] == true {
            let writer = self.writer()?;
            self.wire.call(json!({"type":"select_session_model","writer":writer,"session":self.session,
                "provider":provider,"model":model}))?
        } else {
            let (_, _, thinking) = self.pair()?;
            let thinking = self.selected_thinking(provider, model, Some(&thinking));
            self.set_session_model(provider, model, &thinking)?
        };
        if let Some(refusal) = receipt["refusal"].as_str() { return Err(err(refusal.to_owned())); }
        self.setting_changed = true;
        let mut answer = json!({"provider":receipt["provider"],"id":receipt["model"],"thinkingLevel":receipt["thinking"],
            "configuredThinking":if receipt["auto"] == true { json!("auto") } else { receipt["thinking"].clone() }});
        if receipt["pending"] == true { answer["pending"] = json!(true); self.setting_waits = true; }
        if let Some(window) = self.context_window(receipt["provider"].as_str().unwrap_or_default(), receipt["model"].as_str().unwrap_or_default()) {
            answer["contextWindow"] = json!(window);
        }
        Ok(answer)
    }

    pub(crate) fn model_role_facts(&mut self) -> (Value, Value) {
        let saved = self.ui_defaults_state().ok().map(|v| v["savedDefaults"].clone()).unwrap_or_else(|| json!({}));
        let roles = saved.get("modelRoles").cloned().filter(Value::is_object).unwrap_or_else(|| json!({}));
        let current = self.pair().ok().filter(|(p, m, _)| !p.is_empty() && !m.is_empty());
        let mut facts = Vec::new();
        for role in ["task", "compact", "plan"] {
            let configured = roles[role].as_str().and_then(|s| s.split_once('/')).filter(|(p, m)| !p.is_empty() && !m.is_empty());
            let selected = match configured {
                Some((p, m)) => Some((p.to_owned(), m.to_owned(), true)),
                None => current.as_ref().map(|(p, m, _)| (p.clone(), m.clone(), false)),
            };
            if let Some((provider, id, is_configured)) = selected {
                let key = format!("{provider}/{id}");
                let mut fact = json!({"role":role,"model":key,"configured":is_configured});
                let level = saved["modelThinkingLevels"][&key].as_str()
                    .map(|l| (l.to_owned(), "configured_model"))
                    .or_else(|| current.as_ref().filter(|(p, m, _)| p == &provider && m == &id).map(|(_, _, t)| (t.clone(), "session_model")));
                if let Some((thinking, source)) = level.filter(|(t, _)| !t.is_empty()) {
                    fact["thinking"] = json!(thinking);
                    fact["thinkingSource"] = json!(source);
                }
                facts.push(fact);
            }
        }
        (roles, Value::Array(facts))
    }

    pub(crate) fn apply_role_mention(&mut self, text: &str) {
        let trimmed = text.trim_start();
        let Some(role) = ["@task", "@compact", "@plan"].into_iter().find(|tag| {
            trimmed.strip_prefix(tag).is_some_and(|rest| rest.is_empty() || rest.starts_with(char::is_whitespace))
        }) else {
            return;
        };
        let role = &role[1..];
        let Ok(defaults) = self.ui_defaults_state() else { return };
        let Some(target) = defaults["savedDefaults"]["modelRoles"][role].as_str() else { return };
        let Some((provider, model)) = target.split_once('/').filter(|(p, m)| !p.is_empty() && !m.is_empty()) else { return };
        let _ = self.apply_session_model(provider, model, None);
    }

    pub(crate) fn ui_model_command(&mut self, request: &Value) -> Result<Value> {
        let saved = persist(request)?;
        let kind = request["type"].as_str().ok_or_else(|| err("model action type required"))?;
        if saved || matches!(kind, "set_model_thinking_level" | "set_model_role") {
            let mut normalized = request.clone();
            if kind == "set_model_role" {
                normalized["persist"] = json!(true);
            }
            let provider = if kind == "set_model" && request.get("provider").is_none() {
                self.pair()?.0
            } else { String::new() };
            let change = default_change(&normalized, &provider)?;
            let writer = self.writer()?;
            let receipt = self.wire.call(json!({"type":"set_model_defaults","writer":writer,"change":change}))?;
            if let Some(refusal) = receipt["refusal"].as_str() { return Err(err(refusal.to_owned())); }
            return Ok(receipt);
        }
        match kind {
            "set_model" => {
                let model = text(request, "modelId")?.to_owned();
                let provider = match request.get("provider") {
                    None => self.pair()?.0,
                    Some(_) => text(request, "provider")?.to_owned(),
                };
                let explicit_thinking = match request.get("thinkingLevel") {
                    None => None,
                    Some(_) => Some(text(request, "thinkingLevel")?.to_owned()),
                };
                self.apply_session_model(&provider, &model, explicit_thinking.as_deref())
            }
            "set_thinking_level" => {
                let level = text(request, "level")?.to_owned();
                let (provider, model, _) = self.pair()?;
                let receipt = self.set_session_model(&provider, &model, &level)?;
                let mut answer = json!({"level":receipt["thinking"],"pending":receipt["pending"]==true});
                if receipt["auto"] == true {
                    answer["level"] = json!("auto");
                    answer["resolved"] = receipt["thinking"].clone();
                }
                Ok(answer)
            }
            "cycle_thinking_level" => {
                let (provider, model, current) = self.pair()?;
                let levels: Vec<String> = self.model_levels(&provider, &model).iter()
                    .filter_map(|value| value.as_str().map(str::to_owned)).collect();
                if levels.is_empty() { return Ok(json!({"level":current})); }
                let at = levels.iter().position(|level| level == &current).map_or(0, |at| (at + 1) % levels.len());
                let level = &levels[at];
                let receipt = self.set_session_model(&provider, &model, level)?;
                Ok(json!({"level":receipt["thinking"],"pending":receipt["pending"]==true}))
            }
            _ => Err(err("unsupported model action")),
        }
    }
}

