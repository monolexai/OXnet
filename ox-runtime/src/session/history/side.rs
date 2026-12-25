use crate::{host::worker::Config, managed_context, Error};
use monolex_ai::{prompt_cache::InheritedCacheRoute, LlmMsg, ToolSpec};
use rusqlite::{params, Connection};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{collections::HashSet, path::Path};

#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct Basis {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) binding: Option<InheritedCacheRoute>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub(crate) delegated: bool,
    provider: String,
    model: String,
    thinking: Option<String>,
    instructions: Vec<String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    developer_prefix: bool,
    tools: Vec<Tool>,
}

#[derive(Clone, Serialize, Deserialize)]
struct Tool {
    name: String,
    description: String,
    parameters: Value,
}

impl Basis {
    pub(crate) fn at(
        db: &Connection,
        header: &Value,
        cut: Option<&str>,
        revision: Option<i64>,
    ) -> Option<Self> {
        let session = header["id"].as_str()?;
        let step = crate::journal::request_store::basis_step(db, session, cut, revision).ok().flatten();
        let row = db.query_row(
            "WITH selected AS MATERIALIZED (
                 SELECT operation_id,step_id,request FROM model_steps WHERE rowid=?1
             )
             SELECT json_extract(s.request,'$.provider'), json_extract(s.request,'$.model'),
                    json_extract(s.request,'$.thinking'), json_extract(s.request,'$.tools'),
                    (SELECT json_group_array(json_extract(m.value,'$.text')) FROM json_each(s.request,'$.messages') m
                     WHERE m.key < COALESCE((SELECT MIN(n.key) FROM selected b, json_each(b.request,'$.messages') n
                                   WHERE json_extract(n.value,'$.role') != 'system'),json_array_length(s.request,'$.messages'))),
                    COALESCE(json_extract(s.request,'$.messages[0].developer_prefix'),0),
                    (SELECT json_extract(a.outcome,'$.usage_evidence.cache_routing.binding') FROM model_attempts a
                       WHERE a.operation_id=s.operation_id AND a.step_id=s.step_id AND a.outcome IS NOT NULL ORDER BY a.rowid DESC LIMIT 1)
             FROM selected s",
            [step], |r| Ok((r.get::<_,String>(0)?, r.get::<_,String>(1)?,
                r.get::<_,Option<String>>(2)?, r.get::<_,String>(3)?, r.get::<_,String>(4)?,
                r.get::<_,bool>(5)?,r.get::<_,Option<String>>(6)?)),
        ).ok();
        if let Some((provider, model, thinking, tools, instructions, developer_prefix, binding)) = row {
            return Some(Self {
                binding: binding.and_then(|v| serde_json::from_str(&v).ok()),
                delegated: false,
                provider,
                model,
                thinking,
                tools: serde_json::from_str(&tools).ok()?,
                instructions: serde_json::from_str(&instructions).ok()?,
                developer_prefix,
            });
        }
        Self::stored(db, header)
    }

    pub(crate) fn stored(db: &Connection, header: &Value) -> Option<Self> {
        let id = header["id"].as_str()?;
        let raw: Option<String> = db
            .query_row(
                "SELECT basis FROM session_fork_prompt_basis WHERE session_id=?1",
                [id],
                |r| r.get(0),
            )
            .ok();
        raw.and_then(|s| serde_json::from_str(&s).ok()).or_else(|| {
            serde_json::from_value(header.get("forkPromptBases")?.get(id)?.clone()).ok()
        })
    }

    pub(crate) fn save(db: &Connection, id: &str, basis: Option<Self>) -> Result<(), Error> {
        if let Some(basis) = basis {
            db.execute_batch("CREATE TABLE IF NOT EXISTS session_fork_prompt_basis(session_id TEXT PRIMARY KEY,basis TEXT NOT NULL)")?;
            db.execute(
                "INSERT INTO session_fork_prompt_basis(session_id,basis) VALUES(?1,?2)",
                params![id, serde_json::to_string(&basis)?],
            )?;
        }
        Ok(())
    }

    pub(crate) fn use_for(
        &self,
        provider: &str,
        model: &str,
        thinking: Option<&str>,
        effort_updates: bool,
        tools: &[ToolSpec],
    ) -> bool {
        self.provider == provider
            && self.model == model
            && (effort_updates || self.thinking.as_deref() == thinking)
            && self.tools.len() == tools.len()
            && self.tools.iter().zip(tools).all(|(a, b)| {
                a.name == b.name && a.description == b.description && a.parameters == b.parameters
            })
    }

    pub(crate) fn system(&self) -> Vec<LlmMsg> {
        self.instructions
            .iter()
            .enumerate()
            .map(|(index, text)| {
                let role = if index == 0 && self.developer_prefix { "developer" } else { "system" };
                managed_context::message(role, text.clone().into())
            })
            .collect()
    }

    pub(crate) fn same_system(&self, messages: &[LlmMsg]) -> bool {
        self.instructions.iter().map(String::as_str).eq(messages
            .iter()
            .take_while(|m| matches!(m.role.as_str(), "system" | "developer"))
            .map(|m| m.text.as_str()))
    }
}

pub(crate) struct Input {
    pub messages: Vec<LlmMsg>,
    pub tools: Vec<ToolSpec>,
    pub thinking: Option<String>,
    pub route: Option<InheritedCacheRoute>,
}

pub(crate) fn replay(db: &Connection, step: &str) -> Option<Input> {
    let raw: String = db
        .query_row(
            "SELECT request FROM model_steps WHERE step_id=?1 ORDER BY rowid DESC LIMIT 1",
            [step],
            |r| r.get(0),
        )
        .ok()?;
    let mut request: Value = serde_json::from_str(&raw).ok()?;
    let mut messages = Vec::new();
    for item in request["messages"].as_array_mut()? {
        if item["images"]
            .as_array()
            .is_some_and(|images| !images.is_empty())
        {
            return None;
        }
        item["ts"] = json!("");
        let developer_prefix = item["developer_prefix"].as_bool() == Some(true);
        let mut message: crate::ChatMsg = serde_json::from_value(item.take()).ok()?;
        if developer_prefix {
            message.role = "developer".into();
        }
        if message.role == "tool" {
            return None;
        }
        messages.push(crate::to_llm(&message));
    }
    let tools: Vec<Tool> = serde_json::from_value(request["tools"].take()).ok()?;
    Some(Input {
        messages,
        tools: tools
            .into_iter()
            .map(|t| ToolSpec {
                name: t.name,
                description: t.description,
                parameters: t.parameters,
            })
            .collect(),
        thinking: request["thinking"].as_str().map(str::to_owned),
        route: None,
    })
}

pub(crate) struct Cut {
    revision: i64,
    header: Value,
    leaf: Option<String>,
}

pub(crate) fn cut(root: &Path, session: &str) -> Result<Cut, Error> {
    let (revision, head) =
        super::head(root, session)?.ok_or_else(|| Error::Usage("session missing".into()))?;
    Ok(Cut {
        revision,
        header: head.header,
        leaf: head.leaf_id,
    })
}

pub(crate) fn capture(
    config: &Config,
    session: &str,
    cut: Cut,
    question: &str,
) -> Result<Input, Error> {
    let mut db = super::open(&config.root)?;
    let tx = db.transaction()?;
    let basis = Basis::at(&tx, &cut.header, cut.leaf.as_deref(), Some(cut.revision))
        .filter(|b| b.provider == config.provider && b.model == config.model);
    let quota = crate::host::memory::context_quota();
    let history = super::managed::load_at_in(
        &tx,
        session,
        cut.leaf.as_deref(),
        quota.clone(),
        || Ok(()),
    )?;
    tx.commit()?;
    let route = InheritedCacheRoute::capture_at(
        &cut.header,
        &config.provider,
        &config.model,
        basis.as_ref().and_then(|b| b.binding.as_ref()),
    );
    let (mut messages, tools, thinking) = if let Some(basis) = basis {
        let system = basis.system();
        let specs = basis
            .tools
            .into_iter()
            .map(|t| ToolSpec {
                name: t.name,
                description: t.description,
                parameters: t.parameters,
            })
            .collect();
        (system, specs, basis.thinking)
    } else {
        let tools = if cut.header.get("childContext").is_some() {
            Vec::new()
        } else {
            crate::tools::specs()
        };
        let names = crate::tool_names_for(&tools);
        let cwd = cut.header["cwd"]
            .as_str()
            .map(Path::new)
            .unwrap_or(&config.root);
        let system = crate::system_prompt::capture_inputs_for(
            None,
            cwd,
            &crate::system_prompt::agent_dir(),
            &names,
            config.limits.bare(),
        )?
        .render(&names)?;
        let role = monolex_ai::api::openai_codex_responses::base_instruction_role(&config.provider, &config.model);
        (
            vec![managed_context::message(role, system.into())],
            tools,
            Some(config.thinking.clone()),
        )
    };
    if let Some(history) = history {
        let mut open = HashSet::new();
        let mut before_calls = messages.len();
        for document in history.entries.iter() {
            let Some(message) = managed_context::entry(document.root(), quota.clone())?
            else {
                continue;
            };
            if !message.tool_calls.is_empty() {
                if open.is_empty() {
                    before_calls = messages.len();
                }
                open.extend(
                    message
                        .tool_calls
                        .iter()
                        .map(|call| call.id.as_str().to_owned()),
                );
            }
            if let Some(id) = &message.tool_call_id {
                open.remove(id);
            }
            messages.push(message);
        }
        if !open.is_empty() {
            messages.truncate(before_calls);
        }
    }
    messages.push(managed_context::message("user",format!(
        "Answer this side question in text without using tools or continuing the main task.\n\n{question}").into()));
    Ok(Input {
        messages,
        tools,
        thinking,
        route,
    })
}
