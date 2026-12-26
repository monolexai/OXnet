use super::worker::Config;
use crate::Error;
use ox_host_wire::delegation::Policy;

pub(crate) fn grant(config:&Config,parent_names:&[String],selected:Option<&[String]>)->Result<Vec<String>,Error> {
    config.delegation.validate().map_err(Error::Deny)?;
    let mut granted:Vec<_>=parent_names.iter().filter(|name| {
        config.delegation.tools.contains(name)
            && !config.limits.asks(name)
            && !config.approval.as_ref().is_some_and(|policy|policy.tools.contains(name))
    }).cloned().collect();
    if let Some(selected)=selected {
        Policy{tools:selected.to_vec()}.validate().map_err(Error::Deny)?;
        if selected.iter().any(|name|!granted.contains(name)) {
            return Err(Error::Deny("requested child tool was not granted by the accepted parent".into()));
        }
        granted.retain(|name|selected.contains(name));
    }
    Ok(granted)
}

pub(crate) fn role_ceiling(names:&[String])->&'static str {
    if names.is_empty(){"none"}
    else if names.iter().all(|name|matches!(name.as_str(),"read"|"ls"|"find"|"grep")){"read_only"}
    else{"inherit"}
}

pub(crate) struct RemoteCeilings<'a> {
    pub role: &'a [String],
    pub target_compiled: &'a [String],
    pub receiver_grant: &'a [String],
    pub target_policy: &'a [String],
    pub target_approval: &'a [String],
}

pub(crate) fn remote_grant(config: &Config, parent_names: &[String],
    selected: &[String], ceilings: RemoteCeilings<'_>, remote_depth: u64) -> Result<Vec<String>, Error> {
    if remote_depth != ox_host_wire::remote_child::MAX_REMOTE_DEPTH {
        return Err(Error::Deny("remote child depth exceeds the leaf profile".into()));
    }
    let granted = grant(config, parent_names, Some(selected))?;
    if selected.iter().any(|name| !matches!(name.as_str(), "read"|"ls"|"find"|"grep"|"write"|"edit"|"bash")) {
        return Err(Error::Deny("tool has no admitted remote child leaf protocol".into()));
    }
    ox_host_wire::remote_child::require_tools(selected,
        &[&granted, ceilings.role, ceilings.target_compiled, ceilings.receiver_grant, ceilings.target_policy],
        ceilings.target_approval).map_err(|_| Error::Deny("requested remote tool exceeds an accepted ceiling".into()))?;
    Ok(granted)
}

