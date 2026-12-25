use crate::{Error,host::worker::Config};
use serde_json::Value;
pub(crate) fn apply(args:&Value,config:&mut Config)->Result<Option<Vec<String>>,Error> {
    args.get("tools").map(|value| {
        let list=value.as_array().filter(|v|v.len()<=ox_host_wire::delegation::MAX_TOOLS).ok_or_else(||Error::Deny("child tools must be a bounded subset".into()))?;
        let mut tools=Vec::new();
        for name in list {
            let Some(name)=name.as_str().filter(|s|ox_host_wire::delegation::known_tool(s)) else {continue;};
            if tools.iter().any(|n|n==name) {continue;}
            if !config.delegation.tools.iter().any(|tool|tool==name) {return Err(Error::Deny("child tool exceeds accepted delegation policy".into()));}
            tools.push(name.to_owned());
        }
        Ok(tools)
    }).transpose()
}
