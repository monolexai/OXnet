use serde_json::Value;
use std::borrow::Cow;

fn display(value: &mut Value) -> Option<Value> {
    if !value.get("displayOutput").is_some_and(Value::is_string) {
        return None;
    }
    value.as_object_mut()?.remove("displayOutput")
}

pub(crate) fn result(value: &mut Value) {
    let compatible = value["content"].is_string()
        || value["content"]
            .as_array()
            .is_some_and(|blocks| blocks.iter().any(|block| block["type"] == "text"));
    if !compatible {
        return;
    }
    let Some(display) = display(value) else {
        return;
    };
    if let Some(blocks) = value["content"].as_array_mut() {
        if let Some(block) = blocks.iter_mut().find(|block| block["type"] == "text") {
            block["text"] = display;
        }
    } else {
        value["content"] = display;
    }
}

pub(crate) fn bash_result(value: &mut Value) {
    if !value["output"].is_string() {
        return;
    }
    if let Some(display) = display(value) {
        value["output"] = display;
    }
}

pub(crate) fn entries(entries: &mut [Value]) {
    for entry in entries {
        let Some(message) = entry.get_mut("message") else {
            continue;
        };
        match message["role"].as_str() {
            Some("toolResult" | "tool") => result(message),
            Some("bashExecution") => bash_result(message),
            _ => {}
        }
    }
}

pub(crate) fn page(value: &mut Value) {
    if let Some(rows) = value["entries"].as_array_mut() {
        entries(rows);
    }
}

pub(crate) fn tree(value: &mut Value) {
    let Some(roots) = value["tree"].as_array_mut() else {
        return;
    };
    let mut pending: Vec<&mut Value> = roots.iter_mut().collect();
    while let Some(node) = pending.pop() {
        if let Some(fields) = node.as_object_mut() {
            for (name, value) in fields {
                match name.as_str() {
                    "entry" => entries(std::slice::from_mut(value)),
                    "children" => {
                        if let Some(children) = value.as_array_mut() {
                            pending.extend(children.iter_mut());
                        }
                    }
                    _ => {}
                }
            }
        }
    }
}

pub(crate) fn event(value: &Value) -> Cow<'_, Value> {
    if value["type"] != "tool_execution_end"
        || !value
            .pointer("/result/displayOutput")
            .is_some_and(Value::is_string)
    {
        return Cow::Borrowed(value);
    }
    let mut painted = value.clone();
    result(&mut painted["result"]);
    Cow::Owned(painted)
}

