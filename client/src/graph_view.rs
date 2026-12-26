use serde_json::Value;
fn field(v:&Value,key:&str)->String {
    match &v[key] {
        Value::String(s)=>s.chars().take(256).flat_map(char::escape_default).collect(),
        Value::Number(n)=>n.to_string(),Value::Bool(b)=>b.to_string(),_=>"unobserved".into(),
    }
}
fn actor(v:&Value)->String {format!("{}/{}",field(v,"session"),field(v,"operation"))}
pub(crate) fn render(page:&Value)->String {
    let nodes=page["nodes"].as_array().map(Vec::as_slice).unwrap_or_default();
    let mut lines=vec![format!("Graph {} | family {} | logical nodes {}",actor(&page["selected"]),field(page,"family"),field(page,"logical_nodes"))];
    for node in nodes {
        let relation=if node["parent"].is_null(){"root"}else{"child"};
        lines.push(format!("d={} {relation} {} state={} placement={} gate={}",field(node,"depth"),actor(&node["admission"]),field(node,"state"),field(node,"executor"),
            if node["gate"]["open"]==true{"open"}else if node["gate"]["open"]==false{"closed"}else{"unobserved"}));
        if relation=="child" {lines.push(format!("  parent={} dependency={}",actor(&node["parent"]["admission"]),field(&node["parent"],"dependency")));}
        lines.push(format!("  segment={}/epoch{}/{} outcome={}",field(&node["segment"],"revision"),field(&node["segment"],"epoch"),field(&node["segment"],"state"),field(node,"outcome")));
        lines.push(format!("  recorded pid={} placement={} source={} boot={} dispatch={} binding={} liveness=not_checked",field(&node["physical"],"pid"),field(&node["physical"],"executor"),field(&node["physical"],"source"),field(&node["physical"],"boot"),field(&node["physical"],"dispatch"),field(&node["physical"],"binding")));
        lines.push(format!("  mail retained: linked={} pending={} acknowledged={} revoked={}",field(&node["mail"],"linked"),field(&node["mail"],"received_pending"),field(&node["mail"],"received_acknowledged"),field(&node["mail"],"received_revoked")));
    }
    lines.push(format!("Page next={} more={}; residency is a separate host snapshot",field(page,"next"),field(page,"has_more")));
    if page["has_more"]==true {lines.push(format!("Continue: /client graph {} {}",field(&page["selected"],"operation"),field(page,"next")));}
    lines.join("\n")
}
