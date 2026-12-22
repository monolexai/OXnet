use serde_json::Value;
use std::fmt;
use std::io::{self, Write};

#[path = "session-html/branches.rs"]
mod branches;
#[path = "session-html/content.rs"]
mod content;

struct Escaped<'a>(&'a str);

impl fmt::Display for Escaped<'_> {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut start = 0;
        for (index, byte) in self.0.bytes().enumerate() {
            let entity = match byte {
                b'&' => "&amp;",
                b'<' => "&lt;",
                b'>' => "&gt;",
                b'"' => "&quot;",
                b'\'' => "&#39;",
                _ => continue,
            };
            out.write_str(&self.0[start..index])?;
            out.write_str(entity)?;
            start = index + 1;
        }
        out.write_str(&self.0[start..])
    }
}

pub(crate) fn write_html<E: From<io::Error>>(
    out: &mut dyn Write,
    header: &Value,
    leaf: Option<&str>,
    system_prompt: Option<&Value>,
    tools: Option<&Value>,
    mut visit: impl FnMut(&mut dyn FnMut(&Value) -> io::Result<()>) -> Result<(), E>,
) -> Result<(), E> {
    let mut history = branches::History::default();
    visit(&mut |entry| {
        history.record(entry);
        Ok(())
    })?;
    let branches = history.branches(leaf);
    let title = ["name", "title", "id"].iter()
        .find_map(|key| header[*key].as_str().filter(|text| !text.is_empty()))
        .unwrap_or("OX session");
    write!(out, "<!doctype html><html lang=\"en\"><head><meta charset=\"utf-8\"><meta name=\"viewport\" content=\"width=device-width, initial-scale=1\"><meta http-equiv=\"Content-Security-Policy\" content=\"default-src 'none'; style-src 'unsafe-inline'; img-src data:; base-uri 'none'; form-action 'none'\"><title>{}</title><style>\n{}", Escaped(title), include_str!("session-html/style.css"))?;
    branches.write_styles(out)?;
    write!(out, "</style></head><body><header><h1>{}</h1></header>", Escaped(title))?;
    branches.write_navigation(out)?;
    out.write_all(b"<main>\n")?;
    let mut position = 0;
    visit(&mut |entry| {
        branches.start_article(out, position)?;
        content::entry(out, entry)?;
        out.write_all(b"</article>\n")?;
        position += 1;
        Ok(())
    })?;
    out.write_all(b"</main><footer><details><summary>Session details</summary>")?;
    let mut metadata = serde_json::Map::new();
    metadata.insert("header".into(), header.clone());
    if let Some(value) = system_prompt {
        metadata.insert("systemPrompt".into(), value.clone());
    }
    if let Some(value) = tools {
        metadata.insert("tools".into(), value.clone());
    }
    content::pre(out, &Value::Object(metadata))?;
    out.write_all(b"</details></footer></body></html>\n")?;
    Ok(())
}
