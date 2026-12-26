use super::Escaped;
use pulldown_cmark::{html, CodeBlockKind, Event, Options, Parser, Tag, TagEnd};
use serde_json::Value;
use std::io::{self, Write};
use std::sync::OnceLock;
use syntect::html::{ClassStyle, ClassedHTMLGenerator};
use syntect::parsing::SyntaxSet;

pub(super) fn entry(out: &mut dyn Write, entry: &Value) -> io::Result<()> {
    let kind = entry["type"].as_str().unwrap_or("Recorded entry");
    let message = if kind == "message" { &entry["message"] } else { entry };
    let role = message["role"].as_str().unwrap_or(kind);
    write!(out, "<h2>{}", Escaped(role))?;
    for field in ["toolName", "customType", "model"] {
        if let Some(value) = message[field].as_str().filter(|s| !s.is_empty()) {
            write!(out, " <small>{}</small>", Escaped(value))?;
        }
    }
    if let Some(time) = entry.get("timestamp").or_else(|| message.get("timestamp")) {
        match time {
            Value::String(text) => write!(out, " <small>{}</small>", Escaped(text))?,
            Value::Number(number) => write!(out, " <small>{number}</small>")?,
            _ => {}
        }
    }
    out.write_all(b"</h2>")?;
    if !matches!(kind, "message" | "custom_message") {
        return pre(out, entry);
    }
    if role == "bashExecution" {
        if let Some(command) = message.get("command") { pre(out, command)?; }
    }
    match message.get("content").or_else(|| message.get("output")) {
        Some(Value::Array(blocks)) => {
            for block in blocks { write_block(out, block)?; }
            Ok(())
        }
        Some(value) => write_block(out, value),
        None => pre(out, message),
    }
}

fn write_block(out: &mut dyn Write, block: &Value) -> io::Result<()> {
    if let Some(text) = block.as_str() { return markdown(out, text); }
    match block["type"].as_str() {
        Some("text") => match block["text"].as_str() {
            Some(text) => markdown(out, text),
            None => pre(out, block),
        },
        Some("thinking") => {
            out.write_all(b"<details open><summary>Thinking</summary>")?;
            pre(out, &block["thinking"])?;
            out.write_all(b"</details>")
        }
        Some("toolCall") => {
            write!(out, "<h3>{}</h3>", Escaped(block["name"].as_str().unwrap_or("Tool call")))?;
            pre(out, &block["arguments"])
        }
        Some("image") => {
            match (block["mimeType"].as_str(), block["data"].as_str()) {
                (Some(mime @ ("image/png" | "image/jpeg" | "image/gif" | "image/webp")), Some(data)) => {
                    write!(out, "<img alt=\"Image attachment\" src=\"data:{mime};base64,{}\">", Escaped(data))
                }
                _ => pre(out, block),
            }
        }
        _ => pre(out, block),
    }
}

pub(super) fn pre(out: &mut dyn Write, value: &Value) -> io::Result<()> {
    match value {
        Value::String(text) => write!(out, "<pre>{}</pre>", Escaped(text)),
        _ => write!(out, "<pre>{}</pre>", Escaped(&serde_json::to_string_pretty(value)?)),
    }
}

fn markdown(out: &mut dyn Write, text: &str) -> io::Result<()> {
    let options = Options::ENABLE_TABLES | Options::ENABLE_STRIKETHROUGH | Options::ENABLE_TASKLISTS;
    let mut parser = Parser::new_ext(text, options);
    let events = std::iter::from_fn(|| loop {
        let event = match parser.next()? {
            Event::Html(raw) | Event::InlineHtml(raw) => Event::Text(raw),
            Event::Start(Tag::Link { .. } | Tag::Image { .. }) | Event::End(TagEnd::Link | TagEnd::Image) => continue,
            Event::Start(Tag::CodeBlock(kind)) => {
                let mut code = String::new();
                for item in parser.by_ref() {
                    match item {
                        Event::End(TagEnd::CodeBlock) => break,
                        Event::Text(piece) => code.push_str(&piece),
                        _ => {}
                    }
                }
                let language = match &kind {
                    CodeBlockKind::Fenced(info) => info.split_whitespace().next(),
                    CodeBlockKind::Indented => None,
                };
                Event::Html(code_block(&code, language).into())
            }
            other => other,
        };
        return Some(event);
    });
    html::write_html(out, events)
}

fn code_block(code: &str, language: Option<&str>) -> String {
    static SYNTAXES: OnceLock<SyntaxSet> = OnceLock::new();
    let highlighted = language.and_then(|name| {
        let syntaxes = SYNTAXES.get_or_init(SyntaxSet::load_defaults_newlines);
        let syntax = syntaxes.find_syntax_by_token(name)?;
        let mut html = ClassedHTMLGenerator::new_with_class_style(syntax, syntaxes, ClassStyle::Spaced);
        for line in code.split_inclusive('\n') {
            html.parse_html_for_line_which_includes_newline(line).ok()?;
        }
        Some(html.finalize())
    });
    let body = highlighted.unwrap_or_else(|| Escaped(code).to_string());
    format!("<pre><code>{body}</code></pre>\n")
}
