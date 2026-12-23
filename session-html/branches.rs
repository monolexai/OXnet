use super::Escaped;
use serde_json::Value;
use std::collections::{BTreeSet, HashMap};
use std::io::{self, Write};
use std::ops::Range;

#[derive(Default)]
pub(super) struct History {
    entries: Vec<Node>,
    labels: HashMap<String, String>,
}

struct Node {
    id: String,
    parent: String,
    time: String,
}

pub(super) struct Branches {
    ranges: Vec<Range<usize>>,
    heads: Vec<(String, String)>,
    active: Option<usize>,
}

impl History {
    pub(super) fn record(&mut self, entry: &Value) {
        if entry["type"] == "label" {
            if let (Some(target), Some(label)) = (entry["targetId"].as_str(), entry["label"].as_str()) {
                self.labels.insert(target.to_owned(), label.to_owned());
            }
        }
        self.entries.push(Node {
            id: entry["id"].as_str().unwrap_or_default().to_owned(),
            parent: entry["parentId"].as_str().unwrap_or_default().to_owned(),
            time: entry["timestamp"].as_str().unwrap_or_default().to_owned(),
        });
    }

    pub(super) fn branches(self, leaf: Option<&str>) -> Branches {
        let entries = &self.entries;
        let ids: HashMap<_, _> = entries.iter().enumerate()
            .filter(|(_, node)| !node.id.is_empty())
            .map(|(index, node)| (node.id.as_str(), index)).collect();
        let selected = leaf.and_then(|id| ids.get(id).copied());
        let mut children = vec![Vec::new(); entries.len()];
        let mut roots = Vec::new();
        for (index, node) in entries.iter().enumerate() {
            match ids.get(node.parent.as_str()) {
                Some(&parent) => children[parent].push(index),
                None => roots.push(index),
            }
        }
        let mut branches = Branches {
            ranges: vec![0..0; entries.len()],
            heads: Vec::new(),
            active: None,
        };
        let mut visited = vec![false; entries.len()];
        let mut stack = Vec::new();
        for root in roots.into_iter().chain(0..entries.len()) {
            if visited[root] { continue; }
            stack.push((root, false));
            while let Some((index, exiting)) = stack.pop() {
                if exiting {
                    branches.ranges[index].end = branches.heads.len();
                    continue;
                }
                if visited[index] { continue; }
                visited[index] = true;
                branches.ranges[index].start = branches.heads.len();
                let node = &entries[index];
                if !node.id.is_empty() && (children[index].is_empty() || selected == Some(index)) {
                    if selected == Some(index) { branches.active = Some(branches.heads.len()); }
                    let label = self.labels.get(&node.id).filter(|s| !s.is_empty()).unwrap_or(&node.time);
                    let title = if label.is_empty() { &node.id } else { label };
                    branches.heads.push((fragment(&node.id), title.clone()));
                }
                stack.push((index, true));
                stack.extend(children[index].iter().rev().map(|&child| (child, false)));
            }
        }
        branches
    }
}

fn fragment(id: &str) -> String {
    let mut fragment = String::from("branch-");
    for byte in id.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.') {
            fragment.push(char::from(byte));
        } else {
            use std::fmt::Write;
            write!(fragment, "_{byte:02x}").unwrap();
        }
    }
    fragment
}

impl Branches {
    pub(super) fn write_styles(&self, out: &mut dyn Write) -> io::Result<()> {
        let intervals: BTreeSet<_> = self.ranges.iter().filter(|range| !range.is_empty())
            .map(|range| (range.start, range.end)).collect();
        for (first, end) in intervals {
            writeln!(out, "#edge-{first}~.branch:target~#edge-{end}~main>.path-{first}-{end}{{display:block}}")?;
        }
        Ok(())
    }

    pub(super) fn write_navigation(&self, out: &mut dyn Write) -> io::Result<()> {
        if self.heads.is_empty() { return Ok(()); }
        out.write_all(b"<span id=\"all-entries\" hidden></span>")?;
        for (index, (id, _)) in self.heads.iter().enumerate() {
            write!(out, "<span id=\"edge-{index}\" hidden></span><span class=\"branch\" id=\"{id}\" hidden></span>")?;
        }
        write!(out, "<span id=\"edge-{}\" hidden></span><nav aria-label=\"Branches\"><strong>Branch</strong> <a href=\"#all-entries\">All entries</a>", self.heads.len())?;
        for (index, (id, label)) in self.heads.iter().enumerate() {
            let suffix = if Some(index) == self.active { " (active)" } else { "" };
            write!(out, " <a href=\"#{id}\">{}{suffix}</a>", Escaped(label))?;
        }
        out.write_all(b"</nav>")
    }

    pub(super) fn start_article(&self, out: &mut dyn Write, index: usize) -> io::Result<()> {
        let range = &self.ranges[index];
        let current = if self.active.is_none_or(|head| range.contains(&head)) { " current" } else { "" };
        write!(out, "<article class=\"record path-{}-{}{current}\">", range.start, range.end)
    }
}
