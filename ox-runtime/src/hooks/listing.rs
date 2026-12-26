use super::{entries, older, settings, Entry, EVENTS};

pub(crate) fn listing() -> Result<String, String> {
    let path = crate::models::display_path().map_err(|error| error.to_string())?;
    let mut entries = entries(&settings()?);
    entries.extend(older::entries()?);
    if entries.is_empty() {
        return Ok(format!("No hooks in {}.\n\n{}", path.display(), include_str!("empty.md")));
    }
    let matcher = |entry: &Entry| if entry.matcher.is_empty() { "*".to_owned() } else { entry.matcher.clone() };
    let widest = |rows: &mut dyn Iterator<Item = String>| rows.map(|row| row.chars().count()).max().unwrap_or_default();
    let (first, second) = (widest(&mut entries.iter().map(matcher)), widest(&mut entries.iter().map(|entry| entry.name.clone())));
    let mut listing = format!("{}\n", path.display());
    for event in EVENTS {
        let rows: Vec<_> = entries.iter().filter(|entry| entry.event == event)
            .filter_map(|entry| entry.hook.as_ref().ok().map(|hook| (entry, hook))).collect();
        if !rows.is_empty() {
            listing.push_str(&format!("\n{event}\n"));
        }
        for (entry, hook) in rows {
            let mut notes = vec![format!("{} s", hook.limit.as_secs_f64())];
            notes.extend(hook.background.then(|| "in the background".to_owned()));
            notes.extend(hook.required.then(|| "must not fail".to_owned()));
            notes.extend(hook.older.map(|_| format!("from {}", older::FILE)));
            listing.push_str(&format!("  {:first$}  {:second$}  {}\n", matcher(entry), entry.name, notes.join(", ")));
        }
    }
    let unused: Vec<_> = entries.iter().filter_map(|entry| entry.hook.as_ref().err().map(|why| (entry, why))).collect();
    if !unused.is_empty() {
        listing.push_str("\nNot used\n");
    }
    for (entry, why) in unused {
        listing.push_str(&format!("  {} {}  {}: {why}\n", entry.event, matcher(entry), entry.name));
    }
    Ok(listing)
}
