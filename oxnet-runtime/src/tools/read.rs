use super::image::{process_image, ProcessImageResult};
use super::path::{open_read, OpenReadError, OpenedRead};
use super::truncate::{format_size, DEFAULT_MAX_BYTES, DEFAULT_MAX_LINES};
use super::{ImageOut, ToolOutput};
use serde_json::Value;

const WHOLE_READ_BYTES: u64 = 16 * 1024 * 1024;

struct ToolFile(std::fs::File);

impl std::io::Read for ToolFile {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        super::path::retry_interrupted(|| self.0.read(buf))
    }
}

struct ReadTruncation {
    content: String,
    truncated: bool,
    truncated_by: Option<&'static str>,
    output_lines: usize,
    first_line_exceeds_limit: bool,
}

fn line_start(text: &str, line: usize) -> usize {
    if line == 0 {
        return 0;
    }
    let mut seen = 0usize;
    for (index, byte) in text.bytes().enumerate() {
        if byte == b'\n' {
            seen = seen.saturating_add(1);
            if seen == line {
                return index.saturating_add(1);
            }
        }
    }
    text.len()
}

fn line_range(text: &str, start: usize, end: usize, total_lines: usize) -> &str {
    let start_byte = line_start(text, start);
    let end_byte = if end >= total_lines {
        text.len()
    } else {
        line_start(text, end).saturating_sub(1)
    };
    &text[start_byte..end_byte.max(start_byte)]
}

fn truncate_read_head(content: &str, max_lines: usize, max_bytes: usize) -> ReadTruncation {
    let total_lines = if content.is_empty() {
        0
    } else {
        content.bytes().filter(|byte| *byte == b'\n').count()
            + usize::from(!content.ends_with('\n'))
    };
    if total_lines <= max_lines && content.len() <= max_bytes {
        return ReadTruncation {
            content: content.to_owned(),
            truncated: false,
            truncated_by: None,
            output_lines: total_lines,
            first_line_exceeds_limit: false,
        };
    }
    let first_line_bytes = content.find('\n').unwrap_or(content.len());
    if total_lines > 0 && first_line_bytes > max_bytes {
        return ReadTruncation {
            content: String::new(),
            truncated: true,
            truncated_by: Some("bytes"),
            output_lines: 0,
            first_line_exceeds_limit: true,
        };
    }
    let mut output_bytes = 0usize;
    let mut output_lines = 0usize;
    let mut truncated_by = "lines";
    for (index, line) in content.split('\n').take(total_lines).enumerate() {
        if index >= max_lines {
            break;
        }
        let line_bytes = line.len().saturating_add(usize::from(index > 0));
        if line_bytes > max_bytes.saturating_sub(output_bytes) {
            truncated_by = "bytes";
            break;
        }
        output_bytes = output_bytes.saturating_add(line_bytes);
        output_lines = output_lines.saturating_add(1);
    }
    if output_lines >= max_lines && output_bytes <= max_bytes {
        truncated_by = "lines";
    }
    ReadTruncation {
        content: content[..output_bytes].to_owned(),
        truncated: true,
        truncated_by: Some(truncated_by),
        output_lines,
        first_line_exceeds_limit: false,
    }
}

fn args_json(raw: &str) -> Value {
    serde_json::from_str(raw.trim()).unwrap_or(serde_json::json!({}))
}

pub fn execute(raw: &str) -> String {
    execute_output(raw).text.into_legacy_string()
}

fn window(file: std::fs::File, path: &std::path::Path, size: u64, offset: Option<usize>, limit: Option<usize>) -> ToolOutput {
    use std::io::{BufRead, Read};
    let start_line = offset.map(|o| o.saturating_sub(1)).unwrap_or(0);
    let mut reader = std::io::BufReader::new(file);
    for index in 0..start_line {
        match reader.skip_until(b'\n') {
            Ok(0) => return ToolOutput::failed(format!("Offset {offset:?} is beyond end of file ({index} lines total)")),
            Ok(_) => {}
            Err(error) => return ToolOutput::failed(format!("read failed: {}: {error}", path.display())),
        }
    }
    let lines = limit.unwrap_or(DEFAULT_MAX_LINES).min(DEFAULT_MAX_LINES);
    let mut text = Vec::new();
    let mut taken = 0usize;
    while taken < lines && text.len() < DEFAULT_MAX_BYTES {
        let room = DEFAULT_MAX_BYTES - text.len();
        let mut line = Vec::new();
        match reader.by_ref().take(room as u64).read_until(b'\n', &mut line) {
            Ok(0) => break,
            Ok(_) => {
                let cut = !line.ends_with(b"\n") && line.len() == room;
                if cut && taken > 0 { break; }
                text.extend_from_slice(&line);
                taken += 1;
                if cut { break; }
            }
            Err(error) => return ToolOutput::failed(format!("read failed: {}: {error}", path.display())),
        }
    }
    let shown = String::from_utf8_lossy(&text).into_owned();
    ToolOutput::text(format!("{shown}\n\n[{} is {}; showing lines {}-{} as a partial window. Use offset={} to continue.]",
        path.display(), format_size(usize::try_from(size).unwrap_or(usize::MAX)), start_line + 1, start_line + taken, start_line + taken + 1))
}

pub fn execute_output(raw: &str) -> ToolOutput {
    let v = args_json(raw);
    let Some(path) = v
        .get("path")
        .or_else(|| v.get("file_path"))
        .and_then(|x| x.as_str())
        .filter(|s| !s.is_empty())
    else {
        return ToolOutput::failed("read failed: path required");
    };
    let offset = v
        .get("offset")
        .and_then(|x| x.as_u64())
        .map(|value| usize::try_from(value).unwrap_or(usize::MAX));
    let limit = v
        .get("limit")
        .and_then(|x| x.as_u64())
        .map(|value| usize::try_from(value).unwrap_or(usize::MAX));
    let OpenedRead {
        file,
        metadata,
        path: resolved_path,
    } = match open_read(path) {
        Ok(opened) => opened,
        Err(OpenReadError::Denied(error)) => return ToolOutput::denied(error),
        Err(OpenReadError::Io(error)) => {
            return ToolOutput::failed(format!("read failed: {error}"));
        }
    };
    if metadata.len() > WHOLE_READ_BYTES {
        return window(file, &resolved_path, metadata.len(), offset, limit);
    }
    let buffer = match monolex_ai::budget::read_bytes(ToolFile(file)) {
        Ok(buffer) => buffer,
        Err(error) => {
            return ToolOutput::failed(format!(
                "read failed: {}: {error}",
                resolved_path.display()
            ));
        }
    };
    if let Some(mime) = super::mime::detect_supported_image_mime_type(&buffer) {
        return match process_image(&buffer, mime, true) {
            ProcessImageResult::Err { message } => {
                ToolOutput::failed(format!("Read image file [{mime}]\n{message}"))
            }
            ProcessImageResult::Ok(processed) => {
                let mut text_note = format!("Read image file [{}]", processed.mime_type);
                if !processed.hints.is_empty() {
                    text_note.push('\n');
                    text_note.push_str(&processed.hints.join("\n"));
                }
                let accepts = super::session_env()
                    .map(|e| e.model_accepts_images)
                    .unwrap_or(true);
                if !accepts {
                    text_note.push('\n');
                    text_note.push_str(
                        "[OX left the image out of this request because the selected model cannot read images.]",
                    );
                    return ToolOutput::text(text_note);
                }
                ToolOutput {
                    text: text_note.into(),
                    images: vec![ImageOut {
                        data: processed.data,
                        mime_type: processed.mime_type,
                    }],
                    ..ToolOutput::default()
                }
            }
        };
    }
    let text = match String::from_utf8(buffer) {
        Ok(text) => text,
        Err(error) => return ToolOutput::failed(format!("read failed: {error}")),
    };
    let total_file_lines = text
        .bytes()
        .filter(|byte| *byte == b'\n')
        .count()
        .saturating_add(1);
    let start_line = offset.map(|o| o.saturating_sub(1)).unwrap_or(0);
    let start_line_display = start_line.saturating_add(1);
    if start_line >= total_file_lines {
        return ToolOutput::failed(format!(
            "Offset {offset:?} is beyond end of file ({total_file_lines} lines total)"
        ));
    }
    let (selected, user_limited_lines) = if let Some(limit) = limit {
        let end = start_line.saturating_add(limit).min(total_file_lines);
        (
            line_range(&text, start_line, end, total_file_lines),
            Some(end - start_line),
        )
    } else {
        (
            line_range(&text, start_line, total_file_lines, total_file_lines),
            None,
        )
    };
    let truncation = truncate_read_head(selected, DEFAULT_MAX_LINES, DEFAULT_MAX_BYTES);
    if truncation.first_line_exceeds_limit {
        let first_size = format_size(selected.find('\n').unwrap_or(selected.len()));
        return ToolOutput::text(format!(
            "[Line {start_line_display} is {first_size}, exceeds {} limit. Use bash: sed -n '{start_line_display}p' {path} | head -c {DEFAULT_MAX_BYTES}]",
            format_size(DEFAULT_MAX_BYTES)
        ));
    }
    if truncation.truncated {
        let end_line_display =
            start_line_display.saturating_add(truncation.output_lines.saturating_sub(1));
        let next_offset = end_line_display.saturating_add(1);
        let mut output = truncation.content;
        if truncation.truncated_by == Some("lines") {
            output.push_str(&format!(
                "\n\n[Showing lines {start_line_display}-{end_line_display} of {total_file_lines}. Use offset={next_offset} to continue.]"
            ));
        } else {
            output.push_str(&format!(
                "\n\n[Showing lines {start_line_display}-{end_line_display} of {total_file_lines} ({} limit). Use offset={next_offset} to continue.]",
                format_size(DEFAULT_MAX_BYTES)
            ));
        }
        return ToolOutput::text(output);
    }
    if let Some(user_limited) = user_limited_lines {
        let consumed = start_line.saturating_add(user_limited);
        if consumed < total_file_lines {
            let remaining = total_file_lines - consumed;
            let next_offset = consumed.saturating_add(1);
            return ToolOutput::text(format!(
                "{}\n\n[{remaining} more lines in file. Use offset={next_offset} to continue.]",
                truncation.content
            ));
        }
    }
    ToolOutput::text(truncation.content)
}
