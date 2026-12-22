pub const DEFAULT_MAX_LINES: usize = 2000;
pub const DEFAULT_MAX_BYTES: usize = 50 * 1024;
pub const GREP_MAX_LINE_LENGTH: usize = 500;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TruncationResult<T = String> {
    pub content: T,
    pub truncated: bool,
    pub truncated_by: Option<&'static str>,
    pub total_lines: usize,
    pub total_bytes: usize,
    pub output_lines: usize,
    pub output_bytes: usize,
    pub last_line_partial: bool,
    pub first_line_exceeds_limit: bool,
    pub max_lines: usize,
    pub max_bytes: usize,
}

fn split_lines_for_counting(content: &str) -> Vec<&str> {
    if content.is_empty() {
        return Vec::new();
    }
    let mut lines: Vec<&str> = content.split('\n').collect();
    if content.ends_with('\n') {
        lines.pop();
    }
    lines
}

pub fn format_size(bytes: usize) -> String {
    if bytes < 1024 {
        format!("{bytes}B")
    } else if bytes < 1024 * 1024 {
        format!("{:.1}KB", bytes as f64 / 1024.0)
    } else {
        format!("{:.1}MB", bytes as f64 / (1024.0 * 1024.0))
    }
}

pub fn truncate_head(content: &str, max_lines: usize, max_bytes: usize) -> TruncationResult {
    let total_bytes = content.len();
    let lines = split_lines_for_counting(content);
    let total_lines = lines.len();
    if total_lines <= max_lines && total_bytes <= max_bytes {
        return TruncationResult {
            content: content.to_string(),
            truncated: false,
            truncated_by: None,
            total_lines,
            total_bytes,
            output_lines: total_lines,
            output_bytes: total_bytes,
            last_line_partial: false,
            first_line_exceeds_limit: false,
            max_lines,
            max_bytes,
        };
    }
    if total_lines > 0 && lines[0].len() > max_bytes {
        return TruncationResult {
            content: String::new(),
            truncated: true,
            truncated_by: Some("bytes"),
            total_lines,
            total_bytes,
            output_lines: 0,
            output_bytes: 0,
            last_line_partial: false,
            first_line_exceeds_limit: true,
            max_lines,
            max_bytes,
        };
    }
    let mut output: Vec<&str> = Vec::new();
    let mut output_bytes_count = 0usize;
    let mut truncated_by = "lines";
    for (i, line) in lines.iter().enumerate() {
        if i >= max_lines {
            break;
        }
        let line_bytes = line.len() + usize::from(i > 0);
        if output_bytes_count + line_bytes > max_bytes {
            truncated_by = "bytes";
            break;
        }
        output.push(*line);
        output_bytes_count += line_bytes;
    }
    if output.len() >= max_lines && output_bytes_count <= max_bytes {
        truncated_by = "lines";
    }
    let output_content = output.join("\n");
    TruncationResult {
        output_bytes: output_content.len(),
        output_lines: output.len(),
        content: output_content,
        truncated: true,
        truncated_by: Some(truncated_by),
        total_lines,
        total_bytes,
        last_line_partial: false,
        first_line_exceeds_limit: false,
        max_lines,
        max_bytes,
    }
}

pub fn truncate_tail(content: &str, max_lines: usize, max_bytes: usize) -> TruncationResult {
    truncate_tail_view(content, max_lines, max_bytes).map_content(str::to_owned)
}

impl<T> TruncationResult<T> {
    pub(super) fn map_content<U>(self, map: impl FnOnce(T) -> U) -> TruncationResult<U> {
        TruncationResult {
            content: map(self.content),
            truncated: self.truncated,
            truncated_by: self.truncated_by,
            total_lines: self.total_lines,
            total_bytes: self.total_bytes,
            output_lines: self.output_lines,
            output_bytes: self.output_bytes,
            last_line_partial: self.last_line_partial,
            first_line_exceeds_limit: self.first_line_exceeds_limit,
            max_lines: self.max_lines,
            max_bytes: self.max_bytes,
        }
    }
}

pub(super) fn truncate_tail_view(
    content: &str,
    max_lines: usize,
    max_bytes: usize,
) -> TruncationResult<&str> {
    let total_bytes = content.len();
    let total_lines = content.bytes().filter(|b| *b == b'\n').count()
        + usize::from(!content.is_empty() && !content.ends_with('\n'));
    let mut result = TruncationResult {
        content,
        truncated: false,
        truncated_by: None,
        total_lines,
        total_bytes,
        output_lines: total_lines,
        output_bytes: total_bytes,
        last_line_partial: false,
        first_line_exceeds_limit: false,
        max_lines,
        max_bytes,
    };
    if total_lines <= max_lines && total_bytes <= max_bytes {
        return result;
    }
    let end = total_bytes - usize::from(content.ends_with('\n'));
    let mut start = end;
    let mut cursor = end;
    let mut count = 0usize;
    let mut bytes = 0usize;
    let mut truncated_by = "lines";
    for line in content[..end].rsplit('\n') {
        if count >= max_lines {
            break;
        }
        let line_start = cursor - line.len();
        let line_bytes = line.len() + usize::from(count > 0);
        if line_bytes > max_bytes - bytes {
            truncated_by = "bytes";
            if count == 0 {
                start = line_start + line.len().saturating_sub(max_bytes);
                while !content.is_char_boundary(start) {
                    start += 1;
                }
                bytes = end - start;
                count = 1;
                result.last_line_partial = true;
            }
            break;
        }
        start = line_start;
        count += 1;
        bytes += line_bytes;
        cursor = line_start.saturating_sub(1);
    }
    if count >= max_lines && bytes <= max_bytes {
        truncated_by = "lines";
    }
    result.content = &content[start..end];
    result.truncated = true;
    result.truncated_by = Some(truncated_by);
    result.output_lines = count;
    result.output_bytes = bytes;
    result
}

pub fn truncate_line(line: &str, max_chars: usize) -> (String, bool) {
    if line.chars().count() <= max_chars {
        (line.to_string(), false)
    } else {
        let cut: String = line.chars().take(max_chars).collect();
        (format!("{cut}... [truncated]"), true)
    }
}

