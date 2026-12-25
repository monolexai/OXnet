use image::codecs::jpeg::JpegEncoder;
use image::imageops::FilterType;
use image::{ColorType, DynamicImage, GenericImageView, ImageEncoder, ImageFormat};
use std::io::Cursor;

const DEFAULT_MAX_WIDTH: u32 = 2000;
const DEFAULT_MAX_HEIGHT: u32 = 2000;
const DEFAULT_MAX_BYTES: usize = (4.5 * 1024.0 * 1024.0) as usize;
const DEFAULT_JPEG_QUALITY: u8 = 80;

pub struct ProcessOk {
    pub data: String,
    pub mime_type: String,
    pub hints: Vec<String>,
}

pub enum ProcessImageResult {
    Ok(ProcessOk),
    Err { message: String },
}

pub struct ResizeOptions {
    pub max_width: u32,
    pub max_height: u32,
    pub max_bytes: usize,
    pub jpeg_quality: u8,
}

impl Default for ResizeOptions {
    fn default() -> Self {
        Self {
            max_width: DEFAULT_MAX_WIDTH,
            max_height: DEFAULT_MAX_HEIGHT,
            max_bytes: DEFAULT_MAX_BYTES,
            jpeg_quality: DEFAULT_JPEG_QUALITY,
        }
    }
}

fn encode_base64(data: &[u8]) -> String {
    const TABLE: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::new();
    let mut i = 0;
    while i < data.len() {
        let b0 = data[i];
        let b1 = if i + 1 < data.len() { data[i + 1] } else { 0 };
        let b2 = if i + 2 < data.len() { data[i + 2] } else { 0 };
        let triple = ((b0 as u32) << 16) | ((b1 as u32) << 8) | (b2 as u32);
        out.push(TABLE[((triple >> 18) & 63) as usize] as char);
        out.push(TABLE[((triple >> 12) & 63) as usize] as char);
        if i + 1 < data.len() {
            out.push(TABLE[((triple >> 6) & 63) as usize] as char);
        } else {
            out.push('=');
        }
        if i + 2 < data.len() {
            out.push(TABLE[(triple & 63) as usize] as char);
        } else {
            out.push('=');
        }
        i += 3;
    }
    out
}

fn base_mime_type(mime_type: &str) -> String {
    mime_type
        .split(';')
        .next()
        .unwrap_or(mime_type)
        .trim()
        .to_ascii_lowercase()
}

fn normalize_supported_image_mime_type(mime_type: &str) -> Option<&'static str> {
    match base_mime_type(mime_type).as_str() {
        "image/png" => Some("image/png"),
        "image/jpeg" | "image/jpg" => Some("image/jpeg"),
        "image/gif" => Some("image/gif"),
        "image/webp" => Some("image/webp"),
        _ => None,
    }
}

fn encode_png(img: &DynamicImage) -> Option<Vec<u8>> {
    let mut buf = Vec::new();
    img.write_to(&mut Cursor::new(&mut buf), ImageFormat::Png)
        .ok()?;
    Some(buf)
}

fn encode_jpeg(img: &DynamicImage, quality: u8) -> Option<Vec<u8>> {
    let rgb = img.to_rgb8();
    let mut buf = Vec::new();
    let encoder = JpegEncoder::new_with_quality(&mut buf, quality);
    encoder
        .write_image(
            rgb.as_raw(),
            rgb.width(),
            rgb.height(),
            ColorType::Rgb8.into(),
        )
        .ok()?;
    Some(buf)
}

fn convert_bytes_to_png(bytes: &[u8]) -> Option<Vec<u8>> {
    let img = image::load_from_memory(bytes).ok()?;
    let img = super::exif::apply_exif_orientation(img, bytes);
    encode_png(&img)
}

struct NormalizedImage {
    bytes: Vec<u8>,
    mime_type: String,
    converted_from: Option<String>,
}

fn normalize_image(bytes: &[u8], mime_type: &str) -> Option<NormalizedImage> {
    if let Some(normalized) = normalize_supported_image_mime_type(mime_type) {
        return Some(NormalizedImage {
            bytes: bytes.to_vec(),
            mime_type: normalized.to_string(),
            converted_from: None,
        });
    }
    let png_bytes = convert_bytes_to_png(bytes)?;
    Some(NormalizedImage {
        bytes: png_bytes,
        mime_type: "image/png".into(),
        converted_from: Some(base_mime_type(mime_type)),
    })
}

fn conversion_hint(from: Option<&str>, to: &str) -> Option<String> {
    let from = from?;
    if from == to {
        return None;
    }
    Some(format!("[Image converted from {from} to {to}.]"))
}

fn format_dimension_note(
    original_w: u32,
    original_h: u32,
    width: u32,
    height: u32,
    was_resized: bool,
) -> Option<String> {
    if !was_resized || width == 0 {
        return None;
    }
    let scale = f64::from(original_w) / f64::from(width);
    Some(format!(
        "[Image: original {original_w}x{original_h}, displayed at {width}x{height}. Multiply coordinates by {scale:.2} to map to original image.]"
    ))
}

fn encoded_size(data: &str) -> usize {
    data.len()
}

fn resize_image(
    bytes: &[u8],
    mime_type: &str,
    opts: &ResizeOptions,
) -> Option<(String, String, u32, u32, u32, u32, bool)> {
    let input_base64_size = bytes.len().div_ceil(3) * 4;
    let img = image::load_from_memory(bytes).ok()?;
    let img = super::exif::apply_exif_orientation(img, bytes);
    let (original_width, original_height) = img.dimensions();
    if original_width <= opts.max_width
        && original_height <= opts.max_height
        && input_base64_size < opts.max_bytes
    {
        return Some((
            encode_base64(bytes),
            mime_type.to_string(),
            original_width,
            original_height,
            original_width,
            original_height,
            false,
        ));
    }
    let mut target_width = original_width;
    let mut target_height = original_height;
    if target_width > opts.max_width {
        target_height = ((u64::from(target_height) * u64::from(opts.max_width))
            / u64::from(target_width)) as u32;
        target_width = opts.max_width;
    }
    if target_height > opts.max_height {
        target_width = ((u64::from(target_width) * u64::from(opts.max_height))
            / u64::from(target_height)) as u32;
        target_height = opts.max_height;
    }
    let mut ordered = vec![opts.jpeg_quality];
    for q in [85, 70, 55, 40] {
        if q != opts.jpeg_quality {
            ordered.push(q);
        }
    }
    let mut current_width = target_width.max(1);
    let mut current_height = target_height.max(1);
    loop {
        let resized = img.resize_exact(current_width, current_height, FilterType::Lanczos3);
        let mut candidates: Vec<(Vec<u8>, &'static str)> = Vec::new();
        if let Some(png) = encode_png(&resized) {
            candidates.push((png, "image/png"));
        }
        for q in &ordered {
            if let Some(jpeg) = encode_jpeg(&resized, *q) {
                candidates.push((jpeg, "image/jpeg"));
            }
        }
        for (buf, mime) in candidates {
            let data = encode_base64(&buf);
            if encoded_size(&data) < opts.max_bytes {
                return Some((
                    data,
                    mime.to_string(),
                    original_width,
                    original_height,
                    current_width,
                    current_height,
                    true,
                ));
            }
        }
        if current_width == 1 && current_height == 1 {
            break;
        }
        let next_width = if current_width == 1 {
            1
        } else {
            (current_width * 3 / 4).max(1)
        };
        let next_height = if current_height == 1 {
            1
        } else {
            (current_height * 3 / 4).max(1)
        };
        if next_width == current_width && next_height == current_height {
            break;
        }
        current_width = next_width;
        current_height = next_height;
    }
    None
}

pub fn process_image(bytes: &[u8], mime_type: &str, auto_resize: bool) -> ProcessImageResult {
    process_image_with_options(bytes, mime_type, auto_resize, &ResizeOptions::default())
}

pub fn process_image_with_options(
    bytes: &[u8],
    mime_type: &str,
    auto_resize: bool,
    opts: &ResizeOptions,
) -> ProcessImageResult {
    let Some(normalized) = normalize_image(bytes, mime_type) else {
        return ProcessImageResult::Err {
            message: "[OX skipped this image because conversion to an inline format failed.]"
                .into(),
        };
    };
    if auto_resize {
        let Some((data, mime, ow, oh, w, h, was_resized)) =
            resize_image(&normalized.bytes, &normalized.mime_type, opts)
        else {
            return ProcessImageResult::Err {
                message: "[OX skipped this image because it still exceeded the size limit after resizing.]"
                    .into(),
            };
        };
        let mut hints = Vec::new();
        if let Some(h) = conversion_hint(normalized.converted_from.as_deref(), &mime) {
            hints.push(h);
        }
        if let Some(n) = format_dimension_note(ow, oh, w, h, was_resized) {
            hints.push(n);
        }
        return ProcessImageResult::Ok(ProcessOk {
            data,
            mime_type: mime,
            hints,
        });
    }
    let mut hints = Vec::new();
    if let Some(h) = conversion_hint(normalized.converted_from.as_deref(), &normalized.mime_type) {
        hints.push(h);
    }
    ProcessImageResult::Ok(ProcessOk {
        data: encode_base64(&normalized.bytes),
        mime_type: normalized.mime_type,
        hints,
    })
}

