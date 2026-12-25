use crate::{err,Result};
use base64::{engine::general_purpose::STANDARD,Engine};
use image::{imageops::FilterType,DynamicImage,ImageDecoder,ImageFormat,ImageReader};
use serde_json::{json,Value};
use std::io::Cursor;
const PICTURES:usize=crate::wire::LIMIT-64*1024;

pub(crate) fn fit(mut q:Value)->Value {
    let mut most=4*1024*1024;
    while most>1024 && q["images"].as_array().is_some_and(|images|images.iter().filter_map(|value|value["data"].as_str()).map(str::len).sum::<usize>()>PICTURES) {
        for value in q["images"].as_array_mut().into_iter().flatten() {
            let Some((data,mime))=value["data"].as_str().filter(|data|data.len()>most).and_then(|data|smaller(data,most)) else {continue};
            value["data"]=json!(data);
            let named=if value.get("mimeType").is_some() {"mimeType"} else {"mime_type"};
            value[named]=json!(mime);
        }
        most/=2;
    }
    q
}

fn smaller(data:&str,most:usize)->Option<(String,&'static str)> {
    let bytes=STANDARD.decode(data).ok()?;
    let mut decoder=ImageReader::new(Cursor::new(&bytes)).with_guessed_format().ok()?.into_decoder().ok()?;
    let turn=decoder.orientation().ok()?;
    let mut image=DynamicImage::from_decoder(decoder).ok()?;
    image.apply_orientation(turn);
    let mut side=2000;
    while side>0 {
        if image.width()>side || image.height()>side {image=image.resize(side,side,FilterType::Triangle);}
        let opaque=image.to_rgba8().pixels().all(|pixel|pixel.0[3]==255);
        for (format,mime) in [(ImageFormat::Png,"image/png"),(ImageFormat::Jpeg,"image/jpeg")] {
            if format==ImageFormat::Jpeg && !opaque {continue;}
            let mut out=Cursor::new(Vec::new());
            let written=if format==ImageFormat::Jpeg {image.to_rgb8().write_to(&mut out,format)} else {image.write_to(&mut out,format)};
            written.ok()?;
            let data=STANDARD.encode(out.into_inner());
            if data.len()<=most {return Some((data,mime));}
        }
        side/=2;
    }
    None
}

pub(crate) fn images(q:&Value)->Result<Vec<ox_host_wire::host::PromptImage>> {
    let Some(value)=q.get("images") else {return Ok(Vec::new())};
    let values=value.as_array().ok_or_else(||err("images must be an array"))?;
    let mut result=Vec::new();
    for value in values {
        let data=value["data"].as_str().filter(|s|!s.is_empty()).ok_or_else(||err("image data is required"))?;
        let mime=value.get("mimeType").or_else(||value.get("mime_type")).and_then(Value::as_str)
            .ok_or_else(||err("image mimeType is required"))?;
        if !matches!(mime,"image/png"|"image/jpeg"|"image/webp"|"image/gif") {return Err(err("unsupported image media type"));}
        result.push(ox_host_wire::host::PromptImage{data:data.into(),mime_type:mime.into()});
    }
    Ok(result)
}

pub(crate) fn attach(mut request:Value,images:&[ox_host_wire::host::PromptImage])->Value {
    if !images.is_empty() {
        request["type"]=json!("submit_prompt_images");
        request["images"]=json!(images);
    }
    request
}

