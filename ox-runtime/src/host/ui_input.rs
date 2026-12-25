use crate::Error;
use ox_host_wire::host::PromptImage;
pub(crate) fn validate_prompt(prompt:&ox_host_wire::host::PromptSubmission,session:&str,images:&[PromptImage])->Result<(),Error> {
    validate_images(images)?;
    match prompt.validate(session) {
        Ok(())=>Ok(()),
        Err(ox_host_wire::host::PromptValidationError::EmptyText) if !images.is_empty()=>Ok(()),
        Err(_)=>Err(Error::Usage("invalid prompt origin or text".into())),
    }
}
pub(crate) fn has_images()->bool {crate::RPC_PROMPT_IMAGES.with(|images|!images.borrow().is_empty())}

pub(crate) fn validate_images(images: &[PromptImage]) -> Result<(), Error> {
    for image in images {
        if !matches!(image.mime_type.as_str(), "image/png"|"image/jpeg"|"image/gif"|"image/webp") {
            return Err(Error::Usage("unsupported prompt image media type".into()));
        }
        let data=image.data.as_bytes();
        if data.is_empty() || data.len()%4 != 0 {
            return Err(Error::Usage("prompt image must contain padded base64 data".into()));
        }
        let padding=data.iter().rev().take_while(|b|**b==b'=').count();
        if padding>2 || !data[..data.len()-padding].iter().all(|b|b.is_ascii_alphanumeric() || matches!(b,b'+'|b'/')) {
            return Err(Error::Usage("invalid prompt image base64 data".into()));
        }
    }
    Ok(())
}

pub(crate) struct Images;
impl Images {
    pub(crate) fn bind(images: Vec<PromptImage>) -> Self {
        crate::set_prompt_images(images.into_iter().map(|image|crate::EnvImage {
            data:image.data.into(),mime_type:image.mime_type,
        }).collect());
        Self
    }
}
impl Drop for Images { fn drop(&mut self) { crate::set_prompt_images(Vec::new()); } }

