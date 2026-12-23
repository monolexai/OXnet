use serde::Serialize;

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum JsonlError {
    Serialize(String),
    FrameTooLarge(usize),
}

pub(crate) fn serialize_json_line_with_limit<T: Serialize>(
    value: &T,
    limit: usize,
) -> Result<String, JsonlError> {
    struct Limited {
        bytes: Vec<u8>,
        limit: usize,
        overflow: bool,
    }
    impl std::io::Write for Limited {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            if self.bytes.len().saturating_add(bytes.len()) > self.limit {
                self.overflow = true;
                return Err(std::io::ErrorKind::InvalidData.into());
            }
            let next = self.bytes.len() + bytes.len();
            if self.bytes.capacity() < next {
                let target = next
                    .max(self.bytes.capacity().saturating_mul(2))
                    .min(self.limit.saturating_add(1));
                self.bytes
                    .try_reserve_exact(target - self.bytes.len())
                    .map_err(|_| std::io::Error::other("wire allocation unavailable"))?;
            }
            self.bytes.extend_from_slice(bytes);
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut writer = Limited {
        bytes: Vec::new(),
        limit,
        overflow: false,
    };
    if let Err(error) = serde_json::to_writer(&mut writer, value) {
        return Err(if writer.overflow {
            JsonlError::FrameTooLarge(limit)
        } else {
            JsonlError::Serialize(error.to_string())
        });
    }
    writer
        .bytes
        .try_reserve_exact(1)
        .map_err(|error| JsonlError::Serialize(error.to_string()))?;
    writer.bytes.push(b'\n');
    String::from_utf8(writer.bytes).map_err(|error| JsonlError::Serialize(error.to_string()))
}

