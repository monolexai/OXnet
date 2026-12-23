use super::{ToolOutput, ToolStatus};
use serde_json::{json, Value};

fn object<const N: usize>(fields: [(&str, Value); N]) -> Value {
    Value::Object(fields.into_iter().map(|(k, v)| (k.to_owned(), v)).collect())
}

fn assemble(
    content: Value,
    status: ToolStatus,
    exit_code: Option<i32>,
    artifacts: Option<Value>,
    errors: Option<Value>,
    details: Option<Value>,
    display_output: Option<Value>,
) -> Value {
    let mut record = object([
        ("content", content),
        ("status", json!(status)),
        ("exitCode", json!(exit_code)),
    ]);
    if let Some(artifacts) = artifacts {
        record["artifacts"] = artifacts;
    }
    if let Some(errors) = errors {
        record["artifactErrors"] = errors;
    }
    if let Some(details) = details {
        record["details"] = details;
    }
    if let Some(display) = display_output {record["displayOutput"] = display;}
    record
}

impl ToolOutput {
    pub fn into_record(self) -> Value {
        let mut blocks = Vec::new();
        blocks.push(object([
            ("type", Value::String("text".into())),
            ("text", Value::String(self.text.into_legacy_string())),
        ]));
        for image in self.images {
            blocks.push(object([
                ("type", Value::String("image".into())),
                ("data", Value::String(image.data)),
                ("mimeType", Value::String(image.mime_type)),
            ]));
        }
        let artifacts = (!self.artifacts.is_empty()).then(|| {
            Value::Array(
                self.artifacts
                    .into_iter()
                    .map(|artifact| {
                        object([
                            ("path", Value::String(artifact.path)),
                            ("bytes", Value::Number(artifact.bytes.into())),
                            ("sha256", Value::String(artifact.sha256)),
                        ])
                    })
                    .collect(),
            )
        });
        let errors = (!self.artifact_errors.is_empty()).then(|| {
            Value::Array(
                self.artifact_errors
                    .into_iter()
                    .map(Value::String)
                    .collect(),
            )
        });
        assemble(
            Value::Array(blocks),
            self.status,
            self.exit_code,
            artifacts,
            errors,
            self.details,
            self.display_output.map(|text|Value::String(text.into_legacy_string())),
        )
    }
}

