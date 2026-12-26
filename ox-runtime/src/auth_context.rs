use crate::Error;
use serde_json::Value;
use std::io::Write;

pub(crate) fn current() -> Result<monolex_auth::AuthStoreContext, Error> {
    monolex_auth::auth_store_context().map_err(Error::from)
}

pub(crate) fn host_value() -> Value {
    current().ok().and_then(|context| serde_json::to_value(context).ok()).unwrap_or(Value::Null)
}

pub(crate) fn write_to(mut output: impl Write) -> Result<(), Error> {
    let mut bytes = serde_json::to_vec(&current()?)
        .map_err(|_| Error::Io("could not encode auth context".into()))?;
    bytes.push(b'\n');
    output.write_all(&bytes).map_err(|error| Error::Io(error.to_string()))
}

