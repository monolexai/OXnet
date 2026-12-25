use crate::Error;
use ox_status::service::{Operation, Request, MAX_FRAME_BYTES};
use std::io::{self, BufRead, Read, Write};

pub(crate) fn run(args: impl Iterator<Item = std::ffi::OsString>) -> Result<String, Error> {
    let args: Vec<String> = args.map(|arg| arg.to_string_lossy().into_owned()).collect();
    match args.iter().map(String::as_str).collect::<Vec<_>>().as_slice() {
        ["jev", "--stdio"] => serve().map(|()| String::new()),
        ["jev", "import", path] => {
            let imported = monolex_auth::import_api_key_file("typesafe", std::path::Path::new(path))?;
            Ok(format!("{}\n", serde_json::json!({"provider":"typesafe", "imported":imported,
                "verified":true, "sourceRetained":true, "authContext":crate::auth_context::host_value()})))
        }
        _ => Err(Error::Usage("service jev --stdio | service jev import <private-key-file>".into())),
    }
}

fn serve() -> Result<(), Error> {
    let mut input = io::stdin().lock();
    let mut output = io::stdout().lock();
    loop {
        let mut line = Vec::new();
        let count = input.by_ref().take((MAX_FRAME_BYTES + 1) as u64).read_until(b'\n', &mut line)?;
        if count == 0 { return Ok(()); }
        if count > MAX_FRAME_BYTES || line.last() != Some(&b'\n') { return Err(Error::Usage("Jev request exceeds frame limit".into())); }
        let request: Request = serde_json::from_slice(&line).map_err(|_| Error::Usage("Invalid Jev request".into()))?;
        let listed = matches!(request.operation, Operation::Models).then(crate::models::Store::current).transpose()?
            .map(|models| models.rows().into_iter().map(|(provider, id)| format!("{provider}/{id}")).collect());
        let mut response = ox_status::native::respond(request);
        response.models = listed;
        serde_json::to_writer(&mut output, &response)?;
        output.write_all(b"\n")?;
        output.flush()?;
    }
}
