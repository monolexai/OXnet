use std::io::{self, Write};

pub(crate) fn announce_ready(message: serde_json::Value) {
    let send = std::thread::Builder::new().name("ox-host-ready".into()).spawn(move || {
        let mut output = io::stdout().lock();
        if let Err(error) = writeln!(output, "{message}").and_then(|()| output.flush()) {
            lib_diagnostic_output::line(format_args!("Could not deliver host readiness: {error}"));
        }
    });
    if let Err(error) = send {
        lib_diagnostic_output::line(format_args!("Could not start host readiness output: {error}"));
    }
}
