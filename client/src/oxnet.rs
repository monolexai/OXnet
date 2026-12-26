use std::{env, path::PathBuf, process::Command};

fn engine() -> PathBuf {
    let name = format!("ox-runtime{}", env::consts::EXE_SUFFIX);
    let beside = env::current_exe().ok().and_then(|own| Some(own.parent()?.join(&name)));
    let installed = ox_native::home().map(|home| PathBuf::from(home).join(".openclis/bin").join(&name));
    [beside, installed].into_iter().flatten().find(|place| place.is_file()).unwrap_or_else(|| name.into())
}

fn main() {
    #[cfg(windows)]
    ox_native::keep_handles();
    let args: Vec<_> = env::args_os().skip(1).collect();
    if args.first().is_some_and(|word| word == "--version" || word == "-V") {
        println!("oxnet {}", env!("CARGO_PKG_VERSION"));
        return;
    }
    let error = ox_native::become_program(Command::new(engine()).args(args));
    eprintln!("oxnet: OX does not start: {error}. Install it with: openclis install ox");
    std::process::exit(1);
}
