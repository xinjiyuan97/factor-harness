use std::{env, fs, process::ExitCode};

use fh_schema::SchemaDocument;

fn main() -> ExitCode {
    let paths = env::args().skip(1).collect::<Vec<_>>();
    if paths.is_empty() {
        eprintln!("usage: cargo run -p fh-schema --example fingerprint -- <schema.json>...");
        return ExitCode::FAILURE;
    }

    for path in paths {
        let result = fs::read_to_string(&path)
            .map_err(|error| error.to_string())
            .and_then(|source| {
                SchemaDocument::parse_json(&source).map_err(|error| error.to_string())
            });
        match result {
            Ok(schema) => println!(
                "{}\t{}\t{}\t{}",
                path,
                schema.id(),
                schema.version(),
                schema.fingerprint()
            ),
            Err(error) => {
                eprintln!("{path}: {error}");
                return ExitCode::FAILURE;
            }
        }
    }
    ExitCode::SUCCESS
}
