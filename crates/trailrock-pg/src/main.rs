//! `trailrock-pg check [--url <postgres url>]`: exits 0 when the database is as the capture needs
//! it, 1 with the findings on stderr when it is not, and 2 when the check could not run.
//! The URL defaults to `DATABASE_URL`. A service that wants its declared tables compared as well
//! calls [`trailrock_pg::check`] with them from its own binary.

use std::process::ExitCode;

use tokio_postgres::NoTls;

const USAGE: &str = "usage: trailrock-pg check [--url <postgres url>]   (default: $DATABASE_URL)";

#[tokio::main(flavor = "current_thread")]
async fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let url = match args.iter().map(String::as_str).collect::<Vec<_>>()[..] {
        ["check"] => std::env::var("DATABASE_URL").ok(),
        ["check", "--url", url] => Some(url.to_owned()),
        _ => {
            eprintln!("{USAGE}");
            return ExitCode::from(2);
        }
    };
    let Some(url) = url else {
        eprintln!("no database: pass --url or set DATABASE_URL\n{USAGE}");
        return ExitCode::from(2);
    };
    match run(&url).await {
        Ok(0) => {
            println!("ok");
            ExitCode::SUCCESS
        }
        Ok(_) => ExitCode::FAILURE,
        Err(error) => {
            eprintln!("trailrock-pg check could not run: {error}");
            ExitCode::from(2)
        }
    }
}

/// The number of findings, which it has printed to stderr.
async fn run(url: &str) -> Result<usize, tokio_postgres::Error> {
    let (client, connection) = tokio_postgres::connect(url, NoTls).await?;
    tokio::spawn(connection);
    let findings = trailrock_pg::check(&client, &[]).await?;
    for finding in &findings {
        eprintln!("{finding}");
    }
    Ok(findings.len())
}
