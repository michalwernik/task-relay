mod http;
mod server;
mod worker;

use std::{env, error::Error};

type AppResult<T> = Result<T, Box<dyn Error + Send + Sync>>;

#[tokio::main]
async fn main() -> AppResult<()> {
    let key  = env::var("JOB_BUS_API_KEY")?;
    if key.len() < 16 || !key.bytes().all(|c| c.is_ascii_graphic()) {
        return Err(
            "JOB_BUS_API_KEY needs at least 16 printable ASCII characters, without spaces".into(),
        );
    }

    let args: Vec<_> = env::args().collect();
    match args.get(1).map(String::as_str) {
        Some("server") => {
            let db = env::var("JOB_BUS_DB").unwrap_or("queue-v2.db".into());
            let bind = env::var("JOB_BUS_BIND").unwrap_or("127.0.0.1:3000".into());
            let lease: i64 = env::var("JOB_BUS_LEASE_SECONDS")
                .unwrap_or("60".into())
                .parse()?;
            if !(1..=3600).contains(&lease) {
                return Err("Lease must be 1-3600 seconds".into());
            }
            server::run(&bind, db, key, lease).await?;
        }
        Some("worker") => {
            let address = args.get(2).map(String::as_str).unwrap_or("127.0.0.1:3000");
            let address = address
                .strip_prefix("http://")
                .unwrap_or(address)
                .trim_end_matches('/');
            if address.is_empty()
                || address
                    .bytes()
                    .any(|c| c.is_ascii_whitespace() || c == b'/')
            {
                return Err("Use host:port or http://host:port".into());
            }
            worker::run(address, &key).await?;
        }
        _ => return Err("Usage: task-relay server | task-relay worker [host:port]".into()),
    }
    Ok(())
}
