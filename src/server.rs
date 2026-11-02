use crate::{AppResult, http};
use task_relay::Queue;
use std::{
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::net::{TcpListener, TcpStream};

struct Config {
    database: String,
    key: String,
    lease: i64,
}

pub async fn run(bind: &str, database: String, key: String, lease: i64) -> AppResult<()> {
    Queue::open(&database)?;
    let config = Arc::new(Config {
        database,
        key,
        lease,
    });
    let listener = TcpListener::bind(bind).await?;
    println!("Task Relay listening on {bind}");
    loop {
        tokio::select! {
            connection = listener.accept() => {
                let (stream, _) = connection?;
                let config = config.clone();
                tokio::spawn(async move {
                    match tokio::time::timeout(Duration::from_secs(10), serve(stream, config)).await {
                        Ok(Ok(())) => {},
                        Ok(Err(error)) => eprintln!("Connection: {error}"),
                        Err(_) => eprintln!("Connection timed out"),
                    }
                });
            }
            _ = tokio::signal::ctrl_c() => return Ok(()),
        }
    }
}

async fn serve(mut stream: TcpStream, config: Arc<Config>) -> AppResult<()> {
    let message = match http::read(&mut stream).await {
        Ok(message) => message,
        Err(_) => {
            http::respond(&mut stream, 400, "Invalid or unsupported HTTP request\n").await?;
            return Ok(());
        }
    };
    let reply = tokio::task::spawn_blocking(move || route(&message, &config)).await?;
    let (status, body) = match reply {
        Ok(reply) => reply,
        Err(error) => {
            eprintln!("Database: {error}");
            (500, "Database operation failed\n".into())
        }
    };
    http::respond(&mut stream, status, &body).await?;
    Ok(())
}

fn route(request: &http::Message, config: &Config) -> rusqlite::Result<(u16, String)> {
    let parts: Vec<_> = request.start.split_whitespace().collect();
    if parts.len() != 3 || parts[2] != "HTTP/1.1" {
        return Ok(reply(400, "Expected HTTP/1.1"));
    }
    let (method, path) = (parts[0], parts[1]);
    if method == "GET" && path == "/health" {
        return Ok(reply(200, "ok"));
    }
    if request.header("x-api-key") != Some(config.key.as_str()) {
        return Ok(reply(401, "Invalid API key"));
    }

    if request.body.len() > 60 * 1024 {
        return Ok(reply(400, "Task text must be at most 60 KiB"));
    }
    let mut queue = Queue::open(&config.database)?;
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64;
    if method == "POST" && path == "/jobs/claim" {
        return Ok(match queue.claim(now, config.lease)? {
            Some(job) => (
                200,
                format!(
                    "{}\n{}\n{}\n{}",
                    job.id,
                    job.token.as_deref().unwrap_or_default(),
                    job.goal,
                    job.payload
                ),
            ),
            None => (204, String::new()),
        });
    }
    let segments: Vec<_> = path.trim_start_matches('/').split('/').collect();
    match segments.as_slice() {
        ["jobs", goal] if method == "POST" => {
            if goal.is_empty()
                || goal.len() > 100
                || !goal
                    .bytes()
                    .all(|c| c.is_ascii_alphanumeric() || c == b'_' || c == b'-')
            {
                return Ok(reply(400, "Invalid goal"));
            }
            let max: i64 = match request.header("x-max-attempts").unwrap_or("3").parse() {
                Ok(max) if (1..=10).contains(&max) => max,
                _ => return Ok(reply(400, "X-Max-Attempts must be 1-10")),
            };
            let id = queue.enqueue(goal, &request.body, max)?;
            Ok((201, format!("{id}\n")))
        }
        ["jobs", id] if method == "GET" => {
            let Ok(id) = id.parse::<i64>() else {
                return Ok(reply(400, "Invalid job ID"));
            };
            Ok(match queue.get(id)? {
                Some(job) => (
                    200,
                    format!(
                        "id: {}\ngoal: {}\nstatus: {}\nattempts: {}/{}\nerror: {}\nresult:\n{}",
                        job.id,
                        job.goal,
                        job.status,
                        job.attempts,
                        job.max_attempts,
                        job.error.as_deref().unwrap_or(""),
                        job.result.as_deref().unwrap_or("")
                    ),
                ),
                None => reply(404, "Job not found"),
            })
        }
        ["jobs", id, action]
            if method == "POST" && (*action == "complete" || *action == "fail") =>
        {
            let Ok(id) = id.parse::<i64>() else {
                return Ok(reply(400, "Invalid job ID"));
            };
            let Some(token) = request.header("x-claim-token") else {
                return Ok(reply(400, "Missing claim token"));
            };
            let outcome = if *action == "complete" {
                Ok(request.body.as_str())
            } else {
                Err(request.body.as_str())
            };
            Ok(if queue.finish(id, token, outcome, now)? {
                reply(200, "ok")
            } else {
                reply(409, "Claim expired, replaced or completed")
            })
        }
        _ => Ok(reply(404, "Endpoint not found")),
    }
}

fn reply(status: u16, text: &str) -> (u16, String) {
    (status, format!("{text}\n"))
}
