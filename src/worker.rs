use crate::{AppResult, http};
use std::time::Duration;

pub async fn run(address: &str, key: &str) -> AppResult<()> {
    println!("Worker polling {address}; Ctrl+C to stop");
    loop {
        tokio::select! {
            result = tokio::time::timeout(Duration::from_secs(10), process_one(address, key)) => {
                match result {
                    Ok(Ok(())) => {},
                    Ok(Err(error)) => eprintln!("Worker: {error}"),
                    Err(_) => eprintln!("Worker request timed out"),
                }
            }
            _ = tokio::signal::ctrl_c() => return Ok(()),
        }
        tokio::select! {
            _ = tokio::time::sleep(Duration::from_secs(1)) => {},
            _ = tokio::signal::ctrl_c() => return Ok(()),
        }
    }
}

async fn process_one(address: &str, key: &str) -> AppResult<()> {
    let response  = http::request(address, key, "/jobs/claim", None, "").await?;
    if response.body.is_empty() {
        return Ok(());
    }
    let mut lines = response.body.splitn(4, '\n');
    let id = lines.next().ok_or("Missing ID")?;
    let token = lines.next().ok_or("Missing token")?;
    let goal = lines.next().ok_or("Missing goal")?;
    let payload = lines.next().ok_or("Missing payload")?;
    if id.parse::<i64>().is_err()
        || token.len() != 32
        || !token.bytes().all(|c| c.is_ascii_hexdigit())
    {
        return Err("Invalid claim response".into());
    }
    let (action, output) = match execute(goal, payload) {
        Ok(result) => ("complete", result),
        Err(error) => ("fail", error),
    };
    http::request(
        address,
        key,
        &format!("/jobs/{id}/{action}"),
        Some(token),
        &output,
    )
    .await?;
    println!("Processed {id}: {action}");
    Ok(())
}

fn execute(goal: &str, payload: &str) -> Result<String, String> {
    match goal {
        "echo" => Ok(payload.to_owned()),
        "sum" => {
            let mut total = 0.0;
            let mut count = 0;
            for word in payload.split_whitespace() {
                total += word
                    .parse::<f64>()
                    .map_err(|_| "Expected space-separated numbers")?;
                count += 1;
            }
            if count == 0 || !total.is_finite() {
                return Err("Expected finite numbers".into());
            }
            Ok(total.to_string())
        }
        _ => Err(format!("Unsupported goal: {goal}")),
    }
}
