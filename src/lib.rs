use rusqlite::{Connection, OptionalExtension, params};
use std::time::Duration;

#[derive(Debug)]
pub struct Job {
    pub id: i64,
    pub goal: String,
    pub payload: String,
    pub status: String,
    pub attempts: i64,
    pub max_attempts: i64,
    pub token: Option<String>,
    pub result: Option<String>,
    pub error: Option<String>,
}

pub struct Queue(Connection);


impl Queue {
    pub fn open(path: &str) -> rusqlite::Result<Self> {
        let db = Connection::open(path)?;
        db.busy_timeout(Duration::from_secs(5))?;
        db.execute_batch(
            "PRAGMA journal_mode=WAL;
            CREATE TABLE IF NOT EXISTS jobs (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                goal TEXT NOT NULL, payload TEXT NOT NULL,
                status TEXT NOT NULL DEFAULT 'pending',
                attempts INTEGER NOT NULL DEFAULT 0,
                max_attempts INTEGER NOT NULL,
                lease_until INTEGER, token TEXT, result TEXT, error TEXT
            );
            CREATE INDEX IF NOT EXISTS ready_jobs ON jobs(status, id);",
        )?;
        Ok(Self(db))
    }

    pub fn enqueue(&self, goal: &str, payload: &str, max: i64) -> rusqlite::Result<i64> {
        self.0.execute(
            "INSERT INTO jobs(goal,payload,max_attempts) VALUES(?1,?2,?3)",
            params![goal, payload, max],
        )?;
        Ok(self.0.last_insert_rowid())
    }

    pub fn get(&self, id: i64) -> rusqlite::Result<Option<Job>> {
        self.0
            .query_row("SELECT * FROM jobs WHERE id=?1", [id], read_job)
            .optional()
    }

    pub fn claim(&mut self, now: i64, lease: i64) -> rusqlite::Result<Option<Job>> {
        let tx = self
            .0
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        tx.execute(
            "UPDATE jobs
            SET status=CASE WHEN attempts>=max_attempts THEN 'failed' ELSE 'pending' END,
                lease_until=NULL, token=NULL, error='Worker lease expired'
            WHERE status='running' AND lease_until<=?1",
            [now],
        )?;
        let job = tx
            .query_row(
                "UPDATE jobs
            SET status='running', attempts=attempts+1,
                lease_until=?1, token=lower(hex(randomblob(16)))
            WHERE id=(SELECT id FROM jobs WHERE status='pending' ORDER BY id LIMIT 1)
            RETURNING *",
                [now + lease],
                read_job,
            )
            .optional()?;
        tx.commit()?;
        Ok(job)
    }

    pub fn finish(
        &self,
        id: i64,
        token: &str,
        outcome: Result<&str, &str>,
        now: i64,
    ) -> rusqlite::Result<bool> {
        let (result, error) = match outcome {
            Ok(text) => (Some(text), None),
            Err(text) => (None, Some(text)),
        };
        let changed = self.0.execute(
            "UPDATE jobs
            SET status=CASE WHEN ?1 IS NULL THEN 'succeeded'
                       WHEN attempts>=max_attempts THEN 'failed' ELSE 'pending' END,
                result=?2, error=?1, token=NULL, lease_until=NULL
            WHERE id=?3 AND status='running' AND token=?4 AND lease_until>?5",
            params![error, result, id, token, now],
        )?;
        Ok(changed == 1)
    }
}

fn read_job(row: &rusqlite::Row<'_>) -> rusqlite::Result<Job> {
    Ok(Job {
        id: row.get("id")?,
        goal: row.get("goal")?,
        payload: row.get("payload")?,
        status: row.get("status")?,
        attempts: row.get("attempts")?,
        max_attempts: row.get("max_attempts")?,
        token: row.get("token")?,
        result: row.get("result")?,
        error: row.get("error")?,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn expired_claims_reject_stale_results_and_stop_retrying() {
        let mut q = Queue::open(":memory:").unwrap();
        let id = q.enqueue("echo", "hello", 2).unwrap();
        let first = q.claim(0, 10).unwrap().unwrap();
        assert!(q.claim(9, 10).unwrap().is_none());
        let second = q.claim(10, 10).unwrap().unwrap();
        assert_ne!(first.token, second.token);
        assert!(
            !q.finish(id, first.token.as_deref().unwrap(), Ok("stale"), 11)
                .unwrap()
        );
        assert!(q.claim(20, 10).unwrap().is_none());
        assert_eq!(q.get(id).unwrap().unwrap().status, "failed");
    }

    #[test]
    fn retry_and_success() {
        let mut q = Queue::open(":memory:").unwrap();
        let id = q.enqueue("echo", "hello", 2).unwrap();
        let job = q.claim(0, 60).unwrap().unwrap();
        assert!(
            q.finish(id, job.token.as_deref().unwrap(), Err("oops"), 1)
                .unwrap()
        );
        let job = q.claim(2, 60).unwrap().unwrap();
        assert_eq!(job.attempts, 2);
        assert!(
            q.finish(id, job.token.as_deref().unwrap(), Ok("hello"), 3)
                .unwrap()
        );
        let job = q.get(id).unwrap().unwrap();
        assert_eq!(job.status, "succeeded");
        assert_eq!(job.result.as_deref(), Some("hello"));
        assert!(job.error.is_none());
    }

    #[test]
    fn persistence_and_concurrent_claims() {
        let path = std::env::temp_dir().join(format!(
            "queue-{}-{}.db",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let path = path.to_str().unwrap().to_owned();
        let q = Queue::open(&path).unwrap();
        let id = q.enqueue("echo", "persisted", 3).unwrap();
        drop(q);
        let barrier = std::sync::Arc::new(std::sync::Barrier::new(8));
        let threads: Vec<_> = (0..8)
            .map(|_| {
                let path = path.clone();
                let barrier = barrier.clone();
                std::thread::spawn(move || {
                    let mut q = Queue::open(&path).unwrap();
                    barrier.wait();
                    q.claim(0, 60).unwrap().map(|job| job.id)
                })
            })
            .collect();
        let ids: Vec<_> = threads
            .into_iter()
            .filter_map(|t| t.join().unwrap())
            .collect();
        assert_eq!(ids, vec![id]);
        std::fs::remove_file(path).unwrap();
    }
}
