# Task Relay

A small persistent job queue for learning how workers recover from failures. A Rust server stores jobs in SQLite. Workers claim them over HTTP and send back the results. The two built-in tasks are `sum` and `echo`.

## What happens if a worker disappears?

A worker claims a job for a limited time. When the lease expires, another worker can claim it with a new token. The server rejects late results from the previous worker. Jobs get up to three attempts by default.

## Run locally

You need Rust with Cargo, a C compiler for bundled SQLite, and curl. Run the following from the repository root in two terminals. Use the same key in both. The example key is for local testing only.

**Terminal 1 — server**

```sh
export JOB_BUS_API_KEY=local-test-key-change-me-12345
cargo run --locked -- server
```

**Terminal 2 — worker**

```sh
export JOB_BUS_API_KEY=local-test-key-change-me-12345
cargo run --locked -- worker 127.0.0.1:3000
```

On Windows CMD, replace each `export` line with `set "JOB_BUS_API_KEY=local-test-key-change-me-12345"`.

**Terminal 3 — submit a job**

```sh
curl http://127.0.0.1:3000/jobs/sum -H "X-API-Key: local-test-key-change-me-12345" --data-binary "10 20 30"
```

Use the returned job ID in place of `1`:

```sh
curl http://127.0.0.1:3000/jobs/1 -H "X-API-Key: local-test-key-change-me-12345"
```

Once the worker finishes, the result is `60`.

The server defaults to `127.0.0.1:3000` and `queue-v2.db`. Override them with `JOB_BUS_BIND` and `JOB_BUS_DB`. HTTP is unencrypted, so keep the server on localhost or a trusted private network and use a fresh key outside this example.

## Tests

```sh
cargo test --locked
cargo build --locked
python3 tests/smoke.py target/debug/task-relay
```

The [smoke test](tests/smoke.py) runs a local server and two workers. It checks retries, expired leases, stale tokens and recovery after a restart.

Inspired by [Intent Bus](https://github.com/dsecurity49/Intent-Bus). [MIT license](LICENSE).
