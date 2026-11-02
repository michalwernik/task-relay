# Task Relay

A small job queue in Rust. Send a task over HTTP, and a worker picks it up.
Tasks are saved in SQLite and retried if a worker fails.

Uses Tokio and Rusqlite. Built for learning and home labs.

## Run

In Windows CMD, inside the project folder:

```cmd
set "JOB_BUS_API_KEY=local-test-key-change-me-12345"
cargo run -- server
```

In another CMD, in the same folder:

```cmd
set "JOB_BUS_API_KEY=local-test-key-change-me-12345"
cargo run -- worker 127.0.0.1:3000
```

## Try it

```cmd
curl http://127.0.0.1:3000/jobs/sum -H "X-API-Key: local-test-key-change-me-12345" --data-binary "10 20 30"
```

The response is a job ID. Use it instead of `1` below:

```cmd
curl http://127.0.0.1:3000/jobs/1 -H "X-API-Key: local-test-key-change-me-12345"
```

The result should be `60`. Supported tasks: `sum` and `echo`.
For another device, use the server's private IP and set `JOB_BUS_BIND=0.0.0.0:3000` on the server. Use a trusted LAN or VPN; HTTP is unencrypted.

## Test

```cmd
cargo test
```

Inspired by [Intent Bus](https://github.com/dsecurity49/Intent-Bus).
