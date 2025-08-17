# rendez-vous-exec

A dangerous vibe-coded remote execution system over WebSockets. Run UNIX commands on remote workers through a central broker.

## ⚠️ WARNING: This is a dangerous VibeCoded Prototype

A human Vibe-coded this project using ChatGPT5 and Claude Code. Consider not using it if you are allergic to vibe-coded software engineering.

This was done to explore the capabilities of Vibe coding in Rust and to create a proof-of-concept for a remote execution system. Something somewhat scary.

We observed that AI agents do not really care about security, unless you ask, repeatedly. **This project has not received an independent human-made security audit.**

## Quick Start

**Prerequisites:** Rust/Cargo installed

1. **Build and configure:**

   ```bash
   cargo build --release
   ./target/release/rendez-vous-exec gen-config --output config.toml
   # Edit config.toml to set your secure tokens
   ```

2. **Run (3 terminals):**

   ```bash
   # Terminal 1: Broker
   ./target/release/rendez-vous-exec --config config.toml broker

   # Terminal 2: Worker
   ./target/release/rendez-vous-exec --config config.toml worker --job-category test

   # Terminal 3: Client
   echo "Hello World" | ./target/release/rendez-vous-exec --config config.toml client \
       --job-category test --stdin -- cat
   ```

**Output:** `Hello World`

## Architecture

```
Client                  Broker                  Worker
  |                       |                       |
  |---> WebSocket ------->|                       |
  |     (WSS/HTTPS)       |<----- WebSocket -----|
  |                       |       (WSS/HTTPS)    |
  |                       |                       |
  |-- Job Request ------->|-- Relay Job -------->|
  |-- stdin line -------->|-- Relay stdin ------>|-- flush stdin -->
  |                       |<-- stdout line ------|<-- line buffered -
  |<-- stdout line -------|                       |
  |                       |<-- stderr line ------|<-- line buffered -
  |<-- stderr line -------|                       |
  |<-- Exit Status -------|<-- Exit Status ------|
```

**Real-time Line Streaming**: stdin/stdout/stderr are processed line-by-line for immediate feedback.

- **stdin**: Sent and flushed immediately on each line/write
- **stdout/stderr**: Buffered line reading with immediate transmission

## Features

- Real-time I/O streaming over WebSockets
- Job categories for different worker types
- Token-based authentication
- Binary data support

## Configuration

Edit the generated `config.toml`:

```toml
[security]
client_tokens = ["your-secure-client-token"]
worker_tokens = ["your-secure-worker-token"]

# Optional: Restrict commands workers can run
[exec]
allowed_commands = ["/usr/bin/cat", "/usr/bin/echo", "/bin/sh"]
```

**Security:** Client and worker tokens are separate. Empty `allowed_commands` allows all commands.

## Testing

```bash
cargo test
```

## Gotchas

- *Do Not use in production*: this is a prototype to test vibe coding in Rust. Use at your own risk.
- *This is not a tty proxy*: running `tty` will return `not a tty`. Consider using SSH or similar instead.
- *This has not been security audited by humans*: again, use at your own risk.

## License

MIT License - see [LICENSE](LICENSE) file for details.
