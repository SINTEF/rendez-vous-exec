# rendez-vous-exec

A tiny remote execution system over WebSockets that allows running processes on remote workers through a central broker.

## Quick Start

Build and try it out:

```bash
git clone <repository-url>
cd rendez-vous-exec
cargo build --release
```

**Terminal 1 - Start the Broker:**
```bash
./target/release/rendez-vous-exec broker
```

**Terminal 2 - Start a Worker:**
```bash
./target/release/rendez-vous-exec worker \
    --broker ws://localhost:8080 \
    --token w_dev_local \
    --job-category test
```

**Terminal 3 - Run a Client Job:**
```bash
echo "Hello World" | ./target/release/rendez-vous-exec client \
    --broker ws://localhost:8080 \
    --token c_dev_local \
    --job-category test \
    --stdin \
    cat
```

Output: `Hello World`

## Features

- **Real-time I/O**: Stream stdin/stdout/stderr in real-time
- **Job Categories**: Workers handle specific job types (compute, gpu, etc.)
- **Load Balancing**: Multiple workers per category  
- **Binary Safe**: Full binary data support
- **Simple Protocol**: WebSocket-based with readable control messages

## Architecture

```
Client                  Broker                  Worker
  |                       |                       |
  |---> WebSocket ------->|                       |
  |     (WSS/HTTPS)       |<----- WebSocket -----|
  |                       |       (WSS/HTTPS)    |
  |                       |                       |
  |-- Job Request ------->|-- Relay Job -------->|
  |-- stdin data -------->|-- Relay stdin ------>|
  |                       |<-- stdout/stderr ----|
  |<-- stdout/stderr -----|                       |
  |<-- Exit Status -------|<-- Exit Status ------|
```

## Usage Examples

### Basic Commands

```bash
# Simple command
./target/release/rendez-vous-exec client \
    --broker ws://localhost:8080 \
    --token c_dev_local \
    --job-category test \
    echo "Hello, World!"

# With environment and working directory
./target/release/rendez-vous-exec client \
    --broker ws://localhost:8080 \
    --token c_dev_local \
    --job-category test \
    --env PATH=/usr/bin \
    --cwd /tmp \
    pwd
```

### Interactive Shell

```bash
./target/release/rendez-vous-exec interactive \
    --broker ws://localhost:8080 \
    --token c_dev_local \
    --job-category test \
    bash
```

## Configuration

Generate and customize config:

```bash
./target/release/rendez-vous-exec gen-config --output config.toml
./target/release/rendez-vous-exec --config config.toml broker
```

## Authentication

Default tokens (testing only):
- **Client**: `c_dev_local`  
- **Worker**: `w_dev_local`

For production, generate secure tokens in your config file. Client and worker tokens are separate - they cannot be interchanged.

## Protocol

Simple WebSocket protocol with text control frames and binary data frames. See [SPECS.md](SPECS.md) for complete details.

## Testing

```bash
cargo test
RUST_LOG=debug cargo test test_simple_echo_job -- --nocapture
```

## License

MIT License - see [LICENSE](LICENSE) file for details.