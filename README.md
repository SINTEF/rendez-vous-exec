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
export RENDEZ_VOUS_WORKER_TOKEN="your-worker-token-here"
./target/release/rendez-vous-exec worker \
    --broker ws://localhost:8080 \
    --token $RENDEZ_VOUS_WORKER_TOKEN \
    --job-category test
```

**Terminal 3 - Run a Client Job:**
```bash
export RENDEZ_VOUS_CLIENT_TOKEN="your-client-token-here"
echo "Hello World" | ./target/release/rendez-vous-exec client \
    --broker ws://localhost:8080 \
    --token $RENDEZ_VOUS_CLIENT_TOKEN \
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
export RENDEZ_VOUS_CLIENT_TOKEN="your-client-token-here"
./target/release/rendez-vous-exec client \
    --broker ws://localhost:8080 \
    --token $RENDEZ_VOUS_CLIENT_TOKEN \
    --job-category test \
    echo "Hello, World!"

# With environment and working directory
./target/release/rendez-vous-exec client \
    --broker ws://localhost:8080 \
    --token $RENDEZ_VOUS_CLIENT_TOKEN \
    --job-category test \
    --env PATH=/usr/bin \
    --cwd /tmp \
    pwd
```

### Interactive Shell

```bash
export RENDEZ_VOUS_CLIENT_TOKEN="your-client-token-here"
./target/release/rendez-vous-exec interactive \
    --broker ws://localhost:8080 \
    --token $RENDEZ_VOUS_CLIENT_TOKEN \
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

**Security Notice**: This system requires proper token configuration. No default tokens are provided for security.

### Token Configuration

Tokens can be configured in two ways:

1. **Via Configuration File:**
```toml
[security]
client_tokens = ["secure-client-token-1", "secure-client-token-2"]
worker_tokens = ["secure-worker-token-1", "secure-worker-token-2"]

[broker]
token = "your-client-or-worker-token"
```

2. **Via Environment Variables:**
```bash
# For broker configuration
export RENDEZ_VOUS_CLIENT_TOKENS="token1,token2,token3"
export RENDEZ_VOUS_WORKER_TOKENS="worker1,worker2"

# For client/worker usage
export RENDEZ_VOUS_CLIENT_TOKEN="your-client-token"
export RENDEZ_VOUS_WORKER_TOKEN="your-worker-token"
```

**Important**: 
- Client and worker tokens are separate - they cannot be interchanged
- Generate secure, unique tokens for production use
- The broker, client, and worker will exit immediately if no valid tokens are configured

### Command Security

Workers can be configured to restrict which commands are allowed to be executed:

```toml
[exec]
# List of allowed commands - supports exact matches and wildcards
allowed_commands = [
    "/usr/bin/cat",
    "/usr/bin/echo", 
    "/usr/bin/python*",  # Allows /usr/bin/python, /usr/bin/python3, etc.
    "/bin/sh"
]
```

**Security Notes:**

- If `allowed_commands` is empty, all commands are allowed (insecure)
- Use absolute paths for better security
- Wildcards (*) are supported at the end of command paths
- Workers log warnings when operating without command restrictions

## Protocol

Simple WebSocket protocol with text control frames and binary data frames. See [SPECS.md](SPECS.md) for complete details.

## Testing

```bash
cargo test
RUST_LOG=debug cargo test test_simple_echo_job -- --nocapture
```

## License

MIT License - see [LICENSE](LICENSE) file for details.