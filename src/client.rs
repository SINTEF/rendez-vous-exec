use crate::protocol::{
    ControlMessage, DataMessage, ExitMessage, HelloMessage, Message, Role, SpawnMessage,
};
use anyhow::{anyhow, Result};
use bytes::Bytes;
use futures_util::{SinkExt, StreamExt};
use std::{
    collections::HashMap,
    io::{self, Write},
    process,
};
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio_tungstenite::{connect_async, tungstenite::Message as WsMessage};
use tracing::{debug, error, info, warn};
use url::Url;

// Special marker to signal real-time stdin streaming mode
// This unique sequence would never appear in normal user data
pub const REALTIME_STDIN_MARKER: &[u8] = b"\x00REALTIME_STDIN_MARKER\x00";

#[derive(Debug, Clone)]
pub struct ClientConfig {
    pub broker_url: String,
    pub token: String,
    pub job_category: String,
    pub agent: String,
}

impl Default for ClientConfig {
    fn default() -> Self {
        Self {
            broker_url: "ws://localhost:8080/ws/client".to_string(),
            token: String::new(),
            job_category: "compute".to_string(),
            agent: "rendez-vous-exec-client/0.1.0".to_string(),
        }
    }
}

#[derive(Debug, Clone)]
pub struct JobRequest {
    pub argv: Vec<String>,
    pub env: HashMap<String, String>,
    pub cwd: Option<String>,
    pub stdin_data: Option<Vec<u8>>,
}

pub async fn run_client(config: ClientConfig, job: JobRequest) -> Result<i32> {
    // Validate token is configured
    if config.token.is_empty() {
        return Err(anyhow!("No client token configured. Please set a token in your config file or via RENDEZ_VOUS_CLIENT_TOKEN environment variable."));
    }

    info!("Starting client for category: {}", config.job_category);

    // Parse and modify URL to add query parameters
    let mut url = Url::parse(&config.broker_url)?;
    url.query_pairs_mut()
        .append_pair("job_category", &config.job_category)
        .append_pair("version", "0");

    // Create request with authorization header
    let host = url.host_str().unwrap_or("localhost");
    let port = url.port().unwrap_or(8080);
    let request = tokio_tungstenite::tungstenite::http::Request::builder()
        .uri(url.to_string())
        .header("Authorization", format!("Bearer {}", config.token))
        .header("Host", format!("{}:{}", host, port))
        .header("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ==")
        .header("Sec-WebSocket-Version", "13")
        .header("Connection", "Upgrade")
        .header("Upgrade", "websocket")
        .body(())?;

    info!("Connecting to broker...");
    let (ws_stream, _) = connect_async(request).await?;
    info!("Connected to broker, waiting for pairing...");

    let (mut ws_sender, mut ws_receiver) = ws_stream.split();

    // Send hello message
    let hello_msg = ControlMessage::Hello(HelloMessage {
        role: Role::Client,
        proto: 0,
        job_category: config.job_category.clone(),
        agent: config.agent.clone(),
    });

    ws_sender.send(hello_msg.to_ws_message()?).await?;
    debug!("Sent hello message");

    // Wait for worker hello
    let mut worker_connected = false;
    while let Some(msg_result) = ws_receiver.next().await {
        match msg_result {
            Ok(ws_msg) => match Message::from_ws_message(ws_msg) {
                Ok(Message::Control(ControlMessage::Hello(hello))) => {
                    if hello.role == Role::Worker {
                        info!("Connected to worker: {}", hello.agent);
                        worker_connected = true;
                        break;
                    }
                }
                Ok(Message::Control(ControlMessage::Error(error))) => {
                    error!("Broker error: {}", error.message);
                    return Err(anyhow!(error.message));
                }
                Ok(msg) => {
                    debug!("Unexpected message while waiting for worker: {:?}", msg);
                }
                Err(e) => {
                    warn!("Failed to parse message: {}", e);
                }
            },
            Err(e) => {
                error!("WebSocket error: {}", e);
                return Err(e.into());
            }
        }
    }

    if !worker_connected {
        return Err(anyhow!("Failed to connect to worker"));
    }

    // Send spawn request
    let spawn_msg = ControlMessage::Spawn(SpawnMessage {
        argv: job.argv.clone(),
        env: job.env.clone(),
        cwd: job.cwd.clone(),
        stdin: if job.stdin_data.is_some() {
            "stream".to_string()
        } else {
            "none".to_string()
        },
        stdout_mode: "stream".to_string(),
        stderr_mode: "stream".to_string(),
        time_limit_ms: 0,
        max_output_bytes: 0,
    });

    ws_sender.send(spawn_msg.to_ws_message()?).await?;
    info!("Sent spawn request: {:?}", job.argv);

    // Handle stdin data - either pre-loaded data or real-time streaming
    let (stdin_task_handle, mut stdin_rx) = if let Some(stdin_data) = job.stdin_data {
        if stdin_data == REALTIME_STDIN_MARKER {
            // Marker signals real-time stdin streaming
            let (stdin_tx, stdin_rx) = tokio::sync::mpsc::unbounded_channel::<WsMessage>();

            // Spawn task to read from stdin in real-time
            let stdin_task = tokio::spawn(async move {
                let mut stdin = BufReader::new(tokio::io::stdin());
                let mut buffer = Vec::new();

                loop {
                    match stdin.read_until(b'\n', &mut buffer).await {
                        Ok(0) => {
                            // EOF reached
                            let eof_msg = ControlMessage::StdinEof;
                            if let Ok(ws_msg) = eof_msg.to_ws_message() {
                                let _ = stdin_tx.send(ws_msg);
                            }
                            break;
                        }
                        Ok(_) => {
                            let stdin_msg = DataMessage::Stdin(Bytes::copy_from_slice(&buffer));
                            if stdin_tx.send(stdin_msg.to_ws_message()).is_err() {
                                break;
                            }
                            buffer.clear();
                        }
                        Err(e) => {
                            error!("Failed to read from stdin: {}", e);
                            break;
                        }
                    }
                }
            });

            (Some(stdin_task), Some(stdin_rx))
        } else if stdin_data.is_empty() {
            // Empty stdin data - just send EOF immediately
            let eof_msg = ControlMessage::StdinEof;
            ws_sender.send(eof_msg.to_ws_message()?).await?;
            debug!("Sent stdin EOF for empty stdin data");

            (None, None)
        } else {
            // Pre-loaded stdin data - send it immediately
            // Maximum chunk size for data without newlines (64KB)
            const MAX_CHUNK_SIZE: usize = 65536;

            // Split data by lines and send each line separately
            let data_str = String::from_utf8_lossy(&stdin_data);
            let data_string = data_str.to_string();
            let mut remaining_data = data_string.as_str();

            while !remaining_data.is_empty() {
                if let Some(newline_pos) = remaining_data.find('\n') {
                    // Send line including the newline character
                    let line = &remaining_data[..=newline_pos];
                    let stdin_msg = DataMessage::Stdin(Bytes::from(line.to_string()));
                    ws_sender.send(stdin_msg.to_ws_message()).await?;
                    debug!("Sent stdin line: {:?}", line.trim_end());
                    remaining_data = &remaining_data[newline_pos + 1..];
                } else {
                    // Handle remaining data without newlines by chunking
                    if remaining_data.len() <= MAX_CHUNK_SIZE {
                        // Send remaining data if it's smaller than chunk size
                        let stdin_msg = DataMessage::Stdin(Bytes::from(remaining_data.to_string()));
                        ws_sender.send(stdin_msg.to_ws_message()).await?;
                        debug!("Sent remaining stdin data: {} bytes", remaining_data.len());
                        break;
                    } else {
                        // Send data in chunks to avoid memory issues
                        let chunk = &remaining_data[..MAX_CHUNK_SIZE];
                        let stdin_msg = DataMessage::Stdin(Bytes::from(chunk.to_string()));
                        ws_sender.send(stdin_msg.to_ws_message()).await?;
                        debug!("Sent stdin chunk: {} bytes", chunk.len());
                        remaining_data = &remaining_data[MAX_CHUNK_SIZE..];
                    }
                }
            }

            // Send stdin EOF for pre-loaded data
            let eof_msg = ControlMessage::StdinEof;
            ws_sender.send(eof_msg.to_ws_message()?).await?;
            debug!("Sent stdin EOF");

            (None, None)
        }
    } else {
        // No stdin data at all
        (None, None)
    };

    // Handle output and wait for exit
    let mut exit_code = 0;
    loop {
        tokio::select! {
            // Forward stdin messages if we have real-time streaming
            stdin_msg = async {
                match stdin_rx.as_mut() {
                    Some(rx) => rx.recv().await,
                    None => futures_util::future::pending().await
                }
            } => {
                if let Some(msg) = stdin_msg {
                    if let Err(e) = ws_sender.send(msg).await {
                        error!("Failed to send stdin: {}", e);
                        break;
                    }
                }
            }

            // Handle incoming WebSocket messages
            msg_result = ws_receiver.next() => {
                if let Some(msg_result) = msg_result {
                    match msg_result {
                        Ok(ws_msg) => {
                            match Message::from_ws_message(ws_msg) {
                                Ok(Message::Data(DataMessage::Stdout(data))) => {
                                    io::stdout().write_all(&data)?;
                                    io::stdout().flush()?;
                                }
                                Ok(Message::Data(DataMessage::Stderr(data))) => {
                                    io::stderr().write_all(&data)?;
                                    io::stderr().flush()?;
                                }
                                Ok(Message::Control(ControlMessage::Exit(exit_msg))) => {
                                    debug!("Received exit message: {:?}", exit_msg);
                                    let final_exit_code = match exit_msg {
                                        ExitMessage::Exited { code } => {
                                            info!("Process exited with code: {}", code);
                                            code
                                        }
                                        ExitMessage::Signaled { signal } => {
                                            info!("Process terminated by signal: {}", signal);
                                            128 // Convention for signal termination
                                        }
                                    };

                                    // If we have a stdin task running (real-time mode), exit immediately
                                    // to avoid hanging on stdin read
                                    if stdin_task_handle.is_some() {
                                        debug!("Exiting immediately to avoid stdin hang");
                                        process::exit(final_exit_code);
                                    }

                                    exit_code = final_exit_code;
                                    break;
                                }
                                Ok(Message::Control(ControlMessage::Error(error))) => {
                                    error!("Worker error: {}", error.message);
                                    return Err(anyhow!(error.message));
                                }
                                Ok(msg) => {
                                    debug!("Received other message: {:?}", msg);
                                }
                                Err(e) => {
                                    warn!("Failed to parse message: {}", e);
                                }
                            }
                        }
                        Err(e) => {
                            error!("WebSocket error: {}", e);
                            break;
                        }
                    }
                } else {
                    break;
                }
            }
        }
    }

    // Clean up stdin task if it was spawned
    if let Some(task) = stdin_task_handle {
        task.abort();
    }

    Ok(exit_code)
}

pub async fn run_interactive_client(
    config: ClientConfig,
    argv: Vec<String>,
    env: HashMap<String, String>,
    cwd: Option<String>,
) -> Result<i32> {
    info!(
        "Starting interactive client for category: {}",
        config.job_category
    );

    // Parse and modify URL to add query parameters
    let mut url = Url::parse(&config.broker_url)?;
    url.query_pairs_mut()
        .append_pair("job_category", &config.job_category)
        .append_pair("version", "0");

    // Create request with authorization header
    let host = url.host_str().unwrap_or("localhost");
    let port = url.port().unwrap_or(8080);
    let request = tokio_tungstenite::tungstenite::http::Request::builder()
        .uri(url.to_string())
        .header("Authorization", format!("Bearer {}", config.token))
        .header("Host", format!("{}:{}", host, port))
        .header("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ==")
        .header("Sec-WebSocket-Version", "13")
        .header("Connection", "Upgrade")
        .header("Upgrade", "websocket")
        .body(())?;

    info!("Connecting to broker...");
    let (ws_stream, _) = connect_async(request).await?;
    info!("Connected to broker, waiting for pairing...");

    let (mut ws_sender, mut ws_receiver) = ws_stream.split();

    // Send hello message
    let hello_msg = ControlMessage::Hello(HelloMessage {
        role: Role::Client,
        proto: 0,
        job_category: config.job_category.clone(),
        agent: config.agent.clone(),
    });

    ws_sender.send(hello_msg.to_ws_message()?).await?;
    debug!("Sent hello message");

    // Wait for worker hello
    let mut worker_connected = false;
    while let Some(msg_result) = ws_receiver.next().await {
        match msg_result {
            Ok(ws_msg) => match Message::from_ws_message(ws_msg) {
                Ok(Message::Control(ControlMessage::Hello(hello))) => {
                    if hello.role == Role::Worker {
                        info!("Connected to worker: {}", hello.agent);
                        worker_connected = true;
                        break;
                    }
                }
                Ok(Message::Control(ControlMessage::Error(error))) => {
                    error!("Broker error: {}", error.message);
                    return Err(anyhow!(error.message));
                }
                Ok(msg) => {
                    debug!("Unexpected message while waiting for worker: {:?}", msg);
                }
                Err(e) => {
                    warn!("Failed to parse message: {}", e);
                }
            },
            Err(e) => {
                error!("WebSocket error: {}", e);
                return Err(e.into());
            }
        }
    }

    if !worker_connected {
        return Err(anyhow!("Failed to connect to worker"));
    }

    // Send spawn request
    let spawn_msg = ControlMessage::Spawn(SpawnMessage {
        argv: argv.clone(),
        env: env.clone(),
        cwd: cwd.clone(),
        stdin: "stream".to_string(),
        stdout_mode: "stream".to_string(),
        stderr_mode: "stream".to_string(),
        time_limit_ms: 0,
        max_output_bytes: 0,
    });

    ws_sender.send(spawn_msg.to_ws_message()?).await?;
    info!("Sent spawn request: {:?}", argv);

    // Create channel for stdin messages
    let (stdin_tx, mut stdin_rx) = tokio::sync::mpsc::unbounded_channel::<WsMessage>();

    // Spawn task to read from stdin
    let stdin_task = tokio::spawn(async move {
        let mut stdin = BufReader::new(tokio::io::stdin());
        let mut buffer = Vec::new();

        loop {
            match stdin.read_until(b'\n', &mut buffer).await {
                Ok(0) => {
                    // EOF reached
                    let eof_msg = ControlMessage::StdinEof;
                    if let Ok(ws_msg) = eof_msg.to_ws_message() {
                        let _ = stdin_tx.send(ws_msg);
                    }
                    break;
                }
                Ok(_) => {
                    let stdin_msg = DataMessage::Stdin(Bytes::copy_from_slice(&buffer));
                    if stdin_tx.send(stdin_msg.to_ws_message()).is_err() {
                        break;
                    }
                    buffer.clear();
                }
                Err(e) => {
                    error!("Failed to read from stdin: {}", e);
                    break;
                }
            }
        }
    });

    // Handle output and wait for exit
    let mut exit_code = 0;
    loop {
        tokio::select! {
            // Forward stdin messages
            stdin_msg = stdin_rx.recv() => {
                if let Some(msg) = stdin_msg {
                    if let Err(e) = ws_sender.send(msg).await {
                        error!("Failed to send stdin: {}", e);
                        break;
                    }
                }
            }

            // Handle incoming messages
            msg_result = ws_receiver.next() => {
                if let Some(msg_result) = msg_result {
                    match msg_result {
                        Ok(ws_msg) => {
                            match Message::from_ws_message(ws_msg) {
                                Ok(Message::Data(DataMessage::Stdout(data))) => {
                                    io::stdout().write_all(&data)?;
                                    io::stdout().flush()?;
                                }
                                Ok(Message::Data(DataMessage::Stderr(data))) => {
                                    io::stderr().write_all(&data)?;
                                    io::stderr().flush()?;
                                }
                                Ok(Message::Control(ControlMessage::Exit(exit_msg))) => {
                                    match exit_msg {
                                        ExitMessage::Exited { code } => {
                                            info!("Process exited with code: {}", code);
                                            exit_code = code;
                                        }
                                        ExitMessage::Signaled { signal } => {
                                            info!("Process terminated by signal: {}", signal);
                                            exit_code = 128; // Convention for signal termination
                                        }
                                    }
                                    break;
                                }
                                Ok(Message::Control(ControlMessage::Error(error))) => {
                                    error!("Worker error: {}", error.message);
                                    return Err(anyhow!(error.message));
                                }
                                Ok(msg) => {
                                    debug!("Received other message: {:?}", msg);
                                }
                                Err(e) => {
                                    warn!("Failed to parse message: {}", e);
                                }
                            }
                        }
                        Err(e) => {
                            error!("WebSocket error: {}", e);
                            break;
                        }
                    }
                } else {
                    break;
                }
            }
        }
    }

    // Clean up stdin task
    stdin_task.abort();

    Ok(exit_code)
}

#[cfg(test)]
mod tests {
    use super::*;
    use url::Url;

    #[test]
    fn test_client_config_default() {
        let config = ClientConfig::default();
        assert_eq!(config.broker_url, "ws://localhost:8080/ws/client");
        assert_eq!(config.token, ""); // No default token for security
        assert_eq!(config.job_category, "compute");
        assert_eq!(config.agent, "rendez-vous-exec-client/0.1.0");
    }

    #[test]
    fn test_client_config_custom() {
        let config = ClientConfig {
            broker_url: "wss://example.com/ws/client".to_string(),
            token: "custom_client_token".to_string(),
            job_category: "ml".to_string(),
            agent: "custom-client/3.0".to_string(),
        };

        assert_eq!(config.broker_url, "wss://example.com/ws/client");
        assert_eq!(config.token, "custom_client_token");
        assert_eq!(config.job_category, "ml");
        assert_eq!(config.agent, "custom-client/3.0");
    }

    #[test]
    fn test_job_request_creation() {
        let mut env = HashMap::new();
        env.insert("TEST_VAR".to_string(), "test_value".to_string());

        let job = JobRequest {
            argv: vec!["python".to_string(), "script.py".to_string()],
            env,
            cwd: Some("/home/user/project".to_string()),
            stdin_data: Some(b"input data\n".to_vec()),
        };

        assert_eq!(job.argv, vec!["python", "script.py"]);
        assert_eq!(job.env.get("TEST_VAR"), Some(&"test_value".to_string()));
        assert_eq!(job.cwd, Some("/home/user/project".to_string()));
        assert_eq!(job.stdin_data, Some(b"input data\n".to_vec()));
    }

    #[test]
    fn test_job_request_minimal() {
        let job = JobRequest {
            argv: vec!["ls".to_string()],
            env: HashMap::new(),
            cwd: None,
            stdin_data: None,
        };

        assert_eq!(job.argv, vec!["ls"]);
        assert!(job.env.is_empty());
        assert_eq!(job.cwd, None);
        assert_eq!(job.stdin_data, None);
    }

    #[test]
    fn test_url_construction_with_query_params() {
        let config = ClientConfig {
            broker_url: "ws://localhost:8080/ws/client".to_string(),
            job_category: "test-category".to_string(),
            ..Default::default()
        };

        // Simulate URL construction logic from run_client
        let mut url = Url::parse(&config.broker_url).unwrap();
        url.query_pairs_mut()
            .append_pair("job_category", &config.job_category)
            .append_pair("version", "0");

        assert_eq!(
            url.as_str(),
            "ws://localhost:8080/ws/client?job_category=test-category&version=0"
        );
    }

    #[test]
    fn test_spawn_message_generation_with_stdin() {
        let job = JobRequest {
            argv: vec!["cat".to_string()],
            env: HashMap::new(),
            cwd: Some("/tmp".to_string()),
            stdin_data: Some(b"hello world".to_vec()),
        };

        // Simulate spawn message creation logic
        let spawn_msg = SpawnMessage {
            argv: job.argv.clone(),
            env: job.env.clone(),
            cwd: job.cwd.clone(),
            stdin: if job.stdin_data.is_some() {
                "stream".to_string()
            } else {
                "none".to_string()
            },
            stdout_mode: "stream".to_string(),
            stderr_mode: "stream".to_string(),
            time_limit_ms: 0,
            max_output_bytes: 0,
        };

        assert_eq!(spawn_msg.argv, vec!["cat"]);
        assert_eq!(spawn_msg.cwd, Some("/tmp".to_string()));
        assert_eq!(spawn_msg.stdin, "stream");
        assert_eq!(spawn_msg.stdout_mode, "stream");
        assert_eq!(spawn_msg.stderr_mode, "stream");
    }

    #[test]
    fn test_spawn_message_generation_without_stdin() {
        let job = JobRequest {
            argv: vec!["echo".to_string(), "hello".to_string()],
            env: HashMap::new(),
            cwd: None,
            stdin_data: None,
        };

        let spawn_msg = SpawnMessage {
            argv: job.argv.clone(),
            env: job.env.clone(),
            cwd: job.cwd.clone(),
            stdin: if job.stdin_data.is_some() {
                "stream".to_string()
            } else {
                "none".to_string()
            },
            stdout_mode: "stream".to_string(),
            stderr_mode: "stream".to_string(),
            time_limit_ms: 0,
            max_output_bytes: 0,
        };

        assert_eq!(spawn_msg.argv, vec!["echo", "hello"]);
        assert_eq!(spawn_msg.cwd, None);
        assert_eq!(spawn_msg.stdin, "none");
    }

    #[test]
    fn test_exit_code_handling() {
        // Test successful exit
        let exit_msg = ExitMessage::Exited { code: 0 };
        let exit_code = match exit_msg {
            ExitMessage::Exited { code } => code,
            ExitMessage::Signaled { .. } => 128,
        };
        assert_eq!(exit_code, 0);

        // Test error exit
        let exit_msg = ExitMessage::Exited { code: 1 };
        let exit_code = match exit_msg {
            ExitMessage::Exited { code } => code,
            ExitMessage::Signaled { .. } => 128,
        };
        assert_eq!(exit_code, 1);

        // Test signal termination
        let exit_msg = ExitMessage::Signaled {
            signal: "SIGTERM".to_string(),
        };
        let exit_code = match exit_msg {
            ExitMessage::Exited { code } => code,
            ExitMessage::Signaled { .. } => 128,
        };
        assert_eq!(exit_code, 128);
    }

    #[tokio::test]
    async fn test_hello_message_creation() {
        let config = ClientConfig {
            job_category: "test".to_string(),
            agent: "test-client/1.0".to_string(),
            ..Default::default()
        };

        let hello_msg = HelloMessage {
            role: Role::Client,
            proto: 0,
            job_category: config.job_category.clone(),
            agent: config.agent.clone(),
        };

        assert_eq!(hello_msg.role, Role::Client);
        assert_eq!(hello_msg.proto, 0);
        assert_eq!(hello_msg.job_category, "test");
        assert_eq!(hello_msg.agent, "test-client/1.0");
    }

    #[test]
    fn test_client_config_clone() {
        let config = ClientConfig {
            broker_url: "ws://test.com".to_string(),
            token: "test_token".to_string(),
            job_category: "test".to_string(),
            agent: "test/1.0".to_string(),
        };

        let cloned = config.clone();
        assert_eq!(config.broker_url, cloned.broker_url);
        assert_eq!(config.token, cloned.token);
        assert_eq!(config.job_category, cloned.job_category);
        assert_eq!(config.agent, cloned.agent);
    }

    #[test]
    fn test_job_request_clone() {
        let job = JobRequest {
            argv: vec!["test".to_string()],
            env: [("KEY".to_string(), "value".to_string())].into(),
            cwd: Some("/path".to_string()),
            stdin_data: Some(b"data".to_vec()),
        };

        let cloned = job.clone();
        assert_eq!(job.argv, cloned.argv);
        assert_eq!(job.env, cloned.env);
        assert_eq!(job.cwd, cloned.cwd);
        assert_eq!(job.stdin_data, cloned.stdin_data);
    }
}
