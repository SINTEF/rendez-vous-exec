use crate::protocol::{
    ControlMessage, DataMessage, ErrorMessage, ExitMessage, HelloMessage, Message, Role,
    SpawnMessage,
};
use bytes::Bytes;
use futures_util::{SinkExt, StreamExt};
use std::process::Stdio;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    process::Command,
    time::Duration,
};
use tokio_tungstenite::{connect_async, tungstenite::Message as WsMessage};
use tracing::{debug, error, info, warn};
use url::Url;

#[derive(Debug, Clone)]
pub struct WorkerConfig {
    pub broker_url: String,
    pub token: String,
    pub job_category: String,
    pub agent: String,
    pub allowed_commands: Vec<String>,
}

impl Default for WorkerConfig {
    fn default() -> Self {
        Self {
            broker_url: "ws://localhost:8080/ws/worker".to_string(),
            token: String::new(),
            job_category: "compute".to_string(),
            agent: "rendez-vous-exec-worker/0.1.0".to_string(),
            allowed_commands: Vec::new(),
        }
    }
}

pub async fn run_worker(
    config: WorkerConfig,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    // Validate token is configured
    if config.token.is_empty() {
        return Err("No worker token configured. Please set a token in your config file or via RENDEZ_VOUS_WORKER_TOKEN environment variable.".into());
    }

    info!("Starting worker for category: {}", config.job_category);
    if config.allowed_commands.is_empty() {
        warn!("Worker has no command restrictions - all commands are allowed. This is insecure!");
    } else {
        info!(
            "Worker allows {} commands: {:?}",
            config.allowed_commands.len(),
            config.allowed_commands
        );
    }

    loop {
        match connect_and_handle(&config).await {
            Ok(()) => {
                info!("Worker connection completed normally");
                break;
            }
            Err(e) => {
                error!("Worker connection failed: {}", e);
                info!("Retrying in 5 seconds...");
                tokio::time::sleep(Duration::from_secs(5)).await;
            }
        }
    }

    Ok(())
}

async fn connect_and_handle(
    config: &WorkerConfig,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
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
        role: Role::Worker,
        proto: 0,
        job_category: config.job_category.clone(),
        agent: config.agent.clone(),
    });

    ws_sender.send(hello_msg.to_ws_message()?).await?;
    debug!("Sent hello message");

    // Handle messages
    while let Some(msg_result) = ws_receiver.next().await {
        match msg_result {
            Ok(ws_msg) => {
                match Message::from_ws_message(ws_msg) {
                    Ok(Message::Control(ControlMessage::Spawn(spawn_msg))) => {
                        info!("Received spawn request: {:?}", spawn_msg.argv);

                        // Handle the spawn request directly in this function
                        if let Err(e) = handle_spawn_request(
                            spawn_msg,
                            config,
                            &mut ws_sender,
                            &mut ws_receiver,
                        )
                        .await
                        {
                            error!("Failed to handle spawn request: {}", e);

                            let error_msg = ControlMessage::Error(ErrorMessage {
                                r#where: "worker".to_string(),
                                stage: "spawn".to_string(),
                                message: e.to_string(),
                                retryable: false,
                            });
                            let _ = ws_sender.send(error_msg.to_ws_message()?).await;
                        }

                        // Connection ends after handling one job
                        break;
                    }
                    Ok(Message::Control(ControlMessage::Hello(_))) => {
                        debug!("Received hello from client");
                    }
                    Ok(Message::Data(DataMessage::Stdin(_))) => {
                        debug!("Received stdin data before spawn - ignoring");
                    }
                    Ok(Message::Control(ControlMessage::StdinEof)) => {
                        debug!("Received stdin EOF before spawn - ignoring");
                    }
                    Ok(Message::Control(ControlMessage::Terminate(_))) => {
                        debug!("Received terminate request before spawn - ignoring");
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
    }

    Ok(())
}

/// Check if a command is allowed based on the allowed_commands list
/// Only supports exact matches for security
fn is_command_allowed(command: &str, allowed_commands: &[String]) -> bool {
    allowed_commands.contains(&command.to_string())
}

async fn handle_spawn_request(
    spawn_msg: SpawnMessage,
    config: &WorkerConfig,
    ws_sender: &mut futures_util::stream::SplitSink<
        tokio_tungstenite::WebSocketStream<
            tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
        >,
        WsMessage,
    >,
    ws_receiver: &mut futures_util::stream::SplitStream<
        tokio_tungstenite::WebSocketStream<
            tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
        >,
    >,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    if spawn_msg.argv.is_empty() {
        return Err("Empty argv".into());
    }

    let program = &spawn_msg.argv[0];
    let args = &spawn_msg.argv[1..];

    // Validate command is allowed
    // Security: If allowed_commands is empty, deny all commands (secure by default)
    // If allowed_commands is not empty, only allow commands in the list
    if config.allowed_commands.is_empty() {
        return Err("Command execution disabled: no commands are allowed"
            .to_string()
            .into());
    }

    if !is_command_allowed(program, &config.allowed_commands) {
        return Err(format!("Command '{}' is not allowed", program).into());
    }

    // Build command
    let mut cmd = Command::new(program);
    cmd.args(args);
    cmd.stdin(Stdio::piped());
    cmd.stdout(Stdio::piped());
    cmd.stderr(Stdio::piped());

    // Set environment variables
    for (key, value) in &spawn_msg.env {
        cmd.env(key, value);
    }

    // Set working directory
    if let Some(cwd) = &spawn_msg.cwd {
        cmd.current_dir(cwd);
    }

    // Spawn the process
    let mut child = cmd.spawn()?;
    info!("Spawned process: {} {:?}", program, args);

    // Get handles to stdin/stdout/stderr
    let mut child_stdin = Some(child.stdin.take().unwrap());
    let mut child_stdout = child.stdout.take().unwrap();
    let mut child_stderr = child.stderr.take().unwrap();

    let mut stdout_buffer = vec![0u8; 8192];
    let mut stderr_buffer = vec![0u8; 8192];

    // Main processing loop - handle everything in one place
    loop {
        tokio::select! {
            // Handle incoming WebSocket messages
            msg_result = ws_receiver.next() => {
                if let Some(msg_result) = msg_result {
                    match msg_result {
                        Ok(ws_msg) => {
                            match Message::from_ws_message(ws_msg) {
                                Ok(Message::Data(DataMessage::Stdin(data))) => {
                                    debug!("Received stdin data: {} bytes", data.len());
                                    if let Some(ref mut stdin) = child_stdin {
                                        if let Err(e) = stdin.write_all(&data).await {
                                            error!("Failed to write to stdin: {}", e);
                                            break;
                                        }
                                    }
                                }
                                Ok(Message::Control(ControlMessage::StdinEof)) => {
                                    debug!("Received stdin EOF - closing child stdin");
                                    child_stdin = None;
                                }
                                Ok(Message::Control(ControlMessage::Terminate(term_msg))) => {
                                    info!("Received terminate request: {}", term_msg.signal);
                                    match term_msg.signal.as_str() {
                                        "TERM" => {
                                            use nix::sys::signal::{self, Signal};
                                            use nix::unistd::Pid;
                                            if let Some(id) = child.id() {
                                                let pid = Pid::from_raw(id as i32);
                                                let _ = signal::kill(pid, Signal::SIGTERM);
                                            }
                                        }
                                        "KILL" => {
                                            use nix::sys::signal::{self, Signal};
                                            use nix::unistd::Pid;
                                            if let Some(id) = child.id() {
                                                let pid = Pid::from_raw(id as i32);
                                                let _ = signal::kill(pid, Signal::SIGKILL);
                                            }
                                        }
                                        "INT" => {
                                            use nix::sys::signal::{self, Signal};
                                            use nix::unistd::Pid;
                                            if let Some(id) = child.id() {
                                                let pid = Pid::from_raw(id as i32);
                                                let _ = signal::kill(pid, Signal::SIGINT);
                                            }
                                        }
                                        _ => {
                                            warn!("Unknown signal: {}", term_msg.signal);
                                        }
                                    }
                                }
                                Ok(msg) => {
                                    debug!("Ignoring message during spawn: {:?}", msg);
                                }
                                Err(e) => {
                                    warn!("Failed to parse message during spawn: {}", e);
                                }
                            }
                        }
                        Err(e) => {
                            error!("WebSocket error during spawn: {}", e);
                            break;
                        }
                    }
                } else {
                    // WebSocket closed
                    break;
                }
            }

            // Read from stdout
            stdout_result = child_stdout.read(&mut stdout_buffer) => {
                match stdout_result {
                    Ok(0) => {
                        debug!("Stdout EOF reached");
                        // Continue - process might still be running and stderr might have data
                    }
                    Ok(n) => {
                        debug!("Read {} bytes from stdout", n);
                        let data_msg = DataMessage::Stdout(Bytes::copy_from_slice(&stdout_buffer[..n]));
                        if let Err(e) = ws_sender.send(data_msg.to_ws_message()).await {
                            error!("Failed to send stdout data: {}", e);
                            break;
                        }
                    }
                    Err(e) => {
                        error!("Failed to read stdout: {}", e);
                        break;
                    }
                }
            }

            // Read from stderr
            stderr_result = child_stderr.read(&mut stderr_buffer) => {
                match stderr_result {
                    Ok(0) => {
                        debug!("Stderr EOF reached");
                        // Continue - process might still be running and stdout might have data
                    }
                    Ok(n) => {
                        debug!("Read {} bytes from stderr", n);
                        let data_msg = DataMessage::Stderr(Bytes::copy_from_slice(&stderr_buffer[..n]));
                        if let Err(e) = ws_sender.send(data_msg.to_ws_message()).await {
                            error!("Failed to send stderr data: {}", e);
                            break;
                        }
                    }
                    Err(e) => {
                        error!("Failed to read stderr: {}", e);
                        break;
                    }
                }
            }

            // Wait for process to complete
            exit_result = child.wait() => {
                match exit_result {
                    Ok(status) => {
                        info!("Process exited with status: {}", status);
                        let exit_msg = if let Some(code) = status.code() {
                            ControlMessage::Exit(ExitMessage::Exited { code })
                        } else {
                            // Process was terminated by signal
                            ControlMessage::Exit(ExitMessage::Signaled {
                                signal: "TERM".to_string()
                            })
                        };

                        if let Err(e) = ws_sender.send(exit_msg.to_ws_message()?).await {
                            error!("Failed to send exit message: {}", e);
                        }
                        break;
                    }
                    Err(e) => {
                        error!("Failed to wait for process: {}", e);
                        let error_msg = ControlMessage::Error(ErrorMessage {
                            r#where: "worker".to_string(),
                            stage: "io".to_string(),
                            message: e.to_string(),
                            retryable: false,
                        });
                        ws_sender.send(error_msg.to_ws_message()?).await?;
                        break;
                    }
                }
            }
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;
    use url::Url;

    #[test]
    fn test_worker_config_default() {
        let config = WorkerConfig::default();
        assert_eq!(config.broker_url, "ws://localhost:8080/ws/worker");
        assert_eq!(config.token, ""); // No default token for security
        assert_eq!(config.job_category, "compute");
        assert_eq!(config.agent, "rendez-vous-exec-worker/0.1.0");
        assert!(config.allowed_commands.is_empty()); // No default commands for security
    }

    #[test]
    fn test_worker_config_custom() {
        let config = WorkerConfig {
            broker_url: "wss://example.com/ws/worker".to_string(),
            token: "custom_token".to_string(),
            job_category: "gpu".to_string(),
            agent: "custom-worker/2.0".to_string(),
            allowed_commands: vec![],
        };

        assert_eq!(config.broker_url, "wss://example.com/ws/worker");
        assert_eq!(config.token, "custom_token");
        assert_eq!(config.job_category, "gpu");
        assert_eq!(config.agent, "custom-worker/2.0");
    }

    #[test]
    fn test_url_construction_with_query_params() {
        let config = WorkerConfig {
            broker_url: "ws://localhost:8080/ws/worker".to_string(),
            job_category: "test-category".to_string(),
            ..Default::default()
        };

        // Simulate URL construction logic from connect_and_handle
        let mut url = Url::parse(&config.broker_url).unwrap();
        url.query_pairs_mut()
            .append_pair("job_category", &config.job_category)
            .append_pair("version", "0");

        assert_eq!(
            url.as_str(),
            "ws://localhost:8080/ws/worker?job_category=test-category&version=0"
        );
    }

    #[test]
    fn test_url_with_special_characters() {
        let config = WorkerConfig {
            broker_url: "ws://localhost:8080/ws/worker".to_string(),
            job_category: "data-processing & analysis".to_string(),
            ..Default::default()
        };

        let mut url = Url::parse(&config.broker_url).unwrap();
        url.query_pairs_mut()
            .append_pair("job_category", &config.job_category)
            .append_pair("version", "0");

        // URL encoding should handle special characters
        assert!(url.as_str().contains("data-processing"));
        assert!(url.query().unwrap().contains("version=0"));
    }

    #[test]
    fn test_spawn_message_validation() {
        // Test empty argv
        let spawn_msg = SpawnMessage {
            argv: vec![],
            env: HashMap::new(),
            cwd: None,
            stdin: "stream".to_string(),
            stdout_mode: "stream".to_string(),
            stderr_mode: "stream".to_string(),
            time_limit_ms: 0,
            max_output_bytes: 0,
        };

        // This would be caught in handle_spawn_request
        assert!(spawn_msg.argv.is_empty());

        // Test valid argv
        let spawn_msg = SpawnMessage {
            argv: vec!["echo".to_string(), "hello".to_string()],
            env: HashMap::new(),
            cwd: None,
            stdin: "stream".to_string(),
            stdout_mode: "stream".to_string(),
            stderr_mode: "stream".to_string(),
            time_limit_ms: 0,
            max_output_bytes: 0,
        };

        assert!(!spawn_msg.argv.is_empty());
        assert_eq!(spawn_msg.argv[0], "echo");
        assert_eq!(spawn_msg.argv[1], "hello");
    }

    #[test]
    fn test_spawn_message_environment() {
        let mut env = HashMap::new();
        env.insert("PATH".to_string(), "/usr/bin:/bin".to_string());
        env.insert("USER".to_string(), "testuser".to_string());

        let spawn_msg = SpawnMessage {
            argv: vec!["env".to_string()],
            env: env.clone(),
            cwd: Some("/tmp".to_string()),
            stdin: "none".to_string(),
            stdout_mode: "stream".to_string(),
            stderr_mode: "stream".to_string(),
            time_limit_ms: 5000,
            max_output_bytes: 1024,
        };

        assert_eq!(
            spawn_msg.env.get("PATH"),
            Some(&"/usr/bin:/bin".to_string())
        );
        assert_eq!(spawn_msg.env.get("USER"), Some(&"testuser".to_string()));
        assert_eq!(spawn_msg.cwd, Some("/tmp".to_string()));
        assert_eq!(spawn_msg.time_limit_ms, 5000);
        assert_eq!(spawn_msg.max_output_bytes, 1024);
    }

    #[test]
    fn test_signal_mapping() {
        // Test that signal strings would map correctly
        let signals = vec!["TERM", "KILL", "INT", "UNKNOWN"];

        for signal in signals {
            match signal {
                "TERM" | "KILL" | "INT" => {
                    // These are handled in the worker
                    assert!(["TERM", "KILL", "INT"].contains(&signal));
                }
                _ => {
                    // Unknown signals would be handled with a warning
                    assert_eq!(signal, "UNKNOWN");
                }
            }
        }
    }

    #[tokio::test]
    async fn test_hello_message_creation() {
        let config = WorkerConfig {
            job_category: "test".to_string(),
            agent: "test-worker/1.0".to_string(),
            ..Default::default()
        };

        let hello_msg = HelloMessage {
            role: Role::Worker,
            proto: 0,
            job_category: config.job_category.clone(),
            agent: config.agent.clone(),
        };

        assert_eq!(hello_msg.role, Role::Worker);
        assert_eq!(hello_msg.proto, 0);
        assert_eq!(hello_msg.job_category, "test");
        assert_eq!(hello_msg.agent, "test-worker/1.0");
    }

    #[test]
    fn test_worker_config_clone() {
        let config = WorkerConfig {
            broker_url: "ws://test.com".to_string(),
            token: "test_token".to_string(),
            job_category: "test".to_string(),
            agent: "test/1.0".to_string(),
            allowed_commands: vec![],
        };

        let cloned = config.clone();
        assert_eq!(config.broker_url, cloned.broker_url);
        assert_eq!(config.token, cloned.token);
        assert_eq!(config.job_category, cloned.job_category);
        assert_eq!(config.agent, cloned.agent);
    }

    #[test]
    fn test_is_command_allowed_exact_match() {
        let allowed_commands = vec![
            "echo".to_string(),
            "/usr/bin/ls".to_string(),
            "/bin/cat".to_string(),
        ];

        // Test exact matches
        assert!(is_command_allowed("echo", &allowed_commands));
        assert!(is_command_allowed("/usr/bin/ls", &allowed_commands));
        assert!(is_command_allowed("/bin/cat", &allowed_commands));

        // Test non-matches
        assert!(!is_command_allowed("rm", &allowed_commands));
        assert!(!is_command_allowed("/usr/bin/rm", &allowed_commands));
        assert!(!is_command_allowed("echo2", &allowed_commands));
    }

    #[test]
    fn test_is_command_allowed_no_wildcard_support() {
        let allowed_commands = vec![
            "/usr/bin/ls".to_string(),
            "/opt/app/myapp".to_string(),
            "python3".to_string(),
        ];

        // Test exact matches
        assert!(is_command_allowed("/usr/bin/ls", &allowed_commands));
        assert!(is_command_allowed("/opt/app/myapp", &allowed_commands));
        assert!(is_command_allowed("python3", &allowed_commands));

        // Test non-matches (including what would be wildcard matches)
        assert!(!is_command_allowed("/usr/bin/cat", &allowed_commands));
        assert!(!is_command_allowed("/opt/app/other", &allowed_commands));
        assert!(!is_command_allowed("python3.11", &allowed_commands));
        assert!(!is_command_allowed("/bin/ls", &allowed_commands));
        assert!(!is_command_allowed("ruby", &allowed_commands));
    }

    #[test]
    fn test_is_command_allowed_exact_paths_only() {
        let allowed_commands = vec!["/usr/bin/safe".to_string(), "/opt/app/myapp".to_string()];

        // Test that path traversal attempts are blocked (no exact match)
        assert!(!is_command_allowed("../../../bin/sh", &allowed_commands));
        assert!(!is_command_allowed(
            "/usr/bin/../../../bin/sh",
            &allowed_commands
        ));
        assert!(!is_command_allowed(
            "/opt/app/../../../etc/passwd",
            &allowed_commands
        ));

        // Test that only exact matches work
        assert!(is_command_allowed("/usr/bin/safe", &allowed_commands));
        assert!(is_command_allowed("/opt/app/myapp", &allowed_commands));

        // Test that even similar paths don't match
        assert!(!is_command_allowed("/opt/app/other", &allowed_commands));
    }

    #[test]
    fn test_is_command_allowed_empty_list() {
        let allowed_commands: Vec<String> = vec![];

        // Empty list should deny everything
        assert!(!is_command_allowed("echo", &allowed_commands));
        assert!(!is_command_allowed("/usr/bin/ls", &allowed_commands));
        assert!(!is_command_allowed("safe_command", &allowed_commands));
    }

    #[test]
    fn test_is_command_allowed_edge_cases() {
        let allowed_commands = vec![
            "".to_string(),     // Edge case: empty string
            "echo".to_string(), // Normal command
        ];

        // Test edge cases
        assert!(is_command_allowed("", &allowed_commands)); // Empty command matches empty string
        assert!(is_command_allowed("echo", &allowed_commands)); // Normal exact match

        // Test non-matches - no wildcards supported
        assert!(!is_command_allowed("anything", &allowed_commands));
        assert!(!is_command_allowed("echo2", &allowed_commands));
        assert!(!is_command_allowed("other", &allowed_commands));
    }

    #[test]
    fn test_is_command_allowed_case_sensitivity() {
        let allowed_commands = vec!["Echo".to_string(), "/usr/bin/LS".to_string()];

        // Test case sensitivity (should be case-sensitive)
        assert!(is_command_allowed("Echo", &allowed_commands));
        assert!(!is_command_allowed("echo", &allowed_commands));
        assert!(is_command_allowed("/usr/bin/LS", &allowed_commands));
        assert!(!is_command_allowed("/usr/bin/ls", &allowed_commands));
    }
}
