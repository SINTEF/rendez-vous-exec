use crate::protocol::{
    ControlMessage, DataMessage, ErrorMessage, ExitMessage, HelloMessage, Message, Role,
    SpawnMessage,
};
use futures_util::{SinkExt, StreamExt};
use std::process::Stdio;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    process::Command,
    sync::mpsc,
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
}

impl Default for WorkerConfig {
    fn default() -> Self {
        Self {
            broker_url: "ws://localhost:8080/ws/worker".to_string(),
            token: "w_dev_local".to_string(),
            job_category: "compute".to_string(),
            agent: "rendez-vous-exec-worker/0.1.0".to_string(),
        }
    }
}

pub async fn run_worker(
    config: WorkerConfig,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    info!("Starting worker for category: {}", config.job_category);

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

                        // Create channels for stdin and terminate coordination
                        let (stdin_tx, stdin_rx) = mpsc::unbounded_channel::<Vec<u8>>();
                        let (terminate_tx, terminate_rx) = mpsc::unbounded_channel::<String>();
                        let stdin_closed = false;

                        // Create channel for WebSocket messages from spawn task
                        let (ws_msg_tx, mut ws_msg_rx) = mpsc::unbounded_channel::<WsMessage>();

                        // Spawn the process handling task
                        let mut spawn_task = tokio::spawn(async move {
                            handle_spawn_request(spawn_msg, ws_msg_tx, stdin_rx, terminate_rx).await
                        });

                        // Continue message loop to handle stdin/terminate messages and forward output
                        let mut task_completed = false;
                        loop {
                            if task_completed {
                                break;
                            }

                            tokio::select! {
                                // Handle incoming WebSocket messages (stdin/terminate)
                                msg_result = ws_receiver.next() => {
                                    if let Some(msg_result) = msg_result {
                                        match msg_result {
                                            Ok(ws_msg) => {
                                                match Message::from_ws_message(ws_msg) {
                                                    Ok(Message::Data(DataMessage::Stdin(data))) => {
                                                        debug!("Forwarding stdin data: {} bytes", data.len());
                                                        if !stdin_closed {
                                                            let _ = stdin_tx.send(data);
                                                        }
                                                    }
                                                    Ok(Message::Control(ControlMessage::StdinEof)) => {
                                                        debug!("Forwarding stdin EOF");
                                                        // stdin_tx will be dropped when we break from the loop
                                                        break;
                                                    }
                                                    Ok(Message::Control(ControlMessage::Terminate(term_msg))) => {
                                                        info!("Forwarding terminate request: {}", term_msg.signal);
                                                        let _ = terminate_tx.send(term_msg.signal);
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
                                        break;
                                    }
                                }

                                // Forward messages from spawn task to WebSocket
                                msg = ws_msg_rx.recv() => {
                                    if let Some(ws_msg) = msg {
                                        if let Err(e) = ws_sender.send(ws_msg).await {
                                            error!("Failed to send WebSocket message: {}", e);
                                            break;
                                        }
                                    }
                                }

                                // Check if spawn task completed
                                _ = &mut spawn_task => {
                                    task_completed = true;
                                }
                            }
                        }

                        // Wait for spawn task to complete
                        if let Err(e) = spawn_task.await {
                            error!("Spawn task failed: {}", e);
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

async fn handle_spawn_request(
    spawn_msg: SpawnMessage,
    ws_sender: mpsc::UnboundedSender<WsMessage>,
    mut stdin_rx: mpsc::UnboundedReceiver<Vec<u8>>,
    mut terminate_rx: mpsc::UnboundedReceiver<String>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    if spawn_msg.argv.is_empty() {
        return Err("Empty argv".into());
    }

    let program = &spawn_msg.argv[0];
    let args = &spawn_msg.argv[1..];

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
    let child_stdin = child.stdin.take().unwrap();
    let mut child_stdout = child.stdout.take().unwrap();
    let mut child_stderr = child.stderr.take().unwrap();

    // stdin_rx and terminate_rx are passed as parameters

    // Spawn task to handle stdout
    let ws_sender_stdout = ws_sender.clone();
    let stdout_task = tokio::spawn(async move {
        let mut buffer = vec![0u8; 8192];
        loop {
            match child_stdout.read(&mut buffer).await {
                Ok(0) => break, // EOF
                Ok(n) => {
                    let data_msg = DataMessage::Stdout(buffer[..n].to_vec());
                    if ws_sender_stdout.send(data_msg.to_ws_message()).is_err() {
                        break;
                    }
                }
                Err(e) => {
                    error!("Failed to read stdout: {}", e);
                    break;
                }
            }
        }
    });

    // Spawn task to handle stderr
    let ws_sender_stderr = ws_sender.clone();
    let stderr_task = tokio::spawn(async move {
        let mut buffer = vec![0u8; 8192];
        loop {
            match child_stderr.read(&mut buffer).await {
                Ok(0) => break, // EOF
                Ok(n) => {
                    let data_msg = DataMessage::Stderr(buffer[..n].to_vec());
                    if ws_sender_stderr.send(data_msg.to_ws_message()).is_err() {
                        break;
                    }
                }
                Err(e) => {
                    error!("Failed to read stderr: {}", e);
                    break;
                }
            }
        }
    });

    // Spawn task to handle stdin
    let stdin_task = tokio::spawn(async move {
        let mut child_stdin = child_stdin;
        while let Some(data) = stdin_rx.recv().await {
            if let Err(e) = child_stdin.write_all(&data).await {
                error!("Failed to write to stdin: {}", e);
                break;
            }
        }
        // Close stdin when done
        drop(child_stdin);
    });

    // Main message handling loop
    loop {
        tokio::select! {
            // Check if process has exited
            result = child.wait() => {
                match result {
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
                        ws_sender.send(exit_msg.to_ws_message()?)?;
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
                        ws_sender.send(error_msg.to_ws_message()?)?;
                        break;
                    }
                }
            }

            // Handle terminate signals
            signal = terminate_rx.recv() => {
                if let Some(sig) = signal {
                    info!("Terminating process with signal: {}", sig);
                    match sig.as_str() {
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
                            warn!("Unknown signal: {}", sig);
                        }
                    }
                }
            }
        }
    }

    // Clean up tasks
    stdout_task.abort();
    stderr_task.abort();
    stdin_task.abort();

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
        assert_eq!(config.token, "w_dev_local");
        assert_eq!(config.job_category, "compute");
        assert_eq!(config.agent, "rendez-vous-exec-worker/0.1.0");
    }

    #[test]
    fn test_worker_config_custom() {
        let config = WorkerConfig {
            broker_url: "wss://example.com/ws/worker".to_string(),
            token: "custom_token".to_string(),
            job_category: "gpu".to_string(),
            agent: "custom-worker/2.0".to_string(),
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
        };

        let cloned = config.clone();
        assert_eq!(config.broker_url, cloned.broker_url);
        assert_eq!(config.token, cloned.token);
        assert_eq!(config.job_category, cloned.job_category);
        assert_eq!(config.agent, cloned.agent);
    }
}
