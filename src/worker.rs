use crate::protocol::{
    ControlMessage, DataMessage, ErrorMessage, ExitMessage, HelloMessage, Message, Role,
    SpawnMessage,
};
use crate::utils::generate_websocket_key;
use anyhow::{bail, Context, Result};
use bytes::Bytes;
use futures_util::{SinkExt, StreamExt};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::process::Stdio;
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    process::Command,
    time::Duration,
};
use tokio_tungstenite::{connect_async, tungstenite::Message as WsMessage};
use tracing::{debug, error, info, warn};
use url::Url;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CommandConfig {
    pub command: String,
    #[serde(default = "default_allow_args")]
    pub allow_args: bool,
    #[serde(default)]
    pub allowed_args: Option<Vec<String>>,
    #[serde(default)]
    pub max_args: Option<usize>,
}

impl CommandConfig {
    pub fn new(command: String) -> Self {
        Self {
            command,
            allow_args: true,
            allowed_args: None,
            max_args: None,
        }
    }

    #[cfg(test)]
    pub fn no_args(command: String) -> Self {
        Self {
            command,
            allow_args: false,
            allowed_args: None,
            max_args: None,
        }
    }
}

fn default_allow_args() -> bool {
    true
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct ExecConfig {
    #[serde(default)]
    pub allowed_commands: Vec<CommandConfig>,
    #[serde(default)]
    pub default_env: HashMap<String, String>,
    #[serde(default)]
    pub working_directory: Option<String>,
    #[serde(default)]
    pub allow_client_env: bool,
    #[serde(default)]
    pub allow_client_cwd: bool,
}

#[derive(Debug, Clone)]
pub struct WorkerConfig {
    pub broker_url: String,
    pub token: String,
    pub job_category: String,
    pub agent: String,
    pub exec: ExecConfig,
    // Backward compatibility - will be deprecated
    #[deprecated(note = "Use exec.allowed_commands instead")]
    pub allowed_commands: Vec<String>,
}

impl Default for WorkerConfig {
    fn default() -> Self {
        Self {
            broker_url: "ws://localhost:8080/ws/worker".to_string(),
            token: String::new(),
            job_category: "compute".to_string(),
            agent: "rendez-vous-exec-worker/0.1.0".to_string(),
            exec: ExecConfig::default(),
            #[allow(deprecated)]
            allowed_commands: Vec::new(),
        }
    }
}

impl WorkerConfig {
    /// Get effective command configurations, merging new and legacy config
    pub fn get_effective_commands(&self) -> Vec<CommandConfig> {
        if !self.exec.allowed_commands.is_empty() {
            // Use new configuration
            self.exec.allowed_commands.clone()
        } else if !{
            #[allow(deprecated)]
            self.allowed_commands.is_empty()
        } {
            // Use legacy configuration for backward compatibility
            #[allow(deprecated)]
            self.allowed_commands
                .iter()
                .map(|cmd| CommandConfig::new(cmd.clone()))
                .collect()
        } else {
            // No commands allowed
            Vec::new()
        }
    }
}

pub async fn run_worker(config: WorkerConfig) -> Result<()> {
    // Validate token is configured
    if config.token.is_empty() {
        bail!("No worker token configured. Please set a token in your config file or via RENDEZ_VOUS_WORKER_TOKEN environment variable.");
    }

    info!("Starting worker for category: {}", config.job_category);

    let effective_commands = config.get_effective_commands();
    if effective_commands.is_empty() {
        warn!("Worker has no commands configured - all execution will be denied for security");
    } else {
        info!("Worker allows {} commands:", effective_commands.len());
        for cmd_config in &effective_commands {
            if cmd_config.allow_args {
                if let Some(ref allowed_args) = cmd_config.allowed_args {
                    info!(
                        "  {} (args: specific whitelist: {:?})",
                        cmd_config.command, allowed_args
                    );
                } else if let Some(max_args) = cmd_config.max_args {
                    info!("  {} (args: max {})", cmd_config.command, max_args);
                } else {
                    info!("  {} (args: unrestricted)", cmd_config.command);
                }
            } else {
                info!("  {} (no args allowed)", cmd_config.command);
            }
        }
    }

    // Log execution environment settings
    if !config.exec.default_env.is_empty() {
        info!(
            "Worker sets {} environment variables",
            config.exec.default_env.len()
        );
    }
    if let Some(ref cwd) = config.exec.working_directory {
        info!("Worker uses fixed working directory: {}", cwd);
    }
    if !config.exec.allow_client_env {
        info!("Client environment variables are blocked");
    }
    if !config.exec.allow_client_cwd {
        info!("Client working directory changes are blocked");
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
        .header("Sec-WebSocket-Key", generate_websocket_key())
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

/// Check if a command is allowed based on CommandConfig
fn find_command_config<'a>(
    command: &str,
    allowed_commands: &'a [CommandConfig],
) -> Option<&'a CommandConfig> {
    allowed_commands
        .iter()
        .find(|cmd_config| cmd_config.command == command)
}

/// Validate command and arguments according to security policy
fn validate_command_execution(
    command: &str,
    args: &[String],
    command_configs: &[CommandConfig],
) -> Result<(), String> {
    // Find command configuration
    let cmd_config = find_command_config(command, command_configs)
        .ok_or_else(|| format!("Command '{}' is not allowed", command))?;

    // Check if arguments are allowed
    if !cmd_config.allow_args && !args.is_empty() {
        return Err(format!(
            "Command '{}' does not allow arguments, but {} were provided",
            command,
            args.len()
        ));
    }

    // Check argument count limit
    if let Some(max_args) = cmd_config.max_args {
        if args.len() > max_args {
            return Err(format!(
                "Command '{}' allows maximum {} arguments, but {} were provided",
                command,
                max_args,
                args.len()
            ));
        }
    }

    // Check argument whitelist
    if let Some(ref allowed_args) = cmd_config.allowed_args {
        for arg in args {
            if !allowed_args.contains(arg) {
                return Err(format!(
                    "Argument '{}' is not allowed for command '{}'",
                    arg, command
                ));
            }
        }
    }

    Ok(())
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

    // Get effective command configurations
    let effective_commands = config.get_effective_commands();

    // Validate command is allowed (secure by default)
    if effective_commands.is_empty() {
        return Err("Command execution disabled: no commands are configured".into());
    }

    // Validate command and arguments using new security policy
    if let Err(error) = validate_command_execution(program, args, &effective_commands) {
        return Err(error.into());
    }

    // Build command
    let mut cmd = Command::new(program);
    cmd.args(args);
    cmd.stdin(Stdio::piped());
    cmd.stdout(Stdio::piped());
    cmd.stderr(Stdio::piped());

    // Set environment variables (worker-controlled security)
    // 1. Start with worker's default environment
    for (key, value) in &config.exec.default_env {
        cmd.env(key, value);
    }

    // 2. Optionally allow client environment variables
    if config.exec.allow_client_env {
        for (key, value) in &spawn_msg.env {
            cmd.env(key, value);
        }
    } else if !spawn_msg.env.is_empty() {
        debug!(
            "Ignoring {} client environment variables (not allowed)",
            spawn_msg.env.len()
        );
    }

    // Set working directory (worker-controlled security)
    if let Some(ref worker_cwd) = config.exec.working_directory {
        // Worker has configured a fixed working directory
        cmd.current_dir(worker_cwd);
    } else if config.exec.allow_client_cwd {
        // Worker allows client to set working directory
        if let Some(cwd) = &spawn_msg.cwd {
            cmd.current_dir(cwd);
        }
    } else if spawn_msg.cwd.is_some() {
        debug!("Ignoring client working directory request (not allowed)");
    }

    // Spawn the process
    let mut child = cmd.spawn()?;
    info!("Spawned process: {} {:?}", program, args);

    // Get handles to stdin/stdout/stderr
    let child_stdin = child
        .stdin
        .take()
        .context("Failed to get stdin handle from child process")?;
    let child_stdout = child
        .stdout
        .take()
        .context("Failed to get stdout handle from child process")?;
    let child_stderr = child
        .stderr
        .take()
        .context("Failed to get stderr handle from child process")?;

    let mut child_stdin = Some(child_stdin);

    // Create buffered readers for line-by-line reading
    let mut stdout_reader = BufReader::new(child_stdout);
    let mut stderr_reader = BufReader::new(child_stderr);
    let mut stdout_line = String::new();
    let mut stderr_line = String::new();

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
                                        // Immediately flush stdin to ensure data reaches the child process
                                        if let Err(e) = stdin.flush().await {
                                            error!("Failed to flush stdin: {}", e);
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

            // Read from stdout line by line
            stdout_result = stdout_reader.read_line(&mut stdout_line) => {
                match stdout_result {
                    Ok(0) => {
                        debug!("Stdout EOF reached");
                        // Continue - process might still be running and stderr might have data
                    }
                    Ok(_) => {
                        if !stdout_line.is_empty() {
                            debug!("Read stdout line: {:?}", stdout_line.trim_end());
                            let data_msg = DataMessage::Stdout(Bytes::from(stdout_line.clone()));
                            if let Err(e) = ws_sender.send(data_msg.to_ws_message()).await {
                                error!("Failed to send stdout data: {}", e);
                                break;
                            }
                            stdout_line.clear();
                        }
                    }
                    Err(e) => {
                        error!("Failed to read stdout: {}", e);
                        break;
                    }
                }
            }

            // Read from stderr line by line
            stderr_result = stderr_reader.read_line(&mut stderr_line) => {
                match stderr_result {
                    Ok(0) => {
                        debug!("Stderr EOF reached");
                        // Continue - process might still be running and stdout might have data
                    }
                    Ok(_) => {
                        if !stderr_line.is_empty() {
                            debug!("Read stderr line: {:?}", stderr_line.trim_end());
                            let data_msg = DataMessage::Stderr(Bytes::from(stderr_line.clone()));
                            if let Err(e) = ws_sender.send(data_msg.to_ws_message()).await {
                                error!("Failed to send stderr data: {}", e);
                                break;
                            }
                            stderr_line.clear();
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

    // If we're exiting the loop, it means either:
    // 1. The process completed normally (good)
    // 2. The WebSocket closed unexpectedly (need to kill process)
    // 3. There was an I/O error

    // Check if the child process is still running and kill it
    if let Ok(None) = child.try_wait() {
        warn!("WebSocket connection closed while process still running, terminating process");

        // First try SIGTERM
        if let Err(e) = child.kill().await {
            error!("Failed to kill child process: {}", e);
        } else {
            info!("Child process terminated due to connection close");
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
        assert!(config.exec.allowed_commands.is_empty()); // No default commands for security
    }

    #[test]
    fn test_worker_config_custom() {
        let config = WorkerConfig {
            broker_url: "wss://example.com/ws/worker".to_string(),
            token: "custom_token".to_string(),
            job_category: "gpu".to_string(),
            agent: "custom-worker/2.0".to_string(),
            exec: ExecConfig::default(),
            #[allow(deprecated)]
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
            exec: ExecConfig::default(),
            #[allow(deprecated)]
            allowed_commands: vec![],
        };

        let cloned = config.clone();
        assert_eq!(config.broker_url, cloned.broker_url);
        assert_eq!(config.token, cloned.token);
        assert_eq!(config.job_category, cloned.job_category);
        assert_eq!(config.agent, cloned.agent);
    }

    #[test]
    fn test_validate_command_execution_exact_match() {
        let command_configs = vec![
            CommandConfig::new("echo".to_string()),
            CommandConfig::new("/usr/bin/ls".to_string()),
            CommandConfig::new("/bin/cat".to_string()),
        ];

        // Test exact matches with arguments (should pass)
        assert!(
            validate_command_execution("echo", &["hello".to_string()], &command_configs).is_ok()
        );
        assert!(
            validate_command_execution("/usr/bin/ls", &["-l".to_string()], &command_configs)
                .is_ok()
        );
        assert!(validate_command_execution(
            "/bin/cat",
            &["file.txt".to_string()],
            &command_configs
        )
        .is_ok());

        // Test non-matches
        assert!(validate_command_execution("rm", &[], &command_configs).is_err());
        assert!(validate_command_execution("/usr/bin/rm", &[], &command_configs).is_err());
        assert!(validate_command_execution("echo2", &[], &command_configs).is_err());
    }

    #[test]
    fn test_command_config_no_args() {
        let command_configs = vec![
            CommandConfig::no_args("/usr/bin/ls".to_string()),
            CommandConfig::no_args("/opt/app/myapp".to_string()),
        ];

        // Test commands without arguments (should pass)
        assert!(validate_command_execution("/usr/bin/ls", &[], &command_configs).is_ok());
        assert!(validate_command_execution("/opt/app/myapp", &[], &command_configs).is_ok());

        // Test commands with arguments (should fail)
        assert!(
            validate_command_execution("/usr/bin/ls", &["-l".to_string()], &command_configs)
                .is_err()
        );
        assert!(validate_command_execution(
            "/opt/app/myapp",
            &["arg".to_string()],
            &command_configs
        )
        .is_err());

        // Test non-matches
        assert!(validate_command_execution("/usr/bin/cat", &[], &command_configs).is_err());
        assert!(validate_command_execution("ruby", &[], &command_configs).is_err());
    }

    #[test]
    fn test_command_config_argument_whitelist() {
        let mut cmd_config = CommandConfig::new("/usr/bin/python3".to_string());
        cmd_config.allowed_args = Some(vec!["script.py".to_string(), "-v".to_string()]);
        let command_configs = vec![cmd_config];

        // Test allowed arguments
        assert!(validate_command_execution(
            "/usr/bin/python3",
            &["script.py".to_string()],
            &command_configs
        )
        .is_ok());
        assert!(validate_command_execution(
            "/usr/bin/python3",
            &["-v".to_string()],
            &command_configs
        )
        .is_ok());
        assert!(validate_command_execution(
            "/usr/bin/python3",
            &["script.py".to_string(), "-v".to_string()],
            &command_configs
        )
        .is_ok());

        // Test disallowed arguments
        assert!(validate_command_execution(
            "/usr/bin/python3",
            &["other.py".to_string()],
            &command_configs
        )
        .is_err());
        assert!(validate_command_execution(
            "/usr/bin/python3",
            &["-x".to_string()],
            &command_configs
        )
        .is_err());

        // Test path traversal attempts are blocked (no exact match)
        assert!(validate_command_execution("../../../bin/sh", &[], &command_configs).is_err());
        assert!(
            validate_command_execution("/usr/bin/../../../bin/sh", &[], &command_configs).is_err()
        );
    }

    #[test]
    fn test_command_config_empty_list() {
        let command_configs: Vec<CommandConfig> = vec![];

        // Empty list should deny everything
        assert!(validate_command_execution("echo", &[], &command_configs).is_err());
        assert!(validate_command_execution("/usr/bin/ls", &[], &command_configs).is_err());
        assert!(validate_command_execution("safe_command", &[], &command_configs).is_err());
    }

    #[test]
    fn test_command_config_max_args() {
        let mut cmd_config = CommandConfig::new("test_cmd".to_string());
        cmd_config.max_args = Some(2);
        let command_configs = vec![cmd_config];

        // Test within limit
        assert!(validate_command_execution("test_cmd", &[], &command_configs).is_ok());
        assert!(
            validate_command_execution("test_cmd", &["arg1".to_string()], &command_configs).is_ok()
        );
        assert!(validate_command_execution(
            "test_cmd",
            &["arg1".to_string(), "arg2".to_string()],
            &command_configs
        )
        .is_ok());

        // Test exceeding limit
        assert!(validate_command_execution(
            "test_cmd",
            &["arg1".to_string(), "arg2".to_string(), "arg3".to_string()],
            &command_configs
        )
        .is_err());
    }

    #[test]
    fn test_command_config_case_sensitivity() {
        let command_configs = vec![
            CommandConfig::new("Echo".to_string()),
            CommandConfig::new("/usr/bin/LS".to_string()),
        ];

        // Test case sensitivity (should be case-sensitive)
        assert!(validate_command_execution("Echo", &[], &command_configs).is_ok());
        assert!(validate_command_execution("echo", &[], &command_configs).is_err());
        assert!(validate_command_execution("/usr/bin/LS", &[], &command_configs).is_ok());
        assert!(validate_command_execution("/usr/bin/ls", &[], &command_configs).is_err());
    }
}
