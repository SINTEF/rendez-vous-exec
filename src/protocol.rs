use bytes::Bytes;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

/// Message type identifier (first byte of WebSocket message)
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MessageType {
    Hello = b'H' as isize,      // Hello/ack (control)
    Spawn = b'S' as isize,      // Spawn request (control)
    Terminate = b'T' as isize,  // Terminate request (control)
    Exit = b'X' as isize,       // Exit status (control)
    Error = b'E' as isize,      // Error (control)
    StdinData = b'I' as isize,  // stdin chunk (data)
    StdinEof = b'i' as isize,   // stdin EOF (control)
    StdoutData = b'O' as isize, // stdout chunk (data)
    StderrData = b'R' as isize, // stderr chunk (data)
    Ping = b'P' as isize,       // Ping/heartbeat (control)
}

impl MessageType {
    pub fn from_byte(byte: u8) -> Option<Self> {
        match byte {
            b'H' => Some(Self::Hello),
            b'S' => Some(Self::Spawn),
            b'T' => Some(Self::Terminate),
            b'X' => Some(Self::Exit),
            b'E' => Some(Self::Error),
            b'I' => Some(Self::StdinData),
            b'i' => Some(Self::StdinEof),
            b'O' => Some(Self::StdoutData),
            b'R' => Some(Self::StderrData),
            b'P' => Some(Self::Ping),
            _ => None,
        }
    }

    pub fn as_byte(self) -> u8 {
        self as u8
    }
}

/// Role of the connection
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum Role {
    Client,
    Worker,
}

/// Hello message payload
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HelloMessage {
    pub role: Role,
    pub proto: u32,
    pub job_category: String,
    pub agent: String,
}

/// Spawn request payload
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SpawnMessage {
    pub argv: Vec<String>,
    pub env: HashMap<String, String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cwd: Option<String>,
    #[serde(default = "default_stdin_mode")]
    pub stdin: String,
    #[serde(default = "default_stdout_mode")]
    pub stdout_mode: String,
    #[serde(default = "default_stderr_mode")]
    pub stderr_mode: String,
    #[serde(default)]
    pub time_limit_ms: u64,
    #[serde(default)]
    pub max_output_bytes: u64,
}

fn default_stdin_mode() -> String {
    "stream".to_string()
}

fn default_stdout_mode() -> String {
    "stream".to_string()
}

fn default_stderr_mode() -> String {
    "stream".to_string()
}

/// Terminate request payload
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TerminateMessage {
    pub signal: String, // "TERM", "KILL", "INT"
}

/// Exit status payload
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "status")]
#[serde(rename_all = "lowercase")]
pub enum ExitMessage {
    Exited { code: i32 },
    Signaled { signal: String },
}

/// Error message payload
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ErrorMessage {
    pub r#where: String, // "broker", "client", "worker"
    pub stage: String,   // "auth", "pair", "spawn", "io", "protocol"
    pub message: String,
    pub retryable: bool,
}

/// Ping message payload
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PingMessage {
    pub t: u64, // unix timestamp in milliseconds
}

/// Control message envelope
#[derive(Debug, Clone)]
pub enum ControlMessage {
    Hello(HelloMessage),
    Spawn(SpawnMessage),
    Terminate(TerminateMessage),
    Exit(ExitMessage),
    Error(ErrorMessage),
    StdinEof,
    Ping(PingMessage),
}

impl ControlMessage {
    pub fn message_type(&self) -> MessageType {
        match self {
            Self::Hello(_) => MessageType::Hello,
            Self::Spawn(_) => MessageType::Spawn,
            Self::Terminate(_) => MessageType::Terminate,
            Self::Exit(_) => MessageType::Exit,
            Self::Error(_) => MessageType::Error,
            Self::StdinEof => MessageType::StdinEof,
            Self::Ping(_) => MessageType::Ping,
        }
    }

    pub fn to_ws_message(
        &self,
    ) -> Result<tokio_tungstenite::tungstenite::Message, serde_json::Error> {
        let type_byte = self.message_type().as_byte();
        let payload = match self {
            Self::Hello(msg) => serde_json::to_string(msg)?,
            Self::Spawn(msg) => serde_json::to_string(msg)?,
            Self::Terminate(msg) => serde_json::to_string(msg)?,
            Self::Exit(msg) => serde_json::to_string(msg)?,
            Self::Error(msg) => serde_json::to_string(msg)?,
            Self::StdinEof => String::new(),
            Self::Ping(msg) => serde_json::to_string(msg)?,
        };

        let mut content = Vec::with_capacity(1 + payload.len());
        content.push(type_byte);
        content.extend_from_slice(payload.as_bytes());
        Ok(tokio_tungstenite::tungstenite::Message::Text(
            String::from_utf8_lossy(&content).to_string().into(),
        ))
    }

    pub fn from_ws_message(msg: &str) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        if msg.is_empty() {
            return Err("Empty message".into());
        }

        let type_byte = msg.as_bytes()[0];
        let payload = if msg.len() > 1 { &msg[1..] } else { "" };

        match MessageType::from_byte(type_byte) {
            Some(MessageType::Hello) => Ok(Self::Hello(serde_json::from_str(payload)?)),
            Some(MessageType::Spawn) => Ok(Self::Spawn(serde_json::from_str(payload)?)),
            Some(MessageType::Terminate) => Ok(Self::Terminate(serde_json::from_str(payload)?)),
            Some(MessageType::Exit) => Ok(Self::Exit(serde_json::from_str(payload)?)),
            Some(MessageType::Error) => Ok(Self::Error(serde_json::from_str(payload)?)),
            Some(MessageType::StdinEof) => Ok(Self::StdinEof),
            Some(MessageType::Ping) => Ok(Self::Ping(serde_json::from_str(payload)?)),
            _ => Err(format!("Invalid control message type: {}", type_byte).into()),
        }
    }
}

/// Data message envelope
#[derive(Debug, Clone)]
pub enum DataMessage {
    Stdin(Bytes),
    Stdout(Bytes),
    Stderr(Bytes),
}

impl DataMessage {
    pub fn message_type(&self) -> MessageType {
        match self {
            Self::Stdin(_) => MessageType::StdinData,
            Self::Stdout(_) => MessageType::StdoutData,
            Self::Stderr(_) => MessageType::StderrData,
        }
    }

    pub fn to_ws_message(&self) -> tokio_tungstenite::tungstenite::Message {
        let type_byte = self.message_type().as_byte();
        let data = match self {
            Self::Stdin(data) | Self::Stdout(data) | Self::Stderr(data) => data,
        };

        let mut content = Vec::with_capacity(1 + data.len());
        content.push(type_byte);
        content.extend_from_slice(data);
        tokio_tungstenite::tungstenite::Message::Binary(content.into())
    }

    pub fn from_ws_message(data: &[u8]) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        if data.is_empty() {
            return Err("Empty data message".into());
        }

        let type_byte = data[0];
        let payload = if data.len() > 1 { &data[1..] } else { &[] };

        match MessageType::from_byte(type_byte) {
            Some(MessageType::StdinData) => Ok(Self::Stdin(Bytes::copy_from_slice(payload))),
            Some(MessageType::StdoutData) => Ok(Self::Stdout(Bytes::copy_from_slice(payload))),
            Some(MessageType::StderrData) => Ok(Self::Stderr(Bytes::copy_from_slice(payload))),
            _ => Err(format!("Invalid data message type: {}", type_byte).into()),
        }
    }
}

/// Combined message type for easier handling
#[derive(Debug, Clone)]
pub enum Message {
    Control(ControlMessage),
    Data(DataMessage),
}

impl Message {
    pub fn from_ws_message(
        msg: tokio_tungstenite::tungstenite::Message,
    ) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        match msg {
            tokio_tungstenite::tungstenite::Message::Text(text) => {
                Ok(Self::Control(ControlMessage::from_ws_message(&text)?))
            }
            tokio_tungstenite::tungstenite::Message::Binary(data) => {
                Ok(Self::Data(DataMessage::from_ws_message(&data)?))
            }
            _ => Err("Unsupported WebSocket message type".into()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio_tungstenite::tungstenite::Message as WsMessage;

    #[test]
    fn test_message_type_byte_conversion() {
        let types = vec![
            (MessageType::Hello, b'H'),
            (MessageType::Spawn, b'S'),
            (MessageType::Terminate, b'T'),
            (MessageType::Exit, b'X'),
            (MessageType::Error, b'E'),
            (MessageType::StdinData, b'I'),
            (MessageType::StdinEof, b'i'),
            (MessageType::StdoutData, b'O'),
            (MessageType::StderrData, b'R'),
            (MessageType::Ping, b'P'),
        ];

        for (msg_type, expected_byte) in types {
            assert_eq!(msg_type.as_byte(), expected_byte);
            assert_eq!(MessageType::from_byte(expected_byte), Some(msg_type));
        }
    }

    #[test]
    fn test_message_type_invalid_byte() {
        assert_eq!(MessageType::from_byte(b'Z'), None);
        assert_eq!(MessageType::from_byte(0), None);
    }

    #[test]
    fn test_role_serialization() {
        let client = Role::Client;
        let worker = Role::Worker;

        let client_json = serde_json::to_string(&client).unwrap();
        let worker_json = serde_json::to_string(&worker).unwrap();

        assert_eq!(client_json, "\"client\"");
        assert_eq!(worker_json, "\"worker\"");

        let parsed_client: Role = serde_json::from_str(&client_json).unwrap();
        let parsed_worker: Role = serde_json::from_str(&worker_json).unwrap();

        assert_eq!(parsed_client, Role::Client);
        assert_eq!(parsed_worker, Role::Worker);
    }

    #[test]
    fn test_hello_message_serialization() {
        let hello = HelloMessage {
            role: Role::Worker,
            proto: 1,
            job_category: "test".to_string(),
            agent: "test-agent/1.0".to_string(),
        };

        let json = serde_json::to_string(&hello).unwrap();
        let parsed: HelloMessage = serde_json::from_str(&json).unwrap();

        assert_eq!(parsed.role, hello.role);
        assert_eq!(parsed.proto, hello.proto);
        assert_eq!(parsed.job_category, hello.job_category);
        assert_eq!(parsed.agent, hello.agent);
    }

    #[test]
    fn test_spawn_message_defaults() {
        let minimal_json = r#"{"argv":["echo","hello"],"env":{}}"#;
        let spawn: SpawnMessage = serde_json::from_str(minimal_json).unwrap();

        assert_eq!(spawn.argv, vec!["echo", "hello"]);
        assert!(spawn.env.is_empty());
        assert_eq!(spawn.cwd, None);
        assert_eq!(spawn.stdin, "stream");
        assert_eq!(spawn.stdout_mode, "stream");
        assert_eq!(spawn.stderr_mode, "stream");
        assert_eq!(spawn.time_limit_ms, 0);
        assert_eq!(spawn.max_output_bytes, 0);
    }

    #[test]
    fn test_spawn_message_full() {
        let spawn = SpawnMessage {
            argv: vec!["ls".to_string(), "-la".to_string()],
            env: [("PATH".to_string(), "/usr/bin".to_string())].into(),
            cwd: Some("/tmp".to_string()),
            stdin: "none".to_string(),
            stdout_mode: "buffer".to_string(),
            stderr_mode: "merge".to_string(),
            time_limit_ms: 5000,
            max_output_bytes: 1024,
        };

        let json = serde_json::to_string(&spawn).unwrap();
        let parsed: SpawnMessage = serde_json::from_str(&json).unwrap();

        assert_eq!(parsed.argv, spawn.argv);
        assert_eq!(parsed.env, spawn.env);
        assert_eq!(parsed.cwd, spawn.cwd);
        assert_eq!(parsed.stdin, spawn.stdin);
        assert_eq!(parsed.stdout_mode, spawn.stdout_mode);
        assert_eq!(parsed.stderr_mode, spawn.stderr_mode);
        assert_eq!(parsed.time_limit_ms, spawn.time_limit_ms);
        assert_eq!(parsed.max_output_bytes, spawn.max_output_bytes);
    }

    #[test]
    fn test_terminate_message() {
        let terminate = TerminateMessage {
            signal: "TERM".to_string(),
        };

        let json = serde_json::to_string(&terminate).unwrap();
        let parsed: TerminateMessage = serde_json::from_str(&json).unwrap();

        assert_eq!(parsed.signal, terminate.signal);
    }

    #[test]
    fn test_exit_message_variants() {
        let exited = ExitMessage::Exited { code: 42 };
        let signaled = ExitMessage::Signaled {
            signal: "SIGTERM".to_string(),
        };

        let exited_json = serde_json::to_string(&exited).unwrap();
        let signaled_json = serde_json::to_string(&signaled).unwrap();

        let parsed_exited: ExitMessage = serde_json::from_str(&exited_json).unwrap();
        let parsed_signaled: ExitMessage = serde_json::from_str(&signaled_json).unwrap();

        match parsed_exited {
            ExitMessage::Exited { code } => assert_eq!(code, 42),
            _ => panic!("Expected Exited variant"),
        }

        match parsed_signaled {
            ExitMessage::Signaled { signal } => assert_eq!(signal, "SIGTERM"),
            _ => panic!("Expected Signaled variant"),
        }
    }

    #[test]
    fn test_error_message() {
        let error = ErrorMessage {
            r#where: "worker".to_string(),
            stage: "spawn".to_string(),
            message: "Command not found".to_string(),
            retryable: false,
        };

        let json = serde_json::to_string(&error).unwrap();
        let parsed: ErrorMessage = serde_json::from_str(&json).unwrap();

        assert_eq!(parsed.r#where, error.r#where);
        assert_eq!(parsed.stage, error.stage);
        assert_eq!(parsed.message, error.message);
        assert_eq!(parsed.retryable, error.retryable);
    }

    #[test]
    fn test_ping_message() {
        let ping = PingMessage { t: 1234567890 };

        let json = serde_json::to_string(&ping).unwrap();
        let parsed: PingMessage = serde_json::from_str(&json).unwrap();

        assert_eq!(parsed.t, ping.t);
    }

    #[test]
    fn test_control_message_type_mapping() {
        let messages = vec![
            (
                ControlMessage::Hello(HelloMessage {
                    role: Role::Client,
                    proto: 0,
                    job_category: "test".to_string(),
                    agent: "test".to_string(),
                }),
                MessageType::Hello,
            ),
            (
                ControlMessage::Spawn(SpawnMessage {
                    argv: vec!["test".to_string()],
                    env: Default::default(),
                    cwd: None,
                    stdin: "stream".to_string(),
                    stdout_mode: "stream".to_string(),
                    stderr_mode: "stream".to_string(),
                    time_limit_ms: 0,
                    max_output_bytes: 0,
                }),
                MessageType::Spawn,
            ),
            (
                ControlMessage::Terminate(TerminateMessage {
                    signal: "TERM".to_string(),
                }),
                MessageType::Terminate,
            ),
            (
                ControlMessage::Exit(ExitMessage::Exited { code: 0 }),
                MessageType::Exit,
            ),
            (
                ControlMessage::Error(ErrorMessage {
                    r#where: "test".to_string(),
                    stage: "test".to_string(),
                    message: "test".to_string(),
                    retryable: false,
                }),
                MessageType::Error,
            ),
            (ControlMessage::StdinEof, MessageType::StdinEof),
            (
                ControlMessage::Ping(PingMessage { t: 123 }),
                MessageType::Ping,
            ),
        ];

        for (msg, expected_type) in messages {
            assert_eq!(msg.message_type(), expected_type);
        }
    }

    #[test]
    fn test_control_message_websocket_round_trip() {
        let messages = vec![
            ControlMessage::Hello(HelloMessage {
                role: Role::Worker,
                proto: 0,
                job_category: "compute".to_string(),
                agent: "test-worker/1.0".to_string(),
            }),
            ControlMessage::Spawn(SpawnMessage {
                argv: vec!["echo".to_string(), "hello".to_string()],
                env: [("TEST".to_string(), "value".to_string())].into(),
                cwd: Some("/tmp".to_string()),
                stdin: "stream".to_string(),
                stdout_mode: "stream".to_string(),
                stderr_mode: "stream".to_string(),
                time_limit_ms: 1000,
                max_output_bytes: 2048,
            }),
            ControlMessage::Terminate(TerminateMessage {
                signal: "INT".to_string(),
            }),
            ControlMessage::Exit(ExitMessage::Signaled {
                signal: "SIGKILL".to_string(),
            }),
            ControlMessage::Error(ErrorMessage {
                r#where: "broker".to_string(),
                stage: "auth".to_string(),
                message: "Invalid token".to_string(),
                retryable: true,
            }),
            ControlMessage::StdinEof,
            ControlMessage::Ping(PingMessage { t: 1640995200000 }),
        ];

        for original in messages {
            let ws_msg = original.to_ws_message().unwrap();
            if let WsMessage::Text(text) = ws_msg {
                let parsed = ControlMessage::from_ws_message(&text).unwrap();

                // Compare message types since we can't derive PartialEq
                assert_eq!(original.message_type(), parsed.message_type());

                // Test specific fields for some message types
                match (&original, &parsed) {
                    (ControlMessage::Hello(orig), ControlMessage::Hello(parsed)) => {
                        assert_eq!(orig.role, parsed.role);
                        assert_eq!(orig.proto, parsed.proto);
                        assert_eq!(orig.job_category, parsed.job_category);
                        assert_eq!(orig.agent, parsed.agent);
                    }
                    (ControlMessage::Spawn(orig), ControlMessage::Spawn(parsed)) => {
                        assert_eq!(orig.argv, parsed.argv);
                        assert_eq!(orig.env, parsed.env);
                        assert_eq!(orig.cwd, parsed.cwd);
                    }
                    (ControlMessage::Terminate(orig), ControlMessage::Terminate(parsed)) => {
                        assert_eq!(orig.signal, parsed.signal);
                    }
                    _ => {} // Other types tested by message_type equality
                }
            } else {
                panic!("Expected text message");
            }
        }
    }

    #[test]
    fn test_data_message_websocket_round_trip() {
        let messages = vec![
            DataMessage::Stdin(Bytes::from_static(b"hello world\n")),
            DataMessage::Stdout(Bytes::from_static(b"output data")),
            DataMessage::Stderr(Bytes::from_static(b"error message")),
            DataMessage::Stdin(Bytes::new()), // Empty data
            DataMessage::Stdout(Bytes::from(vec![0, 1, 2, 255])), // Binary data
        ];

        for original in messages {
            let ws_msg = original.to_ws_message();
            if let WsMessage::Binary(data) = ws_msg {
                let parsed = DataMessage::from_ws_message(&data).unwrap();

                assert_eq!(original.message_type(), parsed.message_type());

                let original_data = match &original {
                    DataMessage::Stdin(data)
                    | DataMessage::Stdout(data)
                    | DataMessage::Stderr(data) => data,
                };

                let parsed_data = match &parsed {
                    DataMessage::Stdin(data)
                    | DataMessage::Stdout(data)
                    | DataMessage::Stderr(data) => data,
                };

                assert_eq!(original_data, parsed_data);
            } else {
                panic!("Expected binary message");
            }
        }
    }

    #[test]
    fn test_control_message_parsing_errors() {
        // Empty message
        assert!(ControlMessage::from_ws_message("").is_err());

        // Invalid message type
        assert!(ControlMessage::from_ws_message("Z{}").is_err());

        // Invalid JSON
        assert!(ControlMessage::from_ws_message("H{invalid json}").is_err());

        // Missing required fields
        assert!(ControlMessage::from_ws_message("H{}").is_err());
    }

    #[test]
    fn test_data_message_parsing_errors() {
        // Empty message
        assert!(DataMessage::from_ws_message(&[]).is_err());

        // Invalid message type
        assert!(DataMessage::from_ws_message(&[b'Z', 1, 2, 3]).is_err());

        // Wrong message type (control message type)
        assert!(DataMessage::from_ws_message(&[b'H', 1, 2, 3]).is_err());
    }

    #[test]
    fn test_message_from_websocket() {
        // Test control message
        let hello_msg = ControlMessage::Hello(HelloMessage {
            role: Role::Client,
            proto: 0,
            job_category: "test".to_string(),
            agent: "test".to_string(),
        });
        let ws_msg = hello_msg.to_ws_message().unwrap();
        let parsed = Message::from_ws_message(ws_msg).unwrap();

        match parsed {
            Message::Control(ControlMessage::Hello(_)) => {} // Success
            _ => panic!("Expected Hello control message"),
        }

        // Test data message
        let data_msg = DataMessage::Stdout(Bytes::from_static(b"test output"));
        let ws_msg = data_msg.to_ws_message();
        let parsed = Message::from_ws_message(ws_msg).unwrap();

        match parsed {
            Message::Data(DataMessage::Stdout(data)) => {
                assert_eq!(data, Bytes::from_static(b"test output"));
            }
            _ => panic!("Expected Stdout data message"),
        }

        // Test unsupported message type
        let ping_msg = WsMessage::Ping(vec![1, 2, 3].into());
        assert!(Message::from_ws_message(ping_msg).is_err());
    }

    #[test]
    fn test_data_message_type_mapping() {
        let messages = vec![
            (
                DataMessage::Stdin(Bytes::from(vec![1, 2, 3])),
                MessageType::StdinData,
            ),
            (
                DataMessage::Stdout(Bytes::from(vec![4, 5, 6])),
                MessageType::StdoutData,
            ),
            (
                DataMessage::Stderr(Bytes::from(vec![7, 8, 9])),
                MessageType::StderrData,
            ),
        ];

        for (msg, expected_type) in messages {
            assert_eq!(msg.message_type(), expected_type);
        }
    }
}
