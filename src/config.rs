use anyhow::{bail, Context, Result};
use serde::{Deserialize, Serialize};
use std::{collections::HashMap, fs, os::unix::fs::PermissionsExt, path::Path};

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct Config {
    #[serde(default)]
    pub server: ServerConfig,
    #[serde(default)]
    pub security: SecurityConfig,
    #[serde(default)]
    pub limits: LimitsConfig,
    #[serde(default)]
    pub broker: BrokerConnectionConfig,
    #[serde(default)]
    pub job: JobConfig,
    #[serde(default)]
    pub client: ClientConfig,
    #[serde(default)]
    pub worker: WorkerConfig,
    #[serde(default)]
    pub exec: ExecConfig,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ServerConfig {
    #[serde(default = "default_listen_addr")]
    pub listen_addr: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct SecurityConfig {
    /// Path to file containing client tokens (one per line)
    /// File must have 0600 permissions (owner read/write only)
    /// Generate strong tokens with: openssl rand -base64 32
    pub client_tokens_file: Option<String>,
    /// Path to file containing worker tokens (one per line)
    /// File must have 0600 permissions (owner read/write only)
    /// Generate strong tokens with: openssl rand -base64 32
    pub worker_tokens_file: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LimitsConfig {
    #[serde(default = "default_pair_timeout_ms")]
    pub pair_timeout_ms: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BrokerConnectionConfig {
    #[serde(default = "default_broker_url")]
    pub url: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JobConfig {
    #[serde(default = "default_job_category")]
    pub job_category: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct ClientConfig {
    /// Path to file containing client token
    /// File must have 0600 permissions (owner read/write only)
    /// Generate strong token with: openssl rand -base64 32
    pub token_file: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct WorkerConfig {
    /// Path to file containing worker token
    /// File must have 0600 permissions (owner read/write only)
    /// Generate strong token with: openssl rand -base64 32
    pub token_file: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct ExecConfig {
    #[serde(default)]
    pub env: HashMap<String, String>,
    pub cwd: Option<String>,
    /// List of allowed commands for this worker. Empty means all commands allowed (insecure).
    /// DEPRECATED: Use command_configs instead for better security control
    #[serde(default)]
    pub allowed_commands: Vec<String>,
    /// New command configuration with argument control
    #[serde(default)]
    pub command_configs: Vec<CommandConfigToml>,
    /// Default working directory for all commands
    #[serde(default)]
    pub working_directory: Option<String>,
    /// Whether to allow client to set environment variables
    #[serde(default)]
    pub allow_client_env: bool,
    /// Whether to allow client to set working directory
    #[serde(default)]
    pub allow_client_cwd: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CommandConfigToml {
    pub command: String,
    #[serde(default = "default_allow_args")]
    pub allow_args: bool,
    #[serde(default)]
    pub allowed_args: Option<Vec<String>>,
    #[serde(default)]
    pub max_args: Option<usize>,
}

fn default_allow_args() -> bool {
    false
}

// Default value functions
fn default_listen_addr() -> String {
    "0.0.0.0:8080".to_string()
}

fn default_pair_timeout_ms() -> u64 {
    30000
}

fn default_broker_url() -> String {
    "ws://localhost:8080".to_string()
}

fn default_job_category() -> String {
    "compute".to_string()
}

/// Load tokens from a file with security validation
fn load_tokens_from_file<P: AsRef<Path>>(path: P) -> Result<Vec<String>> {
    let path = path.as_ref();

    // Check if file exists
    if !path.exists() {
        bail!("Token file does not exist: {}", path.display());
    }

    // Check file permissions (must be 0600 - owner read/write only)
    let metadata = fs::metadata(path)
        .with_context(|| format!("Failed to read metadata for {}", path.display()))?;

    let permissions = metadata.permissions();
    let mode = permissions.mode() & 0o777; // Extract permission bits

    if mode != 0o600 {
        bail!(
            "Token file {} has insecure permissions {:o}. Must be 0600 (owner read/write only).",
            path.display(),
            mode
        );
    }

    // Read and parse tokens
    let content = fs::read_to_string(path)
        .with_context(|| format!("Failed to read token file {}", path.display()))?;

    let mut tokens = Vec::new();
    for (line_num, line) in content.lines().enumerate() {
        let line = line.trim();

        // Skip empty lines and comments
        if line.is_empty() || line.starts_with('#') {
            continue;
        }

        // Validate token length (minimum 32 characters for security)
        if line.len() < 32 {
            bail!(
                "Token on line {} in {} is too short ({}). Minimum length is 32 characters.",
                line_num + 1,
                path.display(),
                line.len()
            );
        }

        tokens.push(line.to_string());
    }

    if tokens.is_empty() {
        bail!("No valid tokens found in {}", path.display());
    }

    Ok(tokens)
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            listen_addr: default_listen_addr(),
        }
    }
}

impl Default for LimitsConfig {
    fn default() -> Self {
        Self {
            pair_timeout_ms: default_pair_timeout_ms(),
        }
    }
}

impl Default for BrokerConnectionConfig {
    fn default() -> Self {
        Self {
            url: default_broker_url(),
        }
    }
}

impl Default for JobConfig {
    fn default() -> Self {
        Self {
            job_category: default_job_category(),
        }
    }
}

impl Config {
    pub fn load_from_file<P: AsRef<Path>>(
        path: P,
    ) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        let content = std::fs::read_to_string(path)?;
        let config: Config = toml::from_str(&content)?;
        Ok(config)
    }

    /// Validate the configuration for broker usage
    pub fn validate_for_broker(&self) -> Result<()> {
        if self.security.client_tokens_file.is_none() {
            bail!("No client tokens file configured. Please set client_tokens_file in your config file.");
        }
        if self.security.worker_tokens_file.is_none() {
            bail!("No worker tokens file configured. Please set worker_tokens_file in your config file.");
        }

        // Validate that token files can be loaded
        if let Some(ref path) = self.security.client_tokens_file {
            load_tokens_from_file(path).with_context(|| "Failed to load client tokens")?;
        }
        if let Some(ref path) = self.security.worker_tokens_file {
            load_tokens_from_file(path).with_context(|| "Failed to load worker tokens")?;
        }

        Ok(())
    }

    /// Validate the configuration for client usage
    pub fn validate_for_client(&self) -> Result<()> {
        if self.client.token_file.is_none() {
            bail!("No client token file configured. Please set client.token_file in your config file.");
        }

        // Validate that token file can be loaded
        if let Some(ref path) = self.client.token_file {
            load_tokens_from_file(path).with_context(|| "Failed to load client token")?;
        }

        Ok(())
    }

    /// Validate the configuration for worker usage
    pub fn validate_for_worker(&self) -> Result<()> {
        if self.worker.token_file.is_none() {
            bail!("No worker token file configured. Please set worker.token_file in your config file.");
        }

        // Validate that token file can be loaded
        if let Some(ref path) = self.worker.token_file {
            load_tokens_from_file(path).with_context(|| "Failed to load worker token")?;
        }

        Ok(())
    }

    pub fn save_to_file<P: AsRef<Path>>(
        &self,
        path: P,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let content = toml::to_string_pretty(self)?;
        std::fs::write(path, content)?;
        Ok(())
    }

    pub fn to_broker_config(&self) -> Result<crate::broker::BrokerConfig> {
        let client_tokens = if let Some(ref path) = self.security.client_tokens_file {
            load_tokens_from_file(path)
                .with_context(|| "Failed to load client tokens for broker")?
        } else {
            bail!("No client tokens file configured");
        };

        let worker_tokens = if let Some(ref path) = self.security.worker_tokens_file {
            load_tokens_from_file(path)
                .with_context(|| "Failed to load worker tokens for broker")?
        } else {
            bail!("No worker tokens file configured");
        };

        Ok(crate::broker::BrokerConfig {
            listen_addr: self.server.listen_addr.clone(),
            client_tokens,
            worker_tokens,
            pair_timeout_ms: self.limits.pair_timeout_ms,
        })
    }

    pub fn to_worker_config(&self, agent: String) -> Result<crate::worker::WorkerConfig> {
        let url = if self.broker.url.ends_with("/ws/worker") {
            self.broker.url.clone()
        } else if self.broker.url.ends_with('/') {
            format!("{}ws/worker", self.broker.url)
        } else {
            format!("{}/ws/worker", self.broker.url)
        };

        let token = if let Some(ref path) = self.worker.token_file {
            let tokens = load_tokens_from_file(path)
                .with_context(|| "Failed to load worker token for worker config")?;
            tokens
                .into_iter()
                .next()
                .ok_or_else(|| anyhow::anyhow!("No tokens found in worker token file"))?
        } else {
            bail!("No worker token file configured");
        };

        Ok(crate::worker::WorkerConfig {
            broker_url: url,
            token,
            job_category: self.job.job_category.clone(),
            agent,
            exec: crate::worker::ExecConfig {
                allowed_commands: if !self.exec.command_configs.is_empty() {
                    // Use new command configuration
                    self.exec
                        .command_configs
                        .iter()
                        .map(|cmd_config| crate::worker::CommandConfig {
                            command: cmd_config.command.clone(),
                            allow_args: cmd_config.allow_args,
                            allowed_args: cmd_config.allowed_args.clone(),
                            max_args: cmd_config.max_args,
                        })
                        .collect()
                } else {
                    // Fall back to legacy configuration for backward compatibility
                    self.exec
                        .allowed_commands
                        .iter()
                        .map(|cmd| crate::worker::CommandConfig::new(cmd.clone()))
                        .collect()
                },
                default_env: self.exec.env.clone(),
                working_directory: self
                    .exec
                    .working_directory
                    .clone()
                    .or(self.exec.cwd.clone()),
                allow_client_env: self.exec.allow_client_env,
                allow_client_cwd: self.exec.allow_client_cwd,
            },
            #[allow(deprecated)]
            allowed_commands: self.exec.allowed_commands.clone(), // For backward compatibility
        })
    }

    pub fn to_client_config(&self, agent: String) -> Result<crate::client::ClientConfig> {
        let url = if self.broker.url.ends_with("/ws/client") {
            self.broker.url.clone()
        } else if self.broker.url.ends_with('/') {
            format!("{}ws/client", self.broker.url)
        } else {
            format!("{}/ws/client", self.broker.url)
        };

        let token = if let Some(ref path) = self.client.token_file {
            let tokens = load_tokens_from_file(path)
                .with_context(|| "Failed to load client token for client config")?;
            tokens
                .into_iter()
                .next()
                .ok_or_else(|| anyhow::anyhow!("No tokens found in client token file"))?
        } else {
            bail!("No client token file configured");
        };

        Ok(crate::client::ClientConfig {
            broker_url: url,
            token,
            job_category: self.job.job_category.clone(),
            agent,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use tempfile::NamedTempFile;

    #[test]
    fn test_default_config() {
        let config = Config::default();
        assert_eq!(config.server.listen_addr, "0.0.0.0:8080");
        assert_eq!(config.job.job_category, "compute");
        assert!(config.security.client_tokens_file.is_none()); // No default token files for security
        assert!(config.security.worker_tokens_file.is_none()); // No default token files for security
        assert_eq!(config.limits.pair_timeout_ms, 30000);
        assert_eq!(config.broker.url, "ws://localhost:8080");
        // No token field in BrokerConnectionConfig anymore
    }

    #[test]
    fn test_server_config_default() {
        let server_config = ServerConfig::default();
        assert_eq!(server_config.listen_addr, "0.0.0.0:8080");
    }

    #[test]
    fn test_security_config_default() {
        let security_config = SecurityConfig::default();
        assert!(security_config.client_tokens_file.is_none()); // No default token files for security
        assert!(security_config.worker_tokens_file.is_none()); // No default token files for security
    }

    #[test]
    fn test_limits_config_default() {
        let limits_config = LimitsConfig::default();
        assert_eq!(limits_config.pair_timeout_ms, 30000);
    }

    #[test]
    fn test_broker_connection_config_default() {
        let broker_config = BrokerConnectionConfig::default();
        assert_eq!(broker_config.url, "ws://localhost:8080");
        // No token field in BrokerConnectionConfig anymore
    }

    #[test]
    fn test_job_config_default() {
        let job_config = JobConfig::default();
        assert_eq!(job_config.job_category, "compute");
    }

    #[test]
    fn test_exec_config_default() {
        let exec_config = ExecConfig::default();
        assert!(exec_config.env.is_empty());
        assert_eq!(exec_config.cwd, None);
    }

    #[test]
    fn test_config_serialization() {
        let config = Config::default();
        let toml_str = toml::to_string(&config).unwrap();
        let parsed: Config = toml::from_str(&toml_str).unwrap();

        assert_eq!(config.server.listen_addr, parsed.server.listen_addr);
        assert_eq!(config.job.job_category, parsed.job.job_category);
        assert_eq!(
            config.security.client_tokens_file,
            parsed.security.client_tokens_file
        );
        assert_eq!(
            config.security.worker_tokens_file,
            parsed.security.worker_tokens_file
        );
        assert_eq!(config.limits.pair_timeout_ms, parsed.limits.pair_timeout_ms);
        assert_eq!(config.broker.url, parsed.broker.url);
        // No token field in BrokerConnectionConfig anymore
    }

    #[test]
    fn test_config_custom_values() {
        let config = Config {
            server: ServerConfig {
                listen_addr: "127.0.0.1:9000".to_string(),
            },
            security: SecurityConfig {
                client_tokens_file: Some("test_client.tokens".to_string()),
                worker_tokens_file: Some("test_worker.tokens".to_string()),
            },
            limits: LimitsConfig {
                pair_timeout_ms: 60000,
            },
            broker: BrokerConnectionConfig {
                url: "wss://example.com/ws".to_string(),
            },
            job: JobConfig {
                job_category: "ml".to_string(),
            },
            client: ClientConfig::default(),
            worker: WorkerConfig::default(),
            exec: ExecConfig {
                env: [("PATH".to_string(), "/usr/bin".to_string())].into(),
                cwd: Some("/tmp".to_string()),
                allowed_commands: vec!["/usr/bin/echo".to_string()],
                command_configs: vec![],
                working_directory: None,
                allow_client_env: false,
                allow_client_cwd: false,
            },
        };

        let toml_str = toml::to_string(&config).unwrap();
        let parsed: Config = toml::from_str(&toml_str).unwrap();

        assert_eq!(parsed.server.listen_addr, "127.0.0.1:9000");
        assert_eq!(
            parsed.security.client_tokens_file,
            Some("test_client.tokens".to_string())
        );
        assert_eq!(
            parsed.security.worker_tokens_file,
            Some("test_worker.tokens".to_string())
        );
        assert_eq!(parsed.limits.pair_timeout_ms, 60000);
        assert_eq!(parsed.broker.url, "wss://example.com/ws");
        // No token field in BrokerConnectionConfig anymore
        assert_eq!(parsed.job.job_category, "ml");
        assert_eq!(parsed.exec.env.get("PATH"), Some(&"/usr/bin".to_string()));
        assert_eq!(parsed.exec.cwd, Some("/tmp".to_string()));
    }

    #[test]
    fn test_config_file_operations() {
        let config = Config {
            server: ServerConfig {
                listen_addr: "localhost:8081".to_string(),
            },
            job: JobConfig {
                job_category: "test".to_string(),
            },
            ..Default::default()
        };

        // Test saving to file
        let temp_file = NamedTempFile::new().unwrap();
        let temp_path = temp_file.path();

        config.save_to_file(temp_path).unwrap();

        // Test loading from file
        let loaded_config = Config::load_from_file(temp_path).unwrap();

        assert_eq!(loaded_config.server.listen_addr, "localhost:8081");
        assert_eq!(loaded_config.job.job_category, "test");
    }

    #[test]
    fn test_config_load_from_nonexistent_file() {
        let result = Config::load_from_file("/nonexistent/path.toml");
        assert!(result.is_err());
    }

    #[test]
    fn test_config_load_from_invalid_toml() {
        let temp_file = NamedTempFile::new().unwrap();
        let temp_path = temp_file.path();

        fs::write(temp_path, "invalid toml content [").unwrap();

        let result = Config::load_from_file(temp_path);
        assert!(result.is_err());
    }

    #[test]
    fn test_to_broker_config() {
        use std::fs;
        use tempfile::NamedTempFile;

        // Create temporary token files
        let client_file = NamedTempFile::new().unwrap();
        let worker_file = NamedTempFile::new().unwrap();

        // Write tokens to files with proper format (minimum 32 chars)
        fs::write(
            client_file.path(),
            "client1_token_12345678901234567890\nclient2_token_12345678901234567890\n",
        )
        .unwrap();
        fs::write(worker_file.path(), "worker1_token_12345678901234567890\n").unwrap();

        // Set proper permissions (0600)
        use std::os::unix::fs::PermissionsExt;
        let mut perms = client_file.as_file().metadata().unwrap().permissions();
        perms.set_mode(0o600);
        fs::set_permissions(client_file.path(), perms.clone()).unwrap();
        fs::set_permissions(worker_file.path(), perms).unwrap();

        let config = Config {
            server: ServerConfig {
                listen_addr: "127.0.0.1:8082".to_string(),
            },
            security: SecurityConfig {
                client_tokens_file: Some(client_file.path().to_string_lossy().to_string()),
                worker_tokens_file: Some(worker_file.path().to_string_lossy().to_string()),
            },
            limits: LimitsConfig {
                pair_timeout_ms: 45000,
            },
            ..Default::default()
        };

        let broker_config = config.to_broker_config().unwrap();

        assert_eq!(broker_config.listen_addr, "127.0.0.1:8082");
        assert_eq!(
            broker_config.client_tokens,
            vec![
                "client1_token_12345678901234567890",
                "client2_token_12345678901234567890"
            ]
        );
        assert_eq!(
            broker_config.worker_tokens,
            vec!["worker1_token_12345678901234567890"]
        );
        assert_eq!(broker_config.pair_timeout_ms, 45000);
    }

    #[test]
    fn test_to_worker_config() {
        use std::fs;
        use tempfile::NamedTempFile;

        // Create temporary token file
        let worker_file = NamedTempFile::new().unwrap();

        // Write token to file with proper format (minimum 32 chars)
        fs::write(
            worker_file.path(),
            "worker_secret_token_12345678901234567890\n",
        )
        .unwrap();

        // Set proper permissions (0600)
        use std::os::unix::fs::PermissionsExt;
        let mut perms = worker_file.as_file().metadata().unwrap().permissions();
        perms.set_mode(0o600);
        fs::set_permissions(worker_file.path(), perms).unwrap();

        let config = Config {
            broker: BrokerConnectionConfig {
                url: "ws://broker.example.com".to_string(),
            },
            worker: WorkerConfig {
                token_file: Some(worker_file.path().to_string_lossy().to_string()),
            },
            job: JobConfig {
                job_category: "compute".to_string(),
            },
            ..Default::default()
        };

        let worker_config = config
            .to_worker_config("test-worker/1.0".to_string())
            .unwrap();

        assert_eq!(
            worker_config.broker_url,
            "ws://broker.example.com/ws/worker"
        );
        assert_eq!(
            worker_config.token,
            "worker_secret_token_12345678901234567890"
        );
        assert_eq!(worker_config.job_category, "compute");
        assert_eq!(worker_config.agent, "test-worker/1.0");
    }

    #[test]
    fn test_to_worker_config_with_existing_path() {
        use std::fs;
        use tempfile::NamedTempFile;

        // Create temporary token file
        let worker_file = NamedTempFile::new().unwrap();
        fs::write(worker_file.path(), "worker_token_12345678901234567890\n").unwrap();
        let mut perms = worker_file.as_file().metadata().unwrap().permissions();
        perms.set_mode(0o600);
        fs::set_permissions(worker_file.path(), perms).unwrap();

        let config = Config {
            broker: BrokerConnectionConfig {
                url: "ws://broker.example.com/ws/worker".to_string(),
            },
            worker: WorkerConfig {
                token_file: Some(worker_file.path().to_string_lossy().to_string()),
            },
            job: JobConfig {
                job_category: "gpu".to_string(),
            },
            ..Default::default()
        };

        let worker_config = config
            .to_worker_config("test-worker/1.0".to_string())
            .unwrap();

        // Should not add another /ws/worker if already present
        assert_eq!(
            worker_config.broker_url,
            "ws://broker.example.com/ws/worker"
        );
        assert_eq!(worker_config.job_category, "gpu");
    }

    #[test]
    fn test_to_worker_config_with_trailing_slash() {
        use std::fs;
        use tempfile::NamedTempFile;

        // Create temporary token file
        let worker_file = NamedTempFile::new().unwrap();
        fs::write(worker_file.path(), "worker_token_12345678901234567890\n").unwrap();
        let mut perms = worker_file.as_file().metadata().unwrap().permissions();
        perms.set_mode(0o600);
        fs::set_permissions(worker_file.path(), perms).unwrap();

        let config = Config {
            broker: BrokerConnectionConfig {
                url: "ws://broker.example.com/".to_string(),
            },
            worker: WorkerConfig {
                token_file: Some(worker_file.path().to_string_lossy().to_string()),
            },
            ..Default::default()
        };

        let worker_config = config
            .to_worker_config("test-worker/1.0".to_string())
            .unwrap();

        assert_eq!(
            worker_config.broker_url,
            "ws://broker.example.com/ws/worker"
        );
    }

    #[test]
    fn test_to_client_config() {
        use std::fs;
        use tempfile::NamedTempFile;

        // Create temporary token file
        let client_file = NamedTempFile::new().unwrap();
        fs::write(
            client_file.path(),
            "client_secret_token_12345678901234567890\n",
        )
        .unwrap();
        let mut perms = client_file.as_file().metadata().unwrap().permissions();
        perms.set_mode(0o600);
        fs::set_permissions(client_file.path(), perms).unwrap();

        let config = Config {
            broker: BrokerConnectionConfig {
                url: "ws://broker.example.com".to_string(),
            },
            client: ClientConfig {
                token_file: Some(client_file.path().to_string_lossy().to_string()),
            },
            job: JobConfig {
                job_category: "data".to_string(),
            },
            ..Default::default()
        };

        let client_config = config
            .to_client_config("test-client/1.0".to_string())
            .unwrap();

        assert_eq!(
            client_config.broker_url,
            "ws://broker.example.com/ws/client"
        );
        assert_eq!(
            client_config.token,
            "client_secret_token_12345678901234567890"
        );
        assert_eq!(client_config.job_category, "data");
        assert_eq!(client_config.agent, "test-client/1.0");
    }

    #[test]
    fn test_to_client_config_with_existing_path() {
        use std::fs;
        use tempfile::NamedTempFile;

        // Create temporary token file
        let client_file = NamedTempFile::new().unwrap();
        fs::write(client_file.path(), "client_token_12345678901234567890\n").unwrap();
        let mut perms = client_file.as_file().metadata().unwrap().permissions();
        perms.set_mode(0o600);
        fs::set_permissions(client_file.path(), perms).unwrap();

        let config = Config {
            broker: BrokerConnectionConfig {
                url: "ws://broker.example.com/ws/client".to_string(),
            },
            client: ClientConfig {
                token_file: Some(client_file.path().to_string_lossy().to_string()),
            },
            job: JobConfig {
                job_category: "analysis".to_string(),
            },
            ..Default::default()
        };

        let client_config = config
            .to_client_config("test-client/1.0".to_string())
            .unwrap();

        // Should not add another /ws/client if already present
        assert_eq!(
            client_config.broker_url,
            "ws://broker.example.com/ws/client"
        );
        assert_eq!(client_config.job_category, "analysis");
    }

    #[test]
    fn test_to_client_config_with_trailing_slash() {
        use std::fs;
        use tempfile::NamedTempFile;

        // Create temporary token file
        let client_file = NamedTempFile::new().unwrap();
        fs::write(client_file.path(), "client_token_12345678901234567890\n").unwrap();
        let mut perms = client_file.as_file().metadata().unwrap().permissions();
        perms.set_mode(0o600);
        fs::set_permissions(client_file.path(), perms).unwrap();

        let config = Config {
            broker: BrokerConnectionConfig {
                url: "ws://broker.example.com/".to_string(),
            },
            client: ClientConfig {
                token_file: Some(client_file.path().to_string_lossy().to_string()),
            },
            ..Default::default()
        };

        let client_config = config
            .to_client_config("test-client/1.0".to_string())
            .unwrap();

        assert_eq!(
            client_config.broker_url,
            "ws://broker.example.com/ws/client"
        );
    }

    #[test]
    fn test_partial_config_with_defaults() {
        let toml_content = r#"
[server]
listen_addr = "192.168.1.100:9090"

[job]
job_category = "custom"
"#;

        let config: Config = toml::from_str(toml_content).unwrap();

        // Custom values
        assert_eq!(config.server.listen_addr, "192.168.1.100:9090");
        assert_eq!(config.job.job_category, "custom");

        // Default values should be applied
        assert!(config.security.client_tokens_file.is_none()); // No default token files for security
        assert!(config.security.worker_tokens_file.is_none()); // No default token files for security
        assert_eq!(config.limits.pair_timeout_ms, 30000);
        assert_eq!(config.broker.url, "ws://localhost:8080");
        // No token field in BrokerConnectionConfig anymore
    }

    #[test]
    fn test_load_tokens_from_file_missing_file() {
        let result = load_tokens_from_file("/nonexistent/path/tokens.txt");
        assert!(result.is_err());
        assert!(result
            .unwrap_err()
            .to_string()
            .contains("Token file does not exist"));
    }

    #[test]
    fn test_load_tokens_from_file_wrong_permissions() {
        use std::fs;
        use tempfile::NamedTempFile;

        let temp_file = NamedTempFile::new().unwrap();
        fs::write(temp_file.path(), "valid_token_with_32_characters_minimum").unwrap();

        // Set wrong permissions (readable by others)
        let mut perms = temp_file.as_file().metadata().unwrap().permissions();
        perms.set_mode(0o644); // readable by group and others
        fs::set_permissions(temp_file.path(), perms).unwrap();

        let result = load_tokens_from_file(temp_file.path());
        assert!(result.is_err());
        assert!(result
            .unwrap_err()
            .to_string()
            .contains("has insecure permissions"));
    }

    #[test]
    fn test_load_tokens_from_file_wrong_permissions_world_writable() {
        use std::fs;
        use tempfile::NamedTempFile;

        let temp_file = NamedTempFile::new().unwrap();
        fs::write(temp_file.path(), "another_valid_token_32_chars_minimum").unwrap();

        // Set dangerous permissions (world writable)
        let mut perms = temp_file.as_file().metadata().unwrap().permissions();
        perms.set_mode(0o666); // readable and writable by everyone
        fs::set_permissions(temp_file.path(), perms).unwrap();

        let result = load_tokens_from_file(temp_file.path());
        assert!(result.is_err());
        assert!(result
            .unwrap_err()
            .to_string()
            .contains("has insecure permissions"));
    }

    #[test]
    fn test_load_tokens_from_file_token_too_short() {
        use std::fs;
        use tempfile::NamedTempFile;

        let temp_file = NamedTempFile::new().unwrap();
        fs::write(temp_file.path(), "short_token").unwrap(); // Only 11 characters

        // Set correct permissions
        let mut perms = temp_file.as_file().metadata().unwrap().permissions();
        perms.set_mode(0o600);
        fs::set_permissions(temp_file.path(), perms).unwrap();

        let result = load_tokens_from_file(temp_file.path());
        assert!(result.is_err());
        let error_msg = result.unwrap_err().to_string();
        assert!(error_msg.contains("is too short"));
        assert!(error_msg.contains("Minimum length is 32"));
    }

    #[test]
    fn test_load_tokens_from_file_empty_file() {
        use std::fs;
        use tempfile::NamedTempFile;

        let temp_file = NamedTempFile::new().unwrap();
        fs::write(temp_file.path(), "").unwrap(); // Empty file

        // Set correct permissions
        let mut perms = temp_file.as_file().metadata().unwrap().permissions();
        perms.set_mode(0o600);
        fs::set_permissions(temp_file.path(), perms).unwrap();

        let result = load_tokens_from_file(temp_file.path());
        assert!(result.is_err());
        assert!(result
            .unwrap_err()
            .to_string()
            .contains("No valid tokens found"));
    }

    #[test]
    fn test_load_tokens_from_file_only_comments_and_whitespace() {
        use std::fs;
        use tempfile::NamedTempFile;

        let temp_file = NamedTempFile::new().unwrap();
        fs::write(
            temp_file.path(),
            "# This is a comment\n   \n# Another comment\n\n",
        )
        .unwrap();

        // Set correct permissions
        let mut perms = temp_file.as_file().metadata().unwrap().permissions();
        perms.set_mode(0o600);
        fs::set_permissions(temp_file.path(), perms).unwrap();

        let result = load_tokens_from_file(temp_file.path());
        assert!(result.is_err());
        assert!(result
            .unwrap_err()
            .to_string()
            .contains("No valid tokens found"));
    }

    #[test]
    fn test_load_tokens_from_file_correct_format() {
        use std::fs;
        use tempfile::NamedTempFile;

        let temp_file = NamedTempFile::new().unwrap();
        fs::write(
            temp_file.path(),
            "# Token file\nfirst_valid_token_32_characters_long\nsecond_valid_token_also_32_chars_long\n# Comment\n   \nthird_token_with_32_characters_exactly",
        )
        .unwrap();

        // Set correct permissions
        let mut perms = temp_file.as_file().metadata().unwrap().permissions();
        perms.set_mode(0o600);
        fs::set_permissions(temp_file.path(), perms).unwrap();

        let result = load_tokens_from_file(temp_file.path()).unwrap();
        assert_eq!(result.len(), 3);
        assert_eq!(result[0], "first_valid_token_32_characters_long");
        assert_eq!(result[1], "second_valid_token_also_32_chars_long");
        assert_eq!(result[2], "third_token_with_32_characters_exactly");
    }

    #[test]
    fn test_validate_for_broker_missing_token_files() {
        let config = Config {
            security: SecurityConfig {
                client_tokens_file: None,
                worker_tokens_file: None,
            },
            ..Default::default()
        };

        let result = config.validate_for_broker();
        assert!(result.is_err());
        assert!(result
            .unwrap_err()
            .to_string()
            .contains("No client tokens file configured"));
    }

    #[test]
    fn test_validate_for_client_missing_token_file() {
        let config = Config {
            client: ClientConfig { token_file: None },
            ..Default::default()
        };

        let result = config.validate_for_client();
        assert!(result.is_err());
        assert!(result
            .unwrap_err()
            .to_string()
            .contains("No client token file configured"));
    }

    #[test]
    fn test_validate_for_worker_missing_token_file() {
        let config = Config {
            worker: WorkerConfig { token_file: None },
            ..Default::default()
        };

        let result = config.validate_for_worker();
        assert!(result.is_err());
        assert!(result
            .unwrap_err()
            .to_string()
            .contains("No worker token file configured"));
    }

    #[test]
    fn test_default_allow_args() {
        assert!(!default_allow_args());
    }

    #[test]
    fn test_validate_for_broker_missing_worker_tokens() {
        use std::fs;
        use tempfile::NamedTempFile;

        // Create client token file
        let client_file = NamedTempFile::new().unwrap();
        fs::write(client_file.path(), "client_token_32_characters_minimum").unwrap();
        let mut perms = client_file.as_file().metadata().unwrap().permissions();
        perms.set_mode(0o600);
        fs::set_permissions(client_file.path(), perms).unwrap();

        let config = Config {
            security: SecurityConfig {
                client_tokens_file: Some(client_file.path().to_string_lossy().to_string()),
                worker_tokens_file: None,
            },
            ..Default::default()
        };

        let result = config.validate_for_broker();
        assert!(result.is_err());
        assert!(result
            .unwrap_err()
            .to_string()
            .contains("No worker tokens file configured"));
    }

    #[test]
    fn test_validate_for_client_with_valid_token() {
        use std::fs;
        use tempfile::NamedTempFile;

        let client_file = NamedTempFile::new().unwrap();
        fs::write(client_file.path(), "client_token_32_characters_minimum").unwrap();
        let mut perms = client_file.as_file().metadata().unwrap().permissions();
        perms.set_mode(0o600);
        fs::set_permissions(client_file.path(), perms).unwrap();

        let config = Config {
            client: ClientConfig {
                token_file: Some(client_file.path().to_string_lossy().to_string()),
            },
            ..Default::default()
        };

        let result = config.validate_for_client();
        assert!(result.is_ok());
    }

    #[test]
    fn test_validate_for_worker_with_valid_token() {
        use std::fs;
        use tempfile::NamedTempFile;

        let worker_file = NamedTempFile::new().unwrap();
        fs::write(worker_file.path(), "worker_token_32_characters_minimum").unwrap();
        let mut perms = worker_file.as_file().metadata().unwrap().permissions();
        perms.set_mode(0o600);
        fs::set_permissions(worker_file.path(), perms).unwrap();

        let config = Config {
            worker: WorkerConfig {
                token_file: Some(worker_file.path().to_string_lossy().to_string()),
            },
            ..Default::default()
        };

        let result = config.validate_for_worker();
        assert!(result.is_ok());
    }

    #[test]
    fn test_to_broker_config_missing_client_tokens() {
        let config = Config {
            security: SecurityConfig {
                client_tokens_file: None,
                worker_tokens_file: None,
            },
            ..Default::default()
        };

        let result = config.to_broker_config();
        assert!(result.is_err());
        assert!(result
            .unwrap_err()
            .to_string()
            .contains("No client tokens file configured"));
    }

    #[test]
    fn test_to_broker_config_missing_worker_tokens() {
        use std::fs;
        use tempfile::NamedTempFile;

        let client_file = NamedTempFile::new().unwrap();
        fs::write(client_file.path(), "client_token_32_characters_minimum").unwrap();
        let mut perms = client_file.as_file().metadata().unwrap().permissions();
        perms.set_mode(0o600);
        fs::set_permissions(client_file.path(), perms).unwrap();

        let config = Config {
            security: SecurityConfig {
                client_tokens_file: Some(client_file.path().to_string_lossy().to_string()),
                worker_tokens_file: None,
            },
            ..Default::default()
        };

        let result = config.to_broker_config();
        assert!(result.is_err());
        assert!(result
            .unwrap_err()
            .to_string()
            .contains("No worker tokens file configured"));
    }

    #[test]
    fn test_to_worker_config_with_command_configs() {
        use std::fs;
        use tempfile::NamedTempFile;

        let worker_file = NamedTempFile::new().unwrap();
        fs::write(worker_file.path(), "worker_token_32_characters_minimum").unwrap();
        let mut perms = worker_file.as_file().metadata().unwrap().permissions();
        perms.set_mode(0o600);
        fs::set_permissions(worker_file.path(), perms).unwrap();

        let config = Config {
            worker: WorkerConfig {
                token_file: Some(worker_file.path().to_string_lossy().to_string()),
            },
            exec: ExecConfig {
                command_configs: vec![CommandConfigToml {
                    command: "echo".to_string(),
                    allow_args: true,
                    allowed_args: Some(vec!["hello".to_string()]),
                    max_args: Some(1),
                }],
                ..Default::default()
            },
            ..Default::default()
        };

        let worker_config = config.to_worker_config("test-agent".to_string()).unwrap();
        assert_eq!(worker_config.exec.allowed_commands.len(), 1);
        assert_eq!(worker_config.exec.allowed_commands[0].command, "echo");
        assert!(worker_config.exec.allowed_commands[0].allow_args);
        assert_eq!(
            worker_config.exec.allowed_commands[0].allowed_args,
            Some(vec!["hello".to_string()])
        );
        assert_eq!(worker_config.exec.allowed_commands[0].max_args, Some(1));
    }

    #[test]
    fn test_to_worker_config_missing_token_file() {
        let config = Config {
            worker: WorkerConfig { token_file: None },
            ..Default::default()
        };

        let result = config.to_worker_config("test-agent".to_string());
        assert!(result.is_err());
        assert!(result
            .unwrap_err()
            .to_string()
            .contains("No worker token file configured"));
    }

    #[test]
    fn test_to_client_config_missing_token_file() {
        let config = Config {
            client: ClientConfig { token_file: None },
            ..Default::default()
        };

        let result = config.to_client_config("test-agent".to_string());
        assert!(result.is_err());
        assert!(result
            .unwrap_err()
            .to_string()
            .contains("No client token file configured"));
    }

    #[test]
    fn test_validate_for_broker_invalid_client_tokens() {
        use std::fs;
        use tempfile::NamedTempFile;

        // Create invalid client token file (wrong permissions)
        let client_file = NamedTempFile::new().unwrap();
        fs::write(client_file.path(), "client_token_32_characters_minimum").unwrap();
        let mut perms = client_file.as_file().metadata().unwrap().permissions();
        perms.set_mode(0o644); // Wrong permissions
        fs::set_permissions(client_file.path(), perms).unwrap();

        // Create valid worker token file
        let worker_file = NamedTempFile::new().unwrap();
        fs::write(worker_file.path(), "worker_token_32_characters_minimum").unwrap();
        let mut perms = worker_file.as_file().metadata().unwrap().permissions();
        perms.set_mode(0o600);
        fs::set_permissions(worker_file.path(), perms).unwrap();

        let config = Config {
            security: SecurityConfig {
                client_tokens_file: Some(client_file.path().to_string_lossy().to_string()),
                worker_tokens_file: Some(worker_file.path().to_string_lossy().to_string()),
            },
            ..Default::default()
        };

        let result = config.validate_for_broker();
        assert!(result.is_err());
        assert!(result
            .unwrap_err()
            .to_string()
            .contains("Failed to load client tokens"));
    }

    #[test]
    fn test_validate_for_broker_invalid_worker_tokens() {
        use std::fs;
        use tempfile::NamedTempFile;

        // Create valid client token file
        let client_file = NamedTempFile::new().unwrap();
        fs::write(client_file.path(), "client_token_32_characters_minimum").unwrap();
        let mut perms = client_file.as_file().metadata().unwrap().permissions();
        perms.set_mode(0o600);
        fs::set_permissions(client_file.path(), perms).unwrap();

        // Create invalid worker token file (wrong permissions)
        let worker_file = NamedTempFile::new().unwrap();
        fs::write(worker_file.path(), "worker_token_32_characters_minimum").unwrap();
        let mut perms = worker_file.as_file().metadata().unwrap().permissions();
        perms.set_mode(0o644); // Wrong permissions
        fs::set_permissions(worker_file.path(), perms).unwrap();

        let config = Config {
            security: SecurityConfig {
                client_tokens_file: Some(client_file.path().to_string_lossy().to_string()),
                worker_tokens_file: Some(worker_file.path().to_string_lossy().to_string()),
            },
            ..Default::default()
        };

        let result = config.validate_for_broker();
        assert!(result.is_err());
        assert!(result
            .unwrap_err()
            .to_string()
            .contains("Failed to load worker tokens"));
    }
}
