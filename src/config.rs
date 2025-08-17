use serde::{Deserialize, Serialize};
use std::{collections::HashMap, path::Path};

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
    pub exec: ExecConfig,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ServerConfig {
    #[serde(default = "default_listen_addr")]
    pub listen_addr: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct SecurityConfig {
    pub client_tokens: Vec<String>,
    pub worker_tokens: Vec<String>,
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
    pub token: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JobConfig {
    #[serde(default = "default_job_category")]
    pub job_category: String,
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
    true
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
            token: String::new(),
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
    pub fn validate_for_broker(&self) -> Result<(), String> {
        if self.security.client_tokens.is_empty() {
            return Err("No client tokens configured. Please add client_tokens to your config file or set them via environment variables.".to_string());
        }
        if self.security.worker_tokens.is_empty() {
            return Err("No worker tokens configured. Please add worker_tokens to your config file or set them via environment variables.".to_string());
        }
        Ok(())
    }

    /// Validate the configuration for client usage
    pub fn validate_for_client(&self) -> Result<(), String> {
        if self.broker.token.is_empty() {
            return Err("No client token configured. Please set a token in your config file or via RENDEZ_VOUS_CLIENT_TOKEN environment variable.".to_string());
        }
        Ok(())
    }

    /// Validate the configuration for worker usage
    pub fn validate_for_worker(&self) -> Result<(), String> {
        if self.broker.token.is_empty() {
            return Err("No worker token configured. Please set a token in your config file or via RENDEZ_VOUS_WORKER_TOKEN environment variable.".to_string());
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

    pub fn to_broker_config(&self) -> crate::broker::BrokerConfig {
        crate::broker::BrokerConfig {
            listen_addr: self.server.listen_addr.clone(),
            client_tokens: self.security.client_tokens.clone(),
            worker_tokens: self.security.worker_tokens.clone(),
            pair_timeout_ms: self.limits.pair_timeout_ms,
        }
    }

    pub fn to_worker_config(&self, agent: String) -> crate::worker::WorkerConfig {
        let url = if self.broker.url.ends_with("/ws/worker") {
            self.broker.url.clone()
        } else if self.broker.url.ends_with('/') {
            format!("{}ws/worker", self.broker.url)
        } else {
            format!("{}/ws/worker", self.broker.url)
        };

        crate::worker::WorkerConfig {
            broker_url: url,
            token: self.broker.token.clone(),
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
        }
    }

    pub fn to_client_config(&self, agent: String) -> crate::client::ClientConfig {
        let url = if self.broker.url.ends_with("/ws/client") {
            self.broker.url.clone()
        } else if self.broker.url.ends_with('/') {
            format!("{}ws/client", self.broker.url)
        } else {
            format!("{}/ws/client", self.broker.url)
        };

        crate::client::ClientConfig {
            broker_url: url,
            token: self.broker.token.clone(),
            job_category: self.job.job_category.clone(),
            agent,
        }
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
        assert!(config.security.client_tokens.is_empty()); // No default tokens for security
        assert!(config.security.worker_tokens.is_empty()); // No default tokens for security
        assert_eq!(config.limits.pair_timeout_ms, 30000);
        assert_eq!(config.broker.url, "ws://localhost:8080");
        assert_eq!(config.broker.token, ""); // No default token for security
    }

    #[test]
    fn test_server_config_default() {
        let server_config = ServerConfig::default();
        assert_eq!(server_config.listen_addr, "0.0.0.0:8080");
    }

    #[test]
    fn test_security_config_default() {
        let security_config = SecurityConfig::default();
        assert!(security_config.client_tokens.is_empty()); // No default tokens for security
        assert!(security_config.worker_tokens.is_empty()); // No default tokens for security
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
        assert_eq!(broker_config.token, ""); // No default token for security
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
        assert_eq!(config.security.client_tokens, parsed.security.client_tokens);
        assert_eq!(config.security.worker_tokens, parsed.security.worker_tokens);
        assert_eq!(config.limits.pair_timeout_ms, parsed.limits.pair_timeout_ms);
        assert_eq!(config.broker.url, parsed.broker.url);
        assert_eq!(config.broker.token, parsed.broker.token);
    }

    #[test]
    fn test_config_custom_values() {
        let config = Config {
            server: ServerConfig {
                listen_addr: "127.0.0.1:9000".to_string(),
            },
            security: SecurityConfig {
                client_tokens: vec!["custom_client".to_string()],
                worker_tokens: vec!["custom_worker".to_string()],
            },
            limits: LimitsConfig {
                pair_timeout_ms: 60000,
            },
            broker: BrokerConnectionConfig {
                url: "wss://example.com/ws".to_string(),
                token: "secret_token".to_string(),
            },
            job: JobConfig {
                job_category: "ml".to_string(),
            },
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
        assert_eq!(parsed.security.client_tokens, vec!["custom_client"]);
        assert_eq!(parsed.security.worker_tokens, vec!["custom_worker"]);
        assert_eq!(parsed.limits.pair_timeout_ms, 60000);
        assert_eq!(parsed.broker.url, "wss://example.com/ws");
        assert_eq!(parsed.broker.token, "secret_token");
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
        let config = Config {
            server: ServerConfig {
                listen_addr: "127.0.0.1:8082".to_string(),
            },
            security: SecurityConfig {
                client_tokens: vec!["client1".to_string(), "client2".to_string()],
                worker_tokens: vec!["worker1".to_string()],
            },
            limits: LimitsConfig {
                pair_timeout_ms: 45000,
            },
            ..Default::default()
        };

        let broker_config = config.to_broker_config();

        assert_eq!(broker_config.listen_addr, "127.0.0.1:8082");
        assert_eq!(broker_config.client_tokens, vec!["client1", "client2"]);
        assert_eq!(broker_config.worker_tokens, vec!["worker1"]);
        assert_eq!(broker_config.pair_timeout_ms, 45000);
    }

    #[test]
    fn test_to_worker_config() {
        let config = Config {
            broker: BrokerConnectionConfig {
                url: "ws://broker.example.com".to_string(),
                token: "worker_secret".to_string(),
            },
            job: JobConfig {
                job_category: "compute".to_string(),
            },
            ..Default::default()
        };

        let worker_config = config.to_worker_config("test-worker/1.0".to_string());

        assert_eq!(
            worker_config.broker_url,
            "ws://broker.example.com/ws/worker"
        );
        assert_eq!(worker_config.token, "worker_secret");
        assert_eq!(worker_config.job_category, "compute");
        assert_eq!(worker_config.agent, "test-worker/1.0");
    }

    #[test]
    fn test_to_worker_config_with_existing_path() {
        let config = Config {
            broker: BrokerConnectionConfig {
                url: "ws://broker.example.com/ws/worker".to_string(),
                token: "worker_secret".to_string(),
            },
            job: JobConfig {
                job_category: "gpu".to_string(),
            },
            ..Default::default()
        };

        let worker_config = config.to_worker_config("test-worker/1.0".to_string());

        // Should not add another /ws/worker if already present
        assert_eq!(
            worker_config.broker_url,
            "ws://broker.example.com/ws/worker"
        );
        assert_eq!(worker_config.job_category, "gpu");
    }

    #[test]
    fn test_to_worker_config_with_trailing_slash() {
        let config = Config {
            broker: BrokerConnectionConfig {
                url: "ws://broker.example.com/".to_string(),
                token: "worker_secret".to_string(),
            },
            ..Default::default()
        };

        let worker_config = config.to_worker_config("test-worker/1.0".to_string());

        assert_eq!(
            worker_config.broker_url,
            "ws://broker.example.com/ws/worker"
        );
    }

    #[test]
    fn test_to_client_config() {
        let config = Config {
            broker: BrokerConnectionConfig {
                url: "ws://broker.example.com".to_string(),
                token: "client_secret".to_string(),
            },
            job: JobConfig {
                job_category: "data".to_string(),
            },
            ..Default::default()
        };

        let client_config = config.to_client_config("test-client/1.0".to_string());

        assert_eq!(
            client_config.broker_url,
            "ws://broker.example.com/ws/client"
        );
        assert_eq!(client_config.token, "client_secret");
        assert_eq!(client_config.job_category, "data");
        assert_eq!(client_config.agent, "test-client/1.0");
    }

    #[test]
    fn test_to_client_config_with_existing_path() {
        let config = Config {
            broker: BrokerConnectionConfig {
                url: "ws://broker.example.com/ws/client".to_string(),
                token: "client_secret".to_string(),
            },
            job: JobConfig {
                job_category: "analysis".to_string(),
            },
            ..Default::default()
        };

        let client_config = config.to_client_config("test-client/1.0".to_string());

        // Should not add another /ws/client if already present
        assert_eq!(
            client_config.broker_url,
            "ws://broker.example.com/ws/client"
        );
        assert_eq!(client_config.job_category, "analysis");
    }

    #[test]
    fn test_to_client_config_with_trailing_slash() {
        let config = Config {
            broker: BrokerConnectionConfig {
                url: "ws://broker.example.com/".to_string(),
                token: "client_secret".to_string(),
            },
            ..Default::default()
        };

        let client_config = config.to_client_config("test-client/1.0".to_string());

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
        assert!(config.security.client_tokens.is_empty()); // No default tokens for security
        assert!(config.security.worker_tokens.is_empty()); // No default tokens for security
        assert_eq!(config.limits.pair_timeout_ms, 30000);
        assert_eq!(config.broker.url, "ws://localhost:8080");
        assert_eq!(config.broker.token, ""); // No default token for security
    }
}
