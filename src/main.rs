mod broker;
mod client;
mod config;
mod protocol;
mod utils;
mod worker;

use clap::{Parser, Subcommand};
use std::{collections::HashMap, process};
use tracing::{error, info, Level};
use tracing_subscriber::FmtSubscriber;

fn parse_log_level(log_level_str: &str) -> Level {
    match log_level_str.to_lowercase().as_str() {
        "trace" => Level::TRACE,
        "debug" => Level::DEBUG,
        "info" => Level::INFO,
        "warn" => Level::WARN,
        "error" => Level::ERROR,
        _ => Level::INFO,
    }
}

#[derive(Parser)]
#[command(name = "rendez-vous-exec")]
#[command(about = "A small remote exec over WebSockets")]
#[command(version = "0.1.0")]
struct Cli {
    #[command(subcommand)]
    command: Commands,

    /// Configuration file path
    #[arg(short, long)]
    config: Option<String>,

    /// Log level (trace, debug, info, warn, error)
    #[arg(long)]
    log_level: Option<String>,
}

#[derive(Subcommand)]
enum Commands {
    /// Run as broker
    Broker {
        /// Override listen address
        #[arg(long)]
        listen: Option<String>,
    },
    /// Run as worker
    Worker {
        /// Broker URL
        #[arg(long)]
        broker: Option<String>,
        /// Authentication token
        #[arg(long)]
        token: Option<String>,
        /// Job category to handle
        #[arg(long)]
        job_category: Option<String>,
    },
    /// Run as client (one-shot)
    Client {
        /// Broker URL
        #[arg(long)]
        broker: Option<String>,
        /// Authentication token
        #[arg(long)]
        token: Option<String>,
        /// Job category to request
        #[arg(long)]
        job_category: Option<String>,
        /// Working directory
        #[arg(long)]
        cwd: Option<String>,
        /// Environment variables (KEY=VALUE)
        #[arg(long, value_name = "KEY=VALUE")]
        env: Vec<String>,
        /// Read stdin and send to process
        #[arg(long)]
        stdin: bool,
        /// Enable verbose logging (info level)
        #[arg(short, long)]
        verbose: bool,
        /// Command and arguments
        #[arg(last = true)]
        command: Vec<String>,
    },
    /// Run as client (interactive)
    Interactive {
        /// Broker URL
        #[arg(long)]
        broker: Option<String>,
        /// Authentication token
        #[arg(long)]
        token: Option<String>,
        /// Job category to request
        #[arg(long)]
        job_category: Option<String>,
        /// Working directory
        #[arg(long)]
        cwd: Option<String>,
        /// Environment variables (KEY=VALUE)
        #[arg(long, value_name = "KEY=VALUE")]
        env: Vec<String>,
        /// Enable verbose logging (info level)
        #[arg(short, long)]
        verbose: bool,
        /// Command and arguments
        #[arg(last = true)]
        command: Vec<String>,
    },
    /// Generate example configuration file
    GenConfig {
        /// Output file path
        #[arg(short, long, default_value = "rendez-vous-exec.toml")]
        output: String,
    },
}

#[tokio::main]
async fn main() {
    let cli = Cli::parse();

    // Determine log level based on command and flags
    let log_level = match &cli.command {
        Commands::Client { verbose, .. } | Commands::Interactive { verbose, .. } => {
            if let Some(level) = &cli.log_level {
                parse_log_level(level)
            } else if *verbose {
                Level::INFO
            } else {
                Level::ERROR // Default for client modes
            }
        }
        _ => {
            // Broker, Worker, GenConfig default to info
            parse_log_level(cli.log_level.as_deref().unwrap_or("info"))
        }
    };

    // Initialize logging
    let subscriber = FmtSubscriber::builder().with_max_level(log_level).finish();
    tracing::subscriber::set_global_default(subscriber).expect("setting default subscriber failed");

    // Load configuration
    let config = if let Some(config_path) = cli.config {
        match config::Config::load_from_file(&config_path) {
            Ok(config) => config,
            Err(e) => {
                error!("Failed to load config from {}: {}", config_path, e);
                process::exit(1);
            }
        }
    } else {
        config::Config::default()
    };

    let result = match cli.command {
        Commands::Broker { listen } => {
            if let Err(e) = config.validate_for_broker() {
                error!("Broker configuration validation failed: {}", e);
                process::exit(1);
            }

            let mut broker_config = match config.to_broker_config() {
                Ok(config) => config,
                Err(e) => {
                    error!("Failed to load broker configuration: {}", e);
                    process::exit(1);
                }
            };
            if let Some(addr) = listen {
                broker_config.listen_addr = addr;
            }

            info!("Starting broker on {}", broker_config.listen_addr);
            broker::run_broker(broker_config).await
        }

        Commands::Worker {
            broker,
            token,
            job_category,
        } => {
            let mut worker_config =
                match config.to_worker_config("rendez-vous-exec-worker/0.1.0".to_string()) {
                    Ok(config) => config,
                    Err(e) => {
                        error!("Failed to create worker configuration: {}", e);
                        process::exit(1);
                    }
                };

            if let Some(broker_url) = broker {
                worker_config.broker_url = if broker_url.contains("/ws/worker") {
                    broker_url
                } else if broker_url.ends_with('/') {
                    format!("{}ws/worker", broker_url)
                } else {
                    format!("{}/ws/worker", broker_url)
                };
            }

            if let Some(t) = token {
                worker_config.token = t;
            }

            if let Some(cat) = job_category {
                worker_config.job_category = cat;
            }

            if let Err(e) = config.validate_for_worker() {
                error!("Worker configuration validation failed: {}", e);
                process::exit(1);
            }

            info!(
                "Starting worker for category: {}",
                worker_config.job_category
            );
            worker::run_worker(worker_config).await
        }

        Commands::Client {
            broker,
            token,
            job_category,
            cwd,
            env,
            stdin,
            verbose: _,
            command,
        } => {
            if command.is_empty() {
                error!("Command is required");
                process::exit(1);
            }

            let mut client_config =
                match config.to_client_config("rendez-vous-exec-client/0.1.0".to_string()) {
                    Ok(config) => config,
                    Err(e) => {
                        error!("Failed to create client configuration: {}", e);
                        process::exit(1);
                    }
                };

            if let Some(broker_url) = broker {
                client_config.broker_url = if broker_url.contains("/ws/client") {
                    broker_url
                } else if broker_url.ends_with('/') {
                    format!("{}ws/client", broker_url)
                } else {
                    format!("{}/ws/client", broker_url)
                };
            }

            if let Some(t) = token {
                client_config.token = t;
            }

            if let Some(cat) = job_category {
                client_config.job_category = cat;
            }

            if let Err(e) = config.validate_for_client() {
                error!("Client configuration validation failed: {}", e);
                process::exit(1);
            }

            // Parse environment variables
            let mut env_map = HashMap::new();
            for env_var in env {
                if let Some((key, value)) = env_var.split_once('=') {
                    env_map.insert(key.to_string(), value.to_string());
                } else {
                    error!("Invalid environment variable format: {}", env_var);
                    process::exit(1);
                }
            }

            // Signal real-time stdin streaming if requested
            let stdin_data = if stdin {
                // Use special marker to signal real-time stdin streaming
                Some(client::REALTIME_STDIN_MARKER.to_vec())
            } else {
                None
            };

            let job = client::JobRequest {
                argv: command,
                env: env_map,
                cwd,
                stdin_data,
            };

            match client::run_client(client_config, job).await {
                Ok(exit_code) => {
                    process::exit(exit_code);
                }
                Err(e) => {
                    error!("Client failed: {}", e);
                    process::exit(1);
                }
            }
        }

        Commands::Interactive {
            broker,
            token,
            job_category,
            cwd,
            env,
            verbose: _,
            command,
        } => {
            if command.is_empty() {
                error!("Command is required");
                process::exit(1);
            }

            let mut client_config =
                match config.to_client_config("rendez-vous-exec-client/0.1.0".to_string()) {
                    Ok(config) => config,
                    Err(e) => {
                        error!("Failed to create client configuration: {}", e);
                        process::exit(1);
                    }
                };

            if let Some(broker_url) = broker {
                client_config.broker_url = if broker_url.contains("/ws/client") {
                    broker_url
                } else if broker_url.ends_with('/') {
                    format!("{}ws/client", broker_url)
                } else {
                    format!("{}/ws/client", broker_url)
                };
            }

            if let Some(t) = token {
                client_config.token = t;
            }

            if let Some(cat) = job_category {
                client_config.job_category = cat;
            }

            if let Err(e) = config.validate_for_client() {
                error!("Client configuration validation failed: {}", e);
                process::exit(1);
            }

            // Parse environment variables
            let mut env_map = HashMap::new();
            for env_var in env {
                if let Some((key, value)) = env_var.split_once('=') {
                    env_map.insert(key.to_string(), value.to_string());
                } else {
                    error!("Invalid environment variable format: {}", env_var);
                    process::exit(1);
                }
            }

            // Create job request for interactive mode (real-time stdin)
            let job = client::JobRequest {
                argv: command,
                env: env_map,
                cwd,
                stdin_data: Some(client::REALTIME_STDIN_MARKER.to_vec()),
            };

            match client::run_client(client_config, job).await {
                Ok(exit_code) => {
                    process::exit(exit_code);
                }
                Err(e) => {
                    error!("Interactive client failed: {}", e);
                    process::exit(1);
                }
            }
        }

        Commands::GenConfig { output } => {
            let config = config::Config::default();
            match config.save_to_file(&output) {
                Ok(()) => {
                    info!("Generated example configuration at: {}", output);
                    Ok(())
                }
                Err(e) => {
                    error!("Failed to generate config: {}", e);
                    process::exit(1);
                }
            }
        }
    };

    if let Err(e) = result {
        error!("Application error: {}", e);
        process::exit(1);
    }
}
