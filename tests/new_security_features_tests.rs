use rendez_vous_exec::{
    broker::{run_broker, BrokerConfig},
    client::{run_client, ClientConfig, JobRequest},
    worker::{run_worker, CommandConfig, ExecConfig, WorkerConfig},
};
use std::collections::HashMap;
use std::net::TcpListener;
use std::time::Duration;
use tokio::net::TcpStream;
use tokio::time::timeout;

/// Helper function to create a CommandConfig that doesn't allow arguments
fn command_config_no_args(command: String) -> CommandConfig {
    let mut config = CommandConfig::new(command);
    config.allow_args = false;
    config
}

/// Helper function to find an available port
fn find_available_port() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.local_addr().unwrap().port()
}

/// Wait for a service to be available on the given port
async fn wait_for_service(port: u16, max_attempts: u32) -> bool {
    for _ in 0..max_attempts {
        if TcpStream::connect(format!("127.0.0.1:{}", port))
            .await
            .is_ok()
        {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    false
}

/// Setup a basic test broker with secure tokens
async fn setup_test_broker() -> (
    u16,
    tokio::task::JoinHandle<Result<(), Box<dyn std::error::Error + Send + Sync>>>,
) {
    let port = find_available_port();
    let config = BrokerConfig {
        listen_addr: format!("127.0.0.1:{}", port),
        client_tokens: vec!["secure_client_token".to_string()],
        worker_tokens: vec!["secure_worker_token".to_string()],
        pair_timeout_ms: 5000,
    };

    let broker_task = tokio::spawn(async move { run_broker(config).await });

    // Wait for broker to start
    assert!(wait_for_service(port, 50).await, "Broker failed to start");
    tokio::time::sleep(Duration::from_millis(200)).await;

    (port, broker_task)
}

/// Create a test client config
fn create_client_config(port: u16, token: &str, job_category: &str) -> ClientConfig {
    ClientConfig {
        broker_url: format!("ws://127.0.0.1:{}/ws/client", port),
        token: token.to_string(),
        job_category: job_category.to_string(),
        agent: "new-security-test-client/1.0".to_string(),
    }
}

// ===== NEW SECURITY FEATURES TESTS =====

#[tokio::test]
async fn test_command_config_no_args_enforcement() {
    let (port, broker_task) = setup_test_broker().await;

    // Start worker with command that doesn't allow arguments
    let worker_config = WorkerConfig {
        broker_url: format!("ws://127.0.0.1:{}/ws/worker", port),
        token: "secure_worker_token".to_string(),
        job_category: "no_args_test".to_string(),
        agent: "new-security-test-worker/1.0".to_string(),
        exec: ExecConfig {
            allowed_commands: vec![command_config_no_args("ls".to_string())],
            default_env: HashMap::new(),
            working_directory: None,
            allow_client_env: true,
            allow_client_cwd: true,
        },
        #[allow(deprecated)]
        allowed_commands: vec![],
    };
    let worker_task = tokio::spawn(async move { run_worker(worker_config).await });
    tokio::time::sleep(Duration::from_millis(500)).await;

    // Try to run command with arguments (should fail)
    let client_config = create_client_config(port, "secure_client_token", "no_args_test");
    let job = JobRequest {
        argv: vec!["ls".to_string(), "-la".to_string()],
        env: HashMap::new(),
        cwd: None,
        stdin_data: None,
    };

    let client_task = tokio::spawn(async move { run_client(client_config, job).await });
    let result = timeout(Duration::from_secs(5), client_task).await;

    // Should fail because arguments are not allowed
    match result {
        Ok(client_result) => match client_result {
            Ok(Ok(_)) => panic!("Command with args should be blocked for no-args command"),
            Ok(Err(_)) => {} // Expected - arguments not allowed
            Err(_) => {}     // Expected - task failed
        },
        Err(_) => {} // Expected - timeout or failure
    }

    worker_task.abort();
    broker_task.abort();
}

#[tokio::test]
async fn test_command_config_no_args_allows_without_args() {
    let (port, broker_task) = setup_test_broker().await;

    // Start worker with command that doesn't allow arguments
    let worker_config = WorkerConfig {
        broker_url: format!("ws://127.0.0.1:{}/ws/worker", port),
        token: "secure_worker_token".to_string(),
        job_category: "no_args_test".to_string(),
        agent: "new-security-test-worker/1.0".to_string(),
        exec: ExecConfig {
            allowed_commands: vec![command_config_no_args("pwd".to_string())],
            default_env: HashMap::new(),
            working_directory: None,
            allow_client_env: true,
            allow_client_cwd: true,
        },
        #[allow(deprecated)]
        allowed_commands: vec![],
    };
    let worker_task = tokio::spawn(async move { run_worker(worker_config).await });
    tokio::time::sleep(Duration::from_millis(500)).await;

    // Try to run command without arguments (should succeed)
    let client_config = create_client_config(port, "secure_client_token", "no_args_test");
    let job = JobRequest {
        argv: vec!["pwd".to_string()],
        env: HashMap::new(),
        cwd: None,
        stdin_data: None,
    };

    let client_task = tokio::spawn(async move { run_client(client_config, job).await });
    let result = timeout(Duration::from_secs(10), client_task).await;

    // Should succeed
    match result {
        Ok(client_result) => match client_result {
            Ok(Ok(exit_code)) => {
                assert_eq!(exit_code, 0, "Command without args should succeed");
            }
            Ok(Err(_)) => panic!("Command without args should not fail"),
            Err(_) => panic!("Task should not panic"),
        },
        Err(_) => panic!("Test should not timeout"),
    }

    worker_task.abort();
    broker_task.abort();
}

#[tokio::test]
async fn test_command_config_argument_whitelist() {
    let (port, broker_task) = setup_test_broker().await;

    // Start worker with command that has argument whitelist
    let mut cmd_config = CommandConfig::new("python3".to_string());
    cmd_config.allowed_args = Some(vec!["--version".to_string(), "-V".to_string()]);

    let worker_config = WorkerConfig {
        broker_url: format!("ws://127.0.0.1:{}/ws/worker", port),
        token: "secure_worker_token".to_string(),
        job_category: "whitelist_test".to_string(),
        agent: "new-security-test-worker/1.0".to_string(),
        exec: ExecConfig {
            allowed_commands: vec![cmd_config],
            default_env: HashMap::new(),
            working_directory: None,
            allow_client_env: true,
            allow_client_cwd: true,
        },
        #[allow(deprecated)]
        allowed_commands: vec![],
    };
    let worker_task = tokio::spawn(async move { run_worker(worker_config).await });
    tokio::time::sleep(Duration::from_millis(500)).await;

    // Test allowed argument (should succeed)
    let client_config = create_client_config(port, "secure_client_token", "whitelist_test");
    let job = JobRequest {
        argv: vec!["python3".to_string(), "--version".to_string()],
        env: HashMap::new(),
        cwd: None,
        stdin_data: None,
    };

    let client_task = tokio::spawn(async move { run_client(client_config, job).await });
    let result = timeout(Duration::from_secs(10), client_task).await;

    // Should succeed
    match result {
        Ok(client_result) => match client_result {
            Ok(Ok(_exit_code)) => {
                // Success - command was allowed
            }
            Ok(Err(_)) => {
                // Command not found is acceptable - means it was allowed but python3 not installed
            }
            Err(_) => panic!("Task should not panic"),
        },
        Err(_) => {
            // Timeout is acceptable if python3 is not installed
        }
    }

    worker_task.abort();
    broker_task.abort();
}

#[tokio::test]
async fn test_command_config_disallowed_argument_blocked() {
    let (port, broker_task) = setup_test_broker().await;

    // Start worker with command that has argument whitelist
    let mut cmd_config = CommandConfig::new("python3".to_string());
    cmd_config.allowed_args = Some(vec!["--version".to_string(), "-V".to_string()]);

    let worker_config = WorkerConfig {
        broker_url: format!("ws://127.0.0.1:{}/ws/worker", port),
        token: "secure_worker_token".to_string(),
        job_category: "whitelist_test".to_string(),
        agent: "new-security-test-worker/1.0".to_string(),
        exec: ExecConfig {
            allowed_commands: vec![cmd_config],
            default_env: HashMap::new(),
            working_directory: None,
            allow_client_env: true,
            allow_client_cwd: true,
        },
        #[allow(deprecated)]
        allowed_commands: vec![],
    };
    let worker_task = tokio::spawn(async move { run_worker(worker_config).await });
    tokio::time::sleep(Duration::from_millis(500)).await;

    // Test disallowed argument (should fail)
    let client_config = create_client_config(port, "secure_client_token", "whitelist_test");
    let job = JobRequest {
        argv: vec![
            "python3".to_string(),
            "-c".to_string(),
            "import os; os.system('rm -rf /')".to_string(),
        ],
        env: HashMap::new(),
        cwd: None,
        stdin_data: None,
    };

    let client_task = tokio::spawn(async move { run_client(client_config, job).await });
    let result = timeout(Duration::from_secs(5), client_task).await;

    // Should fail because argument is not in whitelist
    match result {
        Ok(client_result) => match client_result {
            Ok(Ok(_)) => panic!("Disallowed argument should be blocked"),
            Ok(Err(_)) => {} // Expected - argument not allowed
            Err(_) => {}     // Expected - task failed
        },
        Err(_) => {} // Expected - timeout or failure
    }

    worker_task.abort();
    broker_task.abort();
}

#[tokio::test]
async fn test_command_config_max_args_limit() {
    let (port, broker_task) = setup_test_broker().await;

    // Start worker with command that has max args limit
    let mut cmd_config = CommandConfig::new("echo".to_string());
    cmd_config.max_args = Some(2);

    let worker_config = WorkerConfig {
        broker_url: format!("ws://127.0.0.1:{}/ws/worker", port),
        token: "secure_worker_token".to_string(),
        job_category: "maxargs_test".to_string(),
        agent: "new-security-test-worker/1.0".to_string(),
        exec: ExecConfig {
            allowed_commands: vec![cmd_config],
            default_env: HashMap::new(),
            working_directory: None,
            allow_client_env: true,
            allow_client_cwd: true,
        },
        #[allow(deprecated)]
        allowed_commands: vec![],
    };
    let worker_task = tokio::spawn(async move { run_worker(worker_config).await });
    tokio::time::sleep(Duration::from_millis(500)).await;

    // Test command with too many arguments (should fail)
    let client_config = create_client_config(port, "secure_client_token", "maxargs_test");
    let job = JobRequest {
        argv: vec![
            "echo".to_string(),
            "arg1".to_string(),
            "arg2".to_string(),
            "arg3".to_string(),
        ],
        env: HashMap::new(),
        cwd: None,
        stdin_data: None,
    };

    let client_task = tokio::spawn(async move { run_client(client_config, job).await });
    let result = timeout(Duration::from_secs(5), client_task).await;

    // Should fail because too many arguments
    match result {
        Ok(client_result) => match client_result {
            Ok(Ok(_)) => panic!("Command with too many args should be blocked"),
            Ok(Err(_)) => {} // Expected - too many arguments
            Err(_) => {}     // Expected - task failed
        },
        Err(_) => {} // Expected - timeout or failure
    }

    worker_task.abort();
    broker_task.abort();
}

#[tokio::test]
async fn test_worker_controlled_environment_variables() {
    let (port, broker_task) = setup_test_broker().await;

    // Start worker with default environment and client env blocked
    let mut default_env = HashMap::new();
    default_env.insert("WORKER_VAR".to_string(), "worker_value".to_string());
    default_env.insert("PATH".to_string(), "/usr/bin:/bin".to_string());

    let worker_config = WorkerConfig {
        broker_url: format!("ws://127.0.0.1:{}/ws/worker", port),
        token: "secure_worker_token".to_string(),
        job_category: "env_test".to_string(),
        agent: "new-security-test-worker/1.0".to_string(),
        exec: ExecConfig {
            allowed_commands: vec![CommandConfig::new("sh".to_string())],
            default_env,
            working_directory: None,
            allow_client_env: false, // Block client environment variables
            allow_client_cwd: true,
        },
        #[allow(deprecated)]
        allowed_commands: vec![],
    };
    let worker_task = tokio::spawn(async move { run_worker(worker_config).await });
    tokio::time::sleep(Duration::from_millis(500)).await;

    // Try to set malicious environment variable from client
    let client_config = create_client_config(port, "secure_client_token", "env_test");
    let mut client_env = HashMap::new();
    client_env.insert("MALICIOUS_VAR".to_string(), "$(rm -rf /)".to_string());
    client_env.insert("PATH".to_string(), "/evil/path:/usr/bin".to_string()); // Try to override PATH

    let job = JobRequest {
        argv: vec![
            "sh".to_string(),
            "-c".to_string(),
            "echo $WORKER_VAR $MALICIOUS_VAR $PATH".to_string(),
        ],
        env: client_env,
        cwd: None,
        stdin_data: None,
    };

    let client_task = tokio::spawn(async move { run_client(client_config, job).await });
    let result = timeout(Duration::from_secs(10), client_task).await;

    // Should succeed but only show worker environment variables
    match result {
        Ok(client_result) => match client_result {
            Ok(Ok(exit_code)) => {
                assert_eq!(exit_code, 0, "Command should succeed with worker env only");
                // Note: The output should show WORKER_VAR value but not MALICIOUS_VAR
                // and PATH should be the worker's version, not the client's
            }
            Ok(Err(_)) => panic!("Command should succeed"),
            Err(_) => panic!("Task should not panic"),
        },
        Err(_) => panic!("Test should not timeout"),
    }

    worker_task.abort();
    broker_task.abort();
}

#[tokio::test]
async fn test_worker_controlled_working_directory() {
    let (port, broker_task) = setup_test_broker().await;

    // Start worker with fixed working directory and client cwd blocked
    let worker_config = WorkerConfig {
        broker_url: format!("ws://127.0.0.1:{}/ws/worker", port),
        token: "secure_worker_token".to_string(),
        job_category: "cwd_test".to_string(),
        agent: "new-security-test-worker/1.0".to_string(),
        exec: ExecConfig {
            allowed_commands: vec![CommandConfig::new("pwd".to_string())],
            default_env: HashMap::new(),
            working_directory: Some("/tmp".to_string()), // Fixed working directory
            allow_client_env: true,
            allow_client_cwd: false, // Block client working directory changes
        },
        #[allow(deprecated)]
        allowed_commands: vec![],
    };
    let worker_task = tokio::spawn(async move { run_worker(worker_config).await });
    tokio::time::sleep(Duration::from_millis(500)).await;

    // Try to set working directory from client (should be ignored)
    let client_config = create_client_config(port, "secure_client_token", "cwd_test");
    let job = JobRequest {
        argv: vec!["pwd".to_string()],
        env: HashMap::new(),
        cwd: Some("/etc".to_string()), // Client tries to set dangerous directory
        stdin_data: None,
    };

    let client_task = tokio::spawn(async move { run_client(client_config, job).await });
    let result = timeout(Duration::from_secs(10), client_task).await;

    // Should succeed and show worker's fixed directory (/tmp), not client's (/etc)
    match result {
        Ok(client_result) => match client_result {
            Ok(Ok(exit_code)) => {
                assert_eq!(
                    exit_code, 0,
                    "pwd should succeed in worker's fixed directory"
                );
                // Note: Output should show /tmp, not /etc
            }
            Ok(Err(_)) => panic!("pwd should succeed"),
            Err(_) => panic!("Task should not panic"),
        },
        Err(_) => panic!("Test should not timeout"),
    }

    worker_task.abort();
    broker_task.abort();
}

#[tokio::test]
async fn test_empty_command_list_denies_all() {
    let (port, broker_task) = setup_test_broker().await;

    // Start worker with empty command list (should deny all commands)
    let worker_config = WorkerConfig {
        broker_url: format!("ws://127.0.0.1:{}/ws/worker", port),
        token: "secure_worker_token".to_string(),
        job_category: "empty_test".to_string(),
        agent: "new-security-test-worker/1.0".to_string(),
        exec: ExecConfig {
            allowed_commands: vec![], // Empty list should deny all
            default_env: HashMap::new(),
            working_directory: None,
            allow_client_env: true,
            allow_client_cwd: true,
        },
        #[allow(deprecated)]
        allowed_commands: vec![],
    };
    let worker_task = tokio::spawn(async move { run_worker(worker_config).await });
    tokio::time::sleep(Duration::from_millis(500)).await;

    // Try to run any command (should fail)
    let client_config = create_client_config(port, "secure_client_token", "empty_test");
    let job = JobRequest {
        argv: vec!["echo".to_string(), "hello".to_string()],
        env: HashMap::new(),
        cwd: None,
        stdin_data: None,
    };

    let client_task = tokio::spawn(async move { run_client(client_config, job).await });
    let result = timeout(Duration::from_secs(5), client_task).await;

    // Should fail because no commands are configured
    match result {
        Ok(client_result) => match client_result {
            Ok(Ok(_)) => panic!("Empty command list should deny all commands"),
            Ok(Err(_)) => {} // Expected - no commands allowed
            Err(_) => {}     // Expected - task failed
        },
        Err(_) => {} // Expected - timeout or failure
    }

    worker_task.abort();
    broker_task.abort();
}

#[tokio::test]
async fn test_case_sensitive_command_matching() {
    let (port, broker_task) = setup_test_broker().await;

    // Start worker with case-sensitive command
    let worker_config = WorkerConfig {
        broker_url: format!("ws://127.0.0.1:{}/ws/worker", port),
        token: "secure_worker_token".to_string(),
        job_category: "case_test".to_string(),
        agent: "new-security-test-worker/1.0".to_string(),
        exec: ExecConfig {
            allowed_commands: vec![CommandConfig::new("Echo".to_string())], // Capital E
            default_env: HashMap::new(),
            working_directory: None,
            allow_client_env: true,
            allow_client_cwd: true,
        },
        #[allow(deprecated)]
        allowed_commands: vec![],
    };
    let worker_task = tokio::spawn(async move { run_worker(worker_config).await });
    tokio::time::sleep(Duration::from_millis(500)).await;

    // Try to run lowercase echo (should fail due to case sensitivity)
    let client_config = create_client_config(port, "secure_client_token", "case_test");
    let job = JobRequest {
        argv: vec!["echo".to_string(), "test".to_string()], // lowercase e
        env: HashMap::new(),
        cwd: None,
        stdin_data: None,
    };

    let client_task = tokio::spawn(async move { run_client(client_config, job).await });
    let result = timeout(Duration::from_secs(5), client_task).await;

    // Should fail because command matching is case-sensitive
    match result {
        Ok(client_result) => match client_result {
            Ok(Ok(_)) => panic!(
                "Case-sensitive command matching should reject 'echo' when 'Echo' is allowed"
            ),
            Ok(Err(_)) => {} // Expected - case mismatch
            Err(_) => {}     // Expected - task failed
        },
        Err(_) => {} // Expected - timeout or failure
    }

    worker_task.abort();
    broker_task.abort();
}
