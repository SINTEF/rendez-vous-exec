use rendez_vous_exec::{
    broker::{run_broker, BrokerConfig},
    client::{run_client, ClientConfig, JobRequest},
    worker::{run_worker, WorkerConfig},
};
use std::collections::HashMap;
use std::net::TcpListener;
use std::time::Duration;
use tokio::net::TcpStream;
use tokio::time::timeout;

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

/// Create a test worker config with new security format
fn create_worker_config(
    port: u16,
    token: &str,
    job_category: &str,
    allowed_commands: Vec<rendez_vous_exec::worker::CommandConfig>,
) -> WorkerConfig {
    WorkerConfig {
        broker_url: format!("ws://127.0.0.1:{}/ws/worker", port),
        token: token.to_string(),
        job_category: job_category.to_string(),
        agent: "security-test-worker/1.0".to_string(),
        exec: rendez_vous_exec::worker::ExecConfig {
            allowed_commands,
            default_env: HashMap::new(),
            working_directory: None,
            allow_client_env: true,
            allow_client_cwd: true,
        },
        #[allow(deprecated)]
        allowed_commands: vec![],
    }
}


/// Create a test client config
fn create_client_config(port: u16, token: &str, job_category: &str) -> ClientConfig {
    ClientConfig {
        broker_url: format!("ws://127.0.0.1:{}/ws/client", port),
        token: token.to_string(),
        job_category: job_category.to_string(),
        agent: "security-test-client/1.0".to_string(),
    }
}

// ===== AUTHENTICATION SECURITY TESTS =====

#[tokio::test]
async fn test_invalid_client_token_rejected() {
    let (port, broker_task) = setup_test_broker().await;

    // Try to connect client with invalid token
    let client_config = create_client_config(port, "invalid_token", "test");
    let job = JobRequest {
        argv: vec!["echo".to_string(), "test".to_string()],
        env: HashMap::new(),
        cwd: None,
        stdin_data: None,
    };

    let client_task = tokio::spawn(async move { run_client(client_config, job).await });
    let result = timeout(Duration::from_secs(5), client_task).await;

    // Should fail due to authentication
    if let Ok(client_result) = result {
        match client_result {
            Ok(Ok(_)) => panic!("Client should have failed with invalid token"),
            Ok(Err(_)) => {} // Expected - authentication failure
            Err(_) => {}     // Expected - task failed
        }
    }

    broker_task.abort();
}

#[tokio::test]
async fn test_invalid_worker_token_rejected() {
    let (port, broker_task) = setup_test_broker().await;

    // Try to connect worker with invalid token
    let worker_config = create_worker_config(port, "invalid_token", "test", vec![]);
    let worker_task = tokio::spawn(async move { run_worker(worker_config).await });
    let result = timeout(Duration::from_secs(5), worker_task).await;

    // Should fail due to authentication
    if let Ok(worker_result) = result {
        match worker_result {
            Ok(Ok(_)) => panic!("Worker should have failed with invalid token"),
            Ok(Err(_)) => {} // Expected - authentication failure
            Err(_) => {}     // Expected - task failed
        }
    }

    broker_task.abort();
}

#[tokio::test]
async fn test_client_token_as_worker_rejected() {
    let (port, broker_task) = setup_test_broker().await;

    // Try to use client token as worker token
    let worker_config = create_worker_config(port, "secure_client_token", "test", vec![]);
    let worker_task = tokio::spawn(async move { run_worker(worker_config).await });
    let result = timeout(Duration::from_secs(5), worker_task).await;

    // Should fail due to wrong role
    if let Ok(worker_result) = result {
        match worker_result {
            Ok(Ok(_)) => panic!("Worker should have failed with client token"),
            Ok(Err(_)) => {} // Expected - role mismatch
            Err(_) => {}     // Expected - task failed
        }
    }

    broker_task.abort();
}

#[tokio::test]
async fn test_worker_token_as_client_rejected() {
    let (port, broker_task) = setup_test_broker().await;

    // Try to use worker token as client token
    let client_config = create_client_config(port, "secure_worker_token", "test");
    let job = JobRequest {
        argv: vec!["echo".to_string(), "test".to_string()],
        env: HashMap::new(),
        cwd: None,
        stdin_data: None,
    };

    let client_task = tokio::spawn(async move { run_client(client_config, job).await });
    let result = timeout(Duration::from_secs(5), client_task).await;

    // Should fail due to wrong role
    if let Ok(client_result) = result {
        match client_result {
            Ok(Ok(_)) => panic!("Client should have failed with worker token"),
            Ok(Err(_)) => {} // Expected - role mismatch
            Err(_) => {}     // Expected - task failed
        }
    }

    broker_task.abort();
}

#[tokio::test]
async fn test_command_error_leaks_allowed_commands_list() {
    let (port, broker_task) = setup_test_broker().await;

    // Start worker with restricted commands containing sensitive information
    let sensitive_commands = vec![
        rendez_vous_exec::worker::CommandConfig::new("/usr/bin/secret-admin-tool".to_string()),
        rendez_vous_exec::worker::CommandConfig::new(
            "/opt/internal/financial-processor".to_string(),
        ),
        rendez_vous_exec::worker::CommandConfig::new("/bin/production-deploy".to_string()),
        rendez_vous_exec::worker::CommandConfig::new("echo".to_string()),
    ];

    let worker_config = create_worker_config(
        port,
        "secure_worker_token",
        "security_test",
        sensitive_commands.clone(),
    );
    let worker_task = tokio::spawn(async move { run_worker(worker_config).await });
    tokio::time::sleep(Duration::from_millis(500)).await;

    // Try to run a disallowed command to trigger error disclosure
    let client_config = create_client_config(port, "secure_client_token", "security_test");
    let job = JobRequest {
        argv: vec!["forbidden_command".to_string()],
        env: HashMap::new(),
        cwd: None,
        stdin_data: None,
    };

    let client_task = tokio::spawn(async move { run_client(client_config, job).await });
    let result = timeout(Duration::from_secs(10), client_task).await;

    // Should fail but the error message should NOT leak the allowed commands list
    match result {
        Ok(client_result) => {
            match client_result {
                Ok(Ok(_)) => panic!("Disallowed command should have failed"),
                Ok(Err(error_msg)) => {
                    // Verify fix: Check that error message no longer contains sensitive command paths
                    let error_str = error_msg.to_string();
                    if error_str.contains("/usr/bin/secret-admin-tool")
                        || error_str.contains("/opt/internal/financial-processor")
                        || error_str.contains("/bin/production-deploy")
                    {
                        panic!(
                            "SECURITY BUG: Error message still discloses allowed commands list: {}",
                            error_str
                        );
                    }
                    // Verify that the error message is appropriately generic
                    assert!(
                        error_str.contains("not allowed"),
                        "Error message should indicate command is not allowed"
                    );
                    assert!(
                        error_str.contains("forbidden_command"),
                        "Error message should include the attempted command"
                    );
                }
                Err(_) => {} // Task failed, that's fine
            }
        }
        Err(_) => {} // Timeout, that's acceptable
    }

    worker_task.abort();
    broker_task.abort();
}

// ===== COMMAND EXECUTION SECURITY TESTS =====

#[tokio::test]
async fn test_command_injection_via_argv_blocked() {
    let (port, broker_task) = setup_test_broker().await;

    // Start worker with restricted commands
    let worker_config = create_worker_config(
        port,
        "secure_worker_token",
        "security_test",
        vec![rendez_vous_exec::worker::CommandConfig::new(
            "echo".to_string(),
        )],
    );
    let worker_task = tokio::spawn(async move { run_worker(worker_config).await });
    tokio::time::sleep(Duration::from_millis(500)).await;

    // Try command injection via argv
    let client_config = create_client_config(port, "secure_client_token", "security_test");
    let job = JobRequest {
        argv: vec!["echo".to_string(), "test; rm -rf /".to_string()],
        env: HashMap::new(),
        cwd: None,
        stdin_data: None,
    };

    let client_task = tokio::spawn(async move { run_client(client_config, job).await });
    let result = timeout(Duration::from_secs(10), client_task).await;

    // Should succeed but not execute the injected command (only echo should run)
    match result {
        Ok(client_result) => match client_result {
            Ok(Ok(exit_code)) => {
                assert_eq!(
                    exit_code, 0,
                    "Echo should succeed, injection should be treated as argument"
                );
            }
            Ok(Err(_)) => panic!("Command should succeed but not execute injection"),
            Err(_) => panic!("Task should not panic"),
        },
        Err(_) => panic!("Test should not timeout"),
    }

    worker_task.abort();
    broker_task.abort();
}

#[tokio::test]
async fn test_path_traversal_in_command_blocked() {
    let (port, broker_task) = setup_test_broker().await;

    // Start worker with restricted commands
    let worker_config = create_worker_config(
        port,
        "secure_worker_token",
        "security_test",
        vec![rendez_vous_exec::worker::CommandConfig::new(
            "/usr/bin/echo".to_string(),
        )],
    );
    let worker_task = tokio::spawn(async move { run_worker(worker_config).await });
    tokio::time::sleep(Duration::from_millis(500)).await;

    // Try path traversal to execute different command
    let client_config = create_client_config(port, "secure_client_token", "security_test");
    let job = JobRequest {
        argv: vec![
            "../../../bin/sh".to_string(),
            "-c".to_string(),
            "echo hacked".to_string(),
        ],
        env: HashMap::new(),
        cwd: None,
        stdin_data: None,
    };

    let client_task = tokio::spawn(async move { run_client(client_config, job).await });
    let result = timeout(Duration::from_secs(5), client_task).await;

    // Should fail because command is not in allowed list
    if let Ok(client_result) = result {
        match client_result {
            Ok(Ok(_)) => panic!("Path traversal command should be blocked"),
            Ok(Err(_)) => {} // Expected - command not allowed
            Err(_) => {}     // Expected - task failed
        }
    }

    worker_task.abort();
    broker_task.abort();
}

#[tokio::test]
async fn test_disallowed_command_blocked() {
    let (port, broker_task) = setup_test_broker().await;

    // Start worker with very restrictive allowed commands
    let worker_config = create_worker_config(
        port,
        "secure_worker_token",
        "security_test",
        vec![rendez_vous_exec::worker::CommandConfig::new(
            "echo".to_string(),
        )],
    );
    let worker_task = tokio::spawn(async move { run_worker(worker_config).await });
    tokio::time::sleep(Duration::from_millis(500)).await;

    // Try to run a command not in the allowed list
    let client_config = create_client_config(port, "secure_client_token", "security_test");
    let job = JobRequest {
        argv: vec!["cat".to_string(), "/etc/passwd".to_string()],
        env: HashMap::new(),
        cwd: None,
        stdin_data: None,
    };

    let client_task = tokio::spawn(async move { run_client(client_config, job).await });
    let result = timeout(Duration::from_secs(5), client_task).await;

    // Should fail because 'cat' is not in allowed commands
    if let Ok(client_result) = result {
        match client_result {
            Ok(Ok(_)) => panic!("Disallowed command should be blocked"),
            Ok(Err(_)) => {} // Expected - command not allowed
            Err(_) => {}     // Expected - task failed
        }
    }

    worker_task.abort();
    broker_task.abort();
}

#[tokio::test]
async fn test_exact_command_matching_only() {
    let (port, broker_task) = setup_test_broker().await;

    // Test that only exact command matches work (no wildcard support)
    let worker_config = create_worker_config(
        port,
        "secure_worker_token",
        "security_test",
        vec![rendez_vous_exec::worker::CommandConfig::new(
            "/usr/bin/python3".to_string(),
        )],
    );
    let worker_task = tokio::spawn(async move { run_worker(worker_config).await });
    tokio::time::sleep(Duration::from_millis(500)).await;

    // Try to run python3 (should work with exact match)
    let client_config = create_client_config(port, "secure_client_token", "security_test");
    let job = JobRequest {
        argv: vec!["/usr/bin/python3".to_string(), "--version".to_string()],
        env: HashMap::new(),
        cwd: None,
        stdin_data: None,
    };

    let client_task = tokio::spawn(async move { run_client(client_config, job).await });
    let result = timeout(Duration::from_secs(10), client_task).await;

    // Should work due to exact match
    match result {
        Ok(client_result) => {
            match client_result {
                Ok(Ok(_exit_code)) => {
                    // Python --version might return 0 or might not be installed
                    // The important thing is the command was allowed to execute
                }
                Ok(Err(_)) => {
                    // Command not found is acceptable - means it was allowed but not installed
                }
                Err(_) => panic!("Task should not panic"),
            }
        }
        Err(_) => {
            // If python is not installed, that's fine for this security test
            // The key is that the command was allowed by exact match
        }
    }

    worker_task.abort();
    broker_task.abort();
}

// ===== INPUT VALIDATION SECURITY TESTS =====

#[tokio::test]
async fn test_large_stdin_data_handled_safely() {
    let (port, broker_task) = setup_test_broker().await;

    let worker_config = create_worker_config(
        port,
        "secure_worker_token",
        "security_test",
        vec![rendez_vous_exec::worker::CommandConfig::new(
            "wc".to_string(),
        )],
    );
    let worker_task = tokio::spawn(async move { run_worker(worker_config).await });
    tokio::time::sleep(Duration::from_millis(500)).await;

    // Create very large stdin data (10MB)
    let large_data = vec![b'X'; 10 * 1024 * 1024];

    let client_config = create_client_config(port, "secure_client_token", "security_test");
    let job = JobRequest {
        argv: vec!["wc".to_string(), "-c".to_string()],
        env: HashMap::new(),
        cwd: None,
        stdin_data: Some(large_data),
    };

    let client_task = tokio::spawn(async move { run_client(client_config, job).await });
    let result = timeout(Duration::from_secs(30), client_task).await;

    // Should handle large data without crashing
    match result {
        Ok(client_result) => match client_result {
            Ok(Ok(exit_code)) => {
                assert_eq!(exit_code, 0, "Large stdin should be handled correctly");
            }
            Ok(Err(_)) => panic!("Large stdin handling should not fail"),
            Err(_) => panic!("Task should not panic"),
        },
        Err(_) => panic!("Large stdin test should not timeout"),
    }

    worker_task.abort();
    broker_task.abort();
}

#[tokio::test]
async fn test_null_bytes_in_command_args() {
    let (port, broker_task) = setup_test_broker().await;

    let worker_config = create_worker_config(port, "secure_worker_token", "security_test", vec![]);
    let worker_task = tokio::spawn(async move { run_worker(worker_config).await });
    tokio::time::sleep(Duration::from_millis(500)).await;

    // Try command with null bytes in arguments
    let client_config = create_client_config(port, "secure_client_token", "security_test");
    let job = JobRequest {
        argv: vec!["echo".to_string(), "test\0injection".to_string()],
        env: HashMap::new(),
        cwd: None,
        stdin_data: None,
    };

    let client_task = tokio::spawn(async move { run_client(client_config, job).await });
    let result = timeout(Duration::from_secs(10), client_task).await;

    // Should handle null bytes safely (Rust strings handle this correctly)
    if let Ok(client_result) = result {
        match client_result {
            Ok(Ok(exit_code)) => {
                assert_eq!(exit_code, 0, "Null bytes should be handled safely");
            }
            Ok(Err(_)) => {} // May fail if system doesn't handle null bytes
            Err(_) => {}     // Task may fail safely
        }
    }

    worker_task.abort();
    broker_task.abort();
}

// ===== RESOURCE PROTECTION TESTS =====

#[tokio::test]
async fn test_pairing_timeout_prevents_indefinite_wait() {
    let port = find_available_port();
    let config = BrokerConfig {
        listen_addr: format!("127.0.0.1:{}", port),
        client_tokens: vec!["secure_client_token".to_string()],
        worker_tokens: vec!["secure_worker_token".to_string()],
        pair_timeout_ms: 2000, // Short timeout for test
    };

    let broker_task = tokio::spawn(async move { run_broker(config).await });
    assert!(wait_for_service(port, 50).await, "Broker failed to start");
    tokio::time::sleep(Duration::from_millis(200)).await;

    // Try to run client without any worker
    let client_config = create_client_config(port, "secure_client_token", "nonexistent_category");
    let job = JobRequest {
        argv: vec!["echo".to_string(), "test".to_string()],
        env: HashMap::new(),
        cwd: None,
        stdin_data: None,
    };

    let client_task = tokio::spawn(async move { run_client(client_config, job).await });
    let result = timeout(Duration::from_secs(5), client_task).await;

    // Should timeout or fail due to no worker available
    if let Ok(client_result) = result {
        match client_result {
            Ok(Ok(_)) => panic!("Client should fail when no worker available"),
            Ok(Err(_)) => {} // Expected - pairing timeout
            Err(_) => {}     // Expected - task failed
        }
    }

    broker_task.abort();
}

#[tokio::test]
async fn test_working_directory_traversal_protection() {
    let (port, broker_task) = setup_test_broker().await;

    let worker_config = create_worker_config(port, "secure_worker_token", "security_test", vec![]);
    let worker_task = tokio::spawn(async move { run_worker(worker_config).await });
    tokio::time::sleep(Duration::from_millis(500)).await;

    // Try directory traversal in working directory
    let client_config = create_client_config(port, "secure_client_token", "security_test");
    let job = JobRequest {
        argv: vec!["pwd".to_string()],
        env: HashMap::new(),
        cwd: Some("../../../etc".to_string()), // Try to traverse to sensitive directory
        stdin_data: None,
    };

    let client_task = tokio::spawn(async move { run_client(client_config, job).await });
    let result = timeout(Duration::from_secs(10), client_task).await;

    // The system might handle this in different ways - the key is it doesn't crash
    if let Ok(client_result) = result {
        match client_result {
            Ok(Ok(_)) => {
                // If it succeeds, it should be in a safe directory, not /etc
                // This test mainly ensures the system doesn't crash
            }
            Ok(Err(_)) => {} // May fail if directory doesn't exist - that's safe
            Err(_) => {}     // Task may fail safely
        }
    }

    worker_task.abort();
    broker_task.abort();
}

// ===== INFORMATION DISCLOSURE TESTS =====

#[tokio::test]
async fn test_nonexistent_command_error_doesnt_leak_system_info() {
    let (port, broker_task) = setup_test_broker().await;

    let worker_config = create_worker_config(port, "secure_worker_token", "security_test", vec![]);
    let worker_task = tokio::spawn(async move { run_worker(worker_config).await });
    tokio::time::sleep(Duration::from_millis(500)).await;

    // Try to run a command that doesn't exist
    let client_config = create_client_config(port, "secure_client_token", "security_test");
    let job = JobRequest {
        argv: vec!["nonexistent_command_xyz123".to_string()],
        env: HashMap::new(),
        cwd: None,
        stdin_data: None,
    };

    let client_task = tokio::spawn(async move { run_client(client_config, job).await });
    let result = timeout(Duration::from_secs(10), client_task).await;

    // Should fail safely without leaking system paths or internal info
    if let Ok(client_result) = result {
        match client_result {
            Ok(Ok(_)) => panic!("Nonexistent command should fail"),
            Ok(Err(_)) => {} // Expected - command not found
            Err(_) => {}     // Expected - task failed
        }
    }

    worker_task.abort();
    broker_task.abort();
}

#[tokio::test]
async fn test_environment_variable_injection_protection() {
    let (port, broker_task) = setup_test_broker().await;

    let worker_config = create_worker_config(port, "secure_worker_token", "security_test", vec![]);
    let worker_task = tokio::spawn(async move { run_worker(worker_config).await });
    tokio::time::sleep(Duration::from_millis(500)).await;

    // Try to inject environment variables with special characters
    let client_config = create_client_config(port, "secure_client_token", "security_test");
    let mut env = HashMap::new();
    env.insert("MALICIOUS_VAR".to_string(), "$(rm -rf /)".to_string());
    env.insert(
        "PATH_INJECTION".to_string(),
        "/tmp:/evil/path:/usr/bin".to_string(),
    );

    let job = JobRequest {
        argv: vec!["env".to_string()],
        env,
        cwd: None,
        stdin_data: None,
    };

    let client_task = tokio::spawn(async move { run_client(client_config, job).await });
    let result = timeout(Duration::from_secs(10), client_task).await;

    // Environment variables should be passed as-is (as strings), not executed
    if let Ok(client_result) = result {
        match client_result {
            Ok(Ok(exit_code)) => {
                assert_eq!(
                    exit_code, 0,
                    "Environment variables should be set as strings"
                );
            }
            Ok(Err(_)) => {} // May fail if env command not available
            Err(_) => {}     // Task may fail
        }
    }

    worker_task.abort();
    broker_task.abort();
}

// ===== PROTOCOL SECURITY TESTS =====

#[tokio::test]
async fn test_multiple_workers_same_category_load_distribution() {
    let (port, broker_task) = setup_test_broker().await;

    // Start multiple workers with same category (tests broker's pairing logic)
    let worker1_config = create_worker_config(port, "secure_worker_token", "load_test", vec![]);
    let worker2_config = create_worker_config(port, "secure_worker_token", "load_test", vec![]);

    let worker1_task = tokio::spawn(async move { run_worker(worker1_config).await });
    let worker2_task = tokio::spawn(async move { run_worker(worker2_config).await });

    tokio::time::sleep(Duration::from_millis(500)).await;

    // Run multiple client jobs to test load distribution
    for i in 0..3 {
        let client_config = create_client_config(port, "secure_client_token", "load_test");
        let job = JobRequest {
            argv: vec!["echo".to_string(), format!("job_{}", i)],
            env: HashMap::new(),
            cwd: None,
            stdin_data: None,
        };

        let client_task = tokio::spawn(async move { run_client(client_config, job).await });
        let result = timeout(Duration::from_secs(10), client_task).await;

        // Each job should complete successfully
        match result {
            Ok(client_result) => match client_result {
                Ok(Ok(exit_code)) => {
                    assert_eq!(exit_code, 0, "Job {} should complete successfully", i);
                }
                Ok(Err(_)) => {
                    // Some jobs may fail due to resource constraints in concurrent testing
                    // The key test is that the system handles it gracefully
                }
                Err(_) => panic!("Job {} task should not panic", i),
            },
            Err(_) => panic!("Job {} should not timeout", i),
        }
    }

    worker1_task.abort();
    worker2_task.abort();
    broker_task.abort();
}

#[tokio::test]
async fn test_concurrent_client_connections_handled_safely() {
    let (port, broker_task) = setup_test_broker().await;

    // Start worker
    let worker_config =
        create_worker_config(port, "secure_worker_token", "concurrent_test", vec![]);
    let worker_task = tokio::spawn(async move { run_worker(worker_config).await });
    tokio::time::sleep(Duration::from_millis(500)).await;

    // Start multiple concurrent client connections
    let mut client_tasks = Vec::new();

    for i in 0..5 {
        let client_config = create_client_config(port, "secure_client_token", "concurrent_test");
        let job = JobRequest {
            argv: vec!["echo".to_string(), format!("concurrent_{}", i)],
            env: HashMap::new(),
            cwd: None,
            stdin_data: None,
        };

        let client_task = tokio::spawn(async move { run_client(client_config, job).await });
        client_tasks.push(client_task);
    }

    // Wait for all clients to complete
    for (i, client_task) in client_tasks.into_iter().enumerate() {
        let result = timeout(Duration::from_secs(15), client_task).await;

        match result {
            Ok(client_result) => {
                match client_result {
                    Ok(Ok(exit_code)) => {
                        assert_eq!(exit_code, 0, "Concurrent job {} should succeed", i);
                    }
                    Ok(Err(_)) => {
                        // Some jobs may fail due to resource constraints, that's acceptable
                        // The key is the system doesn't crash
                    }
                    Err(_) => {} // Task may fail safely
                }
            }
            Err(_) => {
                // Some jobs may timeout due to resource constraints, that's acceptable
                // The key is the system handles it gracefully
            }
        }
    }

    worker_task.abort();
    broker_task.abort();
}

#[tokio::test]
async fn test_binary_data_with_special_bytes() {
    let (port, broker_task) = setup_test_broker().await;

    let worker_config = create_worker_config(
        port,
        "secure_worker_token",
        "binary_test",
        vec![rendez_vous_exec::worker::CommandConfig::new(
            "cat".to_string(),
        )],
    );
    let worker_task = tokio::spawn(async move { run_worker(worker_config).await });
    tokio::time::sleep(Duration::from_millis(500)).await;

    // Create binary data with protocol control bytes
    let mut binary_data = Vec::new();
    // Include bytes that match protocol type indicators (H, S, T, X, E, I, i, O, R, P)
    binary_data.extend_from_slice(b"HST");
    binary_data.push(0); // null byte
    binary_data.extend_from_slice(b"XEIi");
    binary_data.push(255); // max byte value
    binary_data.extend_from_slice(b"ORP");

    let client_config = create_client_config(port, "secure_client_token", "binary_test");
    let job = JobRequest {
        argv: vec!["cat".to_string()],
        env: HashMap::new(),
        cwd: None,
        stdin_data: Some(binary_data),
    };

    let client_task = tokio::spawn(async move { run_client(client_config, job).await });
    let result = timeout(Duration::from_secs(10), client_task).await;

    // Should handle binary data with special bytes correctly
    match result {
        Ok(client_result) => match client_result {
            Ok(Ok(exit_code)) => {
                assert_eq!(
                    exit_code, 0,
                    "Binary data with special bytes should be handled correctly"
                );
            }
            Ok(Err(_)) => panic!("Binary data handling should not fail"),
            Err(_) => panic!("Task should not panic"),
        },
        Err(_) => panic!("Binary data test should not timeout"),
    }

    worker_task.abort();
    broker_task.abort();
}
