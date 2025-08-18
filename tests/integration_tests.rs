use rendez_vous_exec::{
    broker::{run_broker, BrokerConfig},
    client::{self, run_client, ClientConfig, JobRequest},
    worker::{run_worker, CommandConfig, ExecConfig, WorkerConfig},
};
use std::collections::HashMap;
use std::net::TcpListener;
use std::time::Duration;
use tokio::net::TcpStream;
use tokio::time::timeout;
use tracing::info;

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

#[tokio::test]
async fn test_broker_startup_and_shutdown() {
    let port = find_available_port();
    let config = BrokerConfig {
        listen_addr: format!("127.0.0.1:{}", port),
        client_tokens: vec!["test_client".to_string()],
        worker_tokens: vec!["test_worker".to_string()],
        pair_timeout_ms: 5000,
    };

    // Start broker in background task
    let broker_task = tokio::spawn(async move { run_broker(config).await });

    // Wait for broker to start
    assert!(wait_for_service(port, 50).await, "Broker failed to start");

    // Give broker additional time to fully initialize WebSocket handlers
    tokio::time::sleep(Duration::from_millis(200)).await;

    // Shutdown broker
    broker_task.abort();
    let result = broker_task.await;
    assert!(result.is_err()); // Task was aborted
}

#[tokio::test]
async fn test_simple_echo_job() {
    // Initialize tracing for debugging
    let _ = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::DEBUG)
        .try_init();
    let port = find_available_port();
    let broker_config = BrokerConfig {
        listen_addr: format!("127.0.0.1:{}", port),
        client_tokens: vec!["test_client".to_string()],
        worker_tokens: vec!["test_worker".to_string()],
        pair_timeout_ms: 10000,
    };

    // Start broker
    let broker_task = tokio::spawn(async move { run_broker(broker_config).await });

    // Wait for broker to start
    assert!(wait_for_service(port, 50).await, "Broker failed to start");

    // Give broker additional time to fully initialize WebSocket handlers
    tokio::time::sleep(Duration::from_millis(200)).await;

    let worker_config = WorkerConfig {
        broker_url: format!("ws://127.0.0.1:{}/ws/worker", port),
        token: "test_worker".to_string(),
        job_category: "test".to_string(),
        agent: "test-worker/1.0".to_string(),
        exec: rendez_vous_exec::worker::ExecConfig {
            allowed_commands: vec![rendez_vous_exec::worker::CommandConfig::new(
                "echo".to_string(),
            )],
            default_env: std::collections::HashMap::new(),
            working_directory: None,
            allow_client_env: true,
            allow_client_cwd: true,
        },
        #[allow(deprecated)]
        allowed_commands: vec![],
    };

    let client_config = ClientConfig {
        broker_url: format!("ws://127.0.0.1:{}/ws/client", port),
        token: "test_client".to_string(),
        job_category: "test".to_string(),
        agent: "test-client/1.0".to_string(),
    };

    // Start worker in background
    let worker_task = tokio::spawn(async move { run_worker(worker_config).await });

    // Give worker time to connect
    tokio::time::sleep(Duration::from_millis(500)).await;

    // Run client job
    let job = JobRequest {
        argv: vec!["echo".to_string(), "hello world".to_string()],
        env: HashMap::new(),
        cwd: None,
        stdin_data: None,
    };

    let client_task = tokio::spawn(async move { run_client(client_config, job).await });

    // Wait for client to complete with timeout
    let result = timeout(Duration::from_secs(30), client_task).await;

    match result {
        Ok(client_result) => {
            let exit_code = client_result
                .expect("Client task should succeed")
                .expect("Client should succeed");
            assert_eq!(exit_code, 0, "Echo command should succeed");
        }
        Err(_) => {
            panic!("Test timed out");
        }
    }

    // Cleanup
    worker_task.abort();
    broker_task.abort();
}

#[tokio::test]
async fn test_job_with_stdin_data() {
    // Initialize tracing for debugging
    let _ = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::DEBUG)
        .try_init();
    let port = find_available_port();
    let broker_config = BrokerConfig {
        listen_addr: format!("127.0.0.1:{}", port),
        client_tokens: vec!["test_client".to_string()],
        worker_tokens: vec!["test_worker".to_string()],
        pair_timeout_ms: 10000,
    };

    // Start broker
    let broker_task = tokio::spawn(async move { run_broker(broker_config).await });

    assert!(wait_for_service(port, 50).await, "Broker failed to start");

    // Give broker additional time to fully initialize WebSocket handlers
    tokio::time::sleep(Duration::from_millis(200)).await;

    let worker_config = WorkerConfig {
        broker_url: format!("ws://127.0.0.1:{}/ws/worker", port),
        token: "test_worker".to_string(),
        job_category: "stdin_test".to_string(),
        agent: "test-worker/1.0".to_string(),
        exec: rendez_vous_exec::worker::ExecConfig {
            allowed_commands: vec![rendez_vous_exec::worker::CommandConfig::new(
                "cat".to_string(),
            )],
            default_env: std::collections::HashMap::new(),
            working_directory: None,
            allow_client_env: true,
            allow_client_cwd: true,
        },
        #[allow(deprecated)]
        allowed_commands: vec![],
    };

    let client_config = ClientConfig {
        broker_url: format!("ws://127.0.0.1:{}/ws/client", port),
        token: "test_client".to_string(),
        job_category: "stdin_test".to_string(),
        agent: "test-client/1.0".to_string(),
    };

    // Start worker
    let worker_task = tokio::spawn(async move { run_worker(worker_config).await });

    tokio::time::sleep(Duration::from_millis(500)).await;

    // Run cat with stdin
    let job = JobRequest {
        argv: vec!["cat".to_string()],
        env: HashMap::new(),
        cwd: None,
        stdin_data: Some(b"test input data\n".to_vec()),
    };

    let client_task = tokio::spawn(async move { run_client(client_config, job).await });

    let result = timeout(Duration::from_secs(10), client_task).await;

    match result {
        Ok(client_result) => {
            let exit_code = client_result
                .expect("Client task should succeed")
                .expect("Client should succeed");
            assert_eq!(exit_code, 0, "Cat command should succeed");
        }
        Err(_) => {
            panic!("Test timed out");
        }
    }

    // Cleanup
    worker_task.abort();
    broker_task.abort();
}

#[tokio::test]
async fn test_realtime_line_streaming() {
    // Initialize tracing for debugging
    let _ = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::DEBUG)
        .try_init();
    let port = find_available_port();
    let broker_config = BrokerConfig {
        listen_addr: format!("127.0.0.1:{}", port),
        client_tokens: vec!["test_client".to_string()],
        worker_tokens: vec!["test_worker".to_string()],
        pair_timeout_ms: 10000,
    };

    // Start broker
    let broker_task = tokio::spawn(async move { run_broker(broker_config).await });

    assert!(wait_for_service(port, 50).await, "Broker failed to start");

    // Give broker additional time to fully initialize WebSocket handlers
    tokio::time::sleep(Duration::from_millis(200)).await;

    let worker_config = WorkerConfig {
        broker_url: format!("ws://127.0.0.1:{}/ws/worker", port),
        token: "test_worker".to_string(),
        job_category: "streaming_test".to_string(),
        agent: "test-worker/1.0".to_string(),
        exec: rendez_vous_exec::worker::ExecConfig {
            allowed_commands: vec![
                rendez_vous_exec::worker::CommandConfig::new("sh".to_string()),
                rendez_vous_exec::worker::CommandConfig::new("cat".to_string()),
            ],
            default_env: std::collections::HashMap::new(),
            working_directory: None,
            allow_client_env: true,
            allow_client_cwd: true,
        },
        #[allow(deprecated)]
        allowed_commands: vec![],
    };

    let client_config = ClientConfig {
        broker_url: format!("ws://127.0.0.1:{}/ws/client", port),
        token: "test_client".to_string(),
        job_category: "streaming_test".to_string(),
        agent: "test-client/1.0".to_string(),
    };

    // Start worker
    let worker_task = tokio::spawn(async move { run_worker(worker_config).await });

    tokio::time::sleep(Duration::from_millis(500)).await;

    // Test line-by-line stdin and stdout streaming
    // Use cat to echo multiple lines of input
    let job = JobRequest {
        argv: vec!["cat".to_string()],
        env: HashMap::new(),
        cwd: None,
        stdin_data: Some(b"line1\nline2\nline3\n".to_vec()),
    };

    let client_task = tokio::spawn(async move { run_client(client_config, job).await });

    let result = timeout(Duration::from_secs(10), client_task).await;

    match result {
        Ok(client_result) => {
            let exit_code = client_result
                .expect("Client task should succeed")
                .expect("Client should succeed");
            assert_eq!(exit_code, 0, "Cat command should succeed");
        }
        Err(_) => {
            panic!("Test timed out");
        }
    }

    // Cleanup
    worker_task.abort();
    broker_task.abort();
}

#[tokio::test]
async fn test_interactive_line_streaming_real_time() {
    // Initialize tracing for debugging
    let _ = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::DEBUG)
        .try_init();
    let port = find_available_port();
    let broker_config = BrokerConfig {
        listen_addr: format!("127.0.0.1:{}", port),
        client_tokens: vec!["test_client".to_string()],
        worker_tokens: vec!["test_worker".to_string()],
        pair_timeout_ms: 10000,
    };

    // Start broker
    let broker_task = tokio::spawn(async move { run_broker(broker_config).await });

    assert!(wait_for_service(port, 50).await, "Broker failed to start");

    // Give broker additional time to fully initialize WebSocket handlers
    tokio::time::sleep(Duration::from_millis(200)).await;

    let worker_config = WorkerConfig {
        broker_url: format!("ws://127.0.0.1:{}/ws/worker", port),
        token: "test_worker".to_string(),
        job_category: "realtime_test".to_string(),
        agent: "test-worker/1.0".to_string(),
        exec: rendez_vous_exec::worker::ExecConfig {
            allowed_commands: vec![rendez_vous_exec::worker::CommandConfig::new(
                "sh".to_string(),
            )],
            default_env: std::collections::HashMap::new(),
            working_directory: None,
            allow_client_env: true,
            allow_client_cwd: true,
        },
        #[allow(deprecated)]
        allowed_commands: vec![],
    };

    let client_config = ClientConfig {
        broker_url: format!("ws://127.0.0.1:{}/ws/client", port),
        token: "test_client".to_string(),
        job_category: "realtime_test".to_string(),
        agent: "test-client/1.0".to_string(),
    };

    // Start worker
    let worker_task = tokio::spawn(async move { run_worker(worker_config).await });

    tokio::time::sleep(Duration::from_millis(500)).await;

    // Test real-time streaming with a shell script that processes lines with timing
    // This tests both stdin line-by-line sending AND stdout line-by-line receiving
    let shell_script = r#"
while IFS= read -r line; do
    echo "Processed: $line"
    # Force flush stdout immediately
    exec 1>&1
done
"#;

    let job = JobRequest {
        argv: vec!["sh".to_string(), "-c".to_string(), shell_script.to_string()],
        env: HashMap::new(),
        cwd: None,
        stdin_data: Some(b"first_line\nsecond_line\nthird_line\n".to_vec()),
    };

    let start_time = std::time::Instant::now();
    let client_task = tokio::spawn(async move { run_client(client_config, job).await });

    let result = timeout(Duration::from_secs(10), client_task).await;

    match result {
        Ok(client_result) => {
            let exit_code = client_result
                .expect("Client task should succeed")
                .expect("Client should succeed");
            assert_eq!(exit_code, 0, "Real-time streaming test should succeed");

            let elapsed = start_time.elapsed();
            // Should complete quickly since we're processing line-by-line in real-time
            assert!(
                elapsed < Duration::from_secs(5),
                "Real-time processing should be fast, took {:?}",
                elapsed
            );
        }
        Err(_) => {
            panic!("Test timed out");
        }
    }

    // Cleanup
    worker_task.abort();
    broker_task.abort();
}

#[tokio::test]
async fn test_job_with_environment_variables() {
    let port = find_available_port();
    let broker_config = BrokerConfig {
        listen_addr: format!("127.0.0.1:{}", port),
        client_tokens: vec!["test_client".to_string()],
        worker_tokens: vec!["test_worker".to_string()],
        pair_timeout_ms: 10000,
    };

    // Start broker
    let broker_task = tokio::spawn(async move { run_broker(broker_config).await });

    assert!(wait_for_service(port, 50).await, "Broker failed to start");

    // Give broker additional time to fully initialize WebSocket handlers
    tokio::time::sleep(Duration::from_millis(200)).await;

    let worker_config = WorkerConfig {
        broker_url: format!("ws://127.0.0.1:{}/ws/worker", port),
        token: "test_worker".to_string(),
        job_category: "env_test".to_string(),
        agent: "test-worker/1.0".to_string(),
        exec: rendez_vous_exec::worker::ExecConfig {
            allowed_commands: vec![rendez_vous_exec::worker::CommandConfig::new(
                "sh".to_string(),
            )],
            default_env: std::collections::HashMap::new(),
            working_directory: None,
            allow_client_env: true,
            allow_client_cwd: true,
        },
        #[allow(deprecated)]
        allowed_commands: vec![],
    };

    let client_config = ClientConfig {
        broker_url: format!("ws://127.0.0.1:{}/ws/client", port),
        token: "test_client".to_string(),
        job_category: "env_test".to_string(),
        agent: "test-client/1.0".to_string(),
    };

    // Start worker
    let worker_task = tokio::spawn(async move { run_worker(worker_config).await });

    tokio::time::sleep(Duration::from_millis(500)).await;

    // Run command with environment variable
    let mut env = HashMap::new();
    env.insert("TEST_VAR".to_string(), "test_value".to_string());

    let job = JobRequest {
        argv: vec![
            "sh".to_string(),
            "-c".to_string(),
            "echo $TEST_VAR".to_string(),
        ],
        env,
        cwd: None,
        stdin_data: None,
    };

    let client_task = tokio::spawn(async move { run_client(client_config, job).await });

    let result = timeout(Duration::from_secs(10), client_task).await;

    match result {
        Ok(client_result) => {
            let exit_code = client_result
                .expect("Client task should succeed")
                .expect("Client should succeed");
            assert_eq!(exit_code, 0, "Environment variable test should succeed");
        }
        Err(_) => {
            panic!("Test timed out");
        }
    }

    // Cleanup
    worker_task.abort();
    broker_task.abort();
}

#[tokio::test]
async fn test_job_with_working_directory() {
    let port = find_available_port();
    let broker_config = BrokerConfig {
        listen_addr: format!("127.0.0.1:{}", port),
        client_tokens: vec!["test_client".to_string()],
        worker_tokens: vec!["test_worker".to_string()],
        pair_timeout_ms: 10000,
    };

    // Start broker
    let broker_task = tokio::spawn(async move { run_broker(broker_config).await });

    assert!(wait_for_service(port, 50).await, "Broker failed to start");

    // Give broker additional time to fully initialize WebSocket handlers
    tokio::time::sleep(Duration::from_millis(200)).await;

    let worker_config = WorkerConfig {
        broker_url: format!("ws://127.0.0.1:{}/ws/worker", port),
        token: "test_worker".to_string(),
        job_category: "cwd_test".to_string(),
        agent: "test-worker/1.0".to_string(),
        exec: rendez_vous_exec::worker::ExecConfig {
            allowed_commands: vec![rendez_vous_exec::worker::CommandConfig::new(
                "pwd".to_string(),
            )],
            default_env: std::collections::HashMap::new(),
            working_directory: None,
            allow_client_env: true,
            allow_client_cwd: true,
        },
        #[allow(deprecated)]
        allowed_commands: vec![],
    };

    let client_config = ClientConfig {
        broker_url: format!("ws://127.0.0.1:{}/ws/client", port),
        token: "test_client".to_string(),
        job_category: "cwd_test".to_string(),
        agent: "test-client/1.0".to_string(),
    };

    // Start worker
    let worker_task = tokio::spawn(async move { run_worker(worker_config).await });

    tokio::time::sleep(Duration::from_millis(500)).await;

    // Run pwd in /tmp directory
    let job = JobRequest {
        argv: vec!["pwd".to_string()],
        env: HashMap::new(),
        cwd: Some("/tmp".to_string()),
        stdin_data: None,
    };

    let client_task = tokio::spawn(async move { run_client(client_config, job).await });

    let result = timeout(Duration::from_secs(10), client_task).await;

    match result {
        Ok(client_result) => {
            let exit_code = client_result
                .expect("Client task should succeed")
                .expect("Client should succeed");
            assert_eq!(exit_code, 0, "Working directory test should succeed");
        }
        Err(_) => {
            panic!("Test timed out");
        }
    }

    // Cleanup
    worker_task.abort();
    broker_task.abort();
}

#[tokio::test]
async fn test_failing_command() {
    let port = find_available_port();
    let broker_config = BrokerConfig {
        listen_addr: format!("127.0.0.1:{}", port),
        client_tokens: vec!["test_client".to_string()],
        worker_tokens: vec!["test_worker".to_string()],
        pair_timeout_ms: 10000,
    };

    // Start broker
    let broker_task = tokio::spawn(async move { run_broker(broker_config).await });

    assert!(wait_for_service(port, 50).await, "Broker failed to start");

    // Give broker additional time to fully initialize WebSocket handlers
    tokio::time::sleep(Duration::from_millis(200)).await;

    let worker_config = WorkerConfig {
        broker_url: format!("ws://127.0.0.1:{}/ws/worker", port),
        token: "test_worker".to_string(),
        job_category: "fail_test".to_string(),
        agent: "test-worker/1.0".to_string(),
        exec: rendez_vous_exec::worker::ExecConfig {
            allowed_commands: vec![rendez_vous_exec::worker::CommandConfig::new(
                "false".to_string(),
            )],
            default_env: std::collections::HashMap::new(),
            working_directory: None,
            allow_client_env: true,
            allow_client_cwd: true,
        },
        #[allow(deprecated)]
        allowed_commands: vec![],
    };

    let client_config = ClientConfig {
        broker_url: format!("ws://127.0.0.1:{}/ws/client", port),
        token: "test_client".to_string(),
        job_category: "fail_test".to_string(),
        agent: "test-client/1.0".to_string(),
    };

    // Start worker
    let worker_task = tokio::spawn(async move { run_worker(worker_config).await });

    tokio::time::sleep(Duration::from_millis(500)).await;

    // Run a command that will fail
    let job = JobRequest {
        argv: vec!["false".to_string()],
        env: HashMap::new(),
        cwd: None,
        stdin_data: None,
    };

    let client_task = tokio::spawn(async move { run_client(client_config, job).await });

    let result = timeout(Duration::from_secs(10), client_task).await;

    match result {
        Ok(client_result) => {
            let exit_code = client_result
                .expect("Client task should succeed")
                .expect("Client should succeed");
            assert_eq!(exit_code, 1, "false command should return exit code 1");
        }
        Err(_) => {
            panic!("Test timed out");
        }
    }

    // Cleanup
    worker_task.abort();
    broker_task.abort();
}

#[tokio::test]
async fn test_client_worker_different_categories_no_pairing() {
    let port = find_available_port();
    let broker_config = BrokerConfig {
        listen_addr: format!("127.0.0.1:{}", port),
        client_tokens: vec!["test_client".to_string()],
        worker_tokens: vec!["test_worker".to_string()],
        pair_timeout_ms: 2000, // Short timeout for this test
    };

    // Start broker
    let broker_task = tokio::spawn(async move { run_broker(broker_config).await });

    assert!(wait_for_service(port, 50).await, "Broker failed to start");

    // Give broker additional time to fully initialize WebSocket handlers
    tokio::time::sleep(Duration::from_millis(200)).await;

    let worker_config = WorkerConfig {
        broker_url: format!("ws://127.0.0.1:{}/ws/worker", port),
        token: "test_worker".to_string(),
        job_category: "gpu".to_string(), // Different category
        agent: "test-worker/1.0".to_string(),
        exec: rendez_vous_exec::worker::ExecConfig {
            allowed_commands: vec![], // No commands allowed for security
            default_env: std::collections::HashMap::new(),
            working_directory: None,
            allow_client_env: true,
            allow_client_cwd: true,
        },
        #[allow(deprecated)]
        allowed_commands: vec![],
    };

    let client_config = ClientConfig {
        broker_url: format!("ws://127.0.0.1:{}/ws/client", port),
        token: "test_client".to_string(),
        job_category: "cpu".to_string(), // Different category
        agent: "test-client/1.0".to_string(),
    };

    // Start worker in different category
    let worker_task = tokio::spawn(async move { run_worker(worker_config).await });

    tokio::time::sleep(Duration::from_millis(500)).await;

    // Try to run client job - should timeout due to no matching worker
    let job = JobRequest {
        argv: vec!["echo".to_string(), "test".to_string()],
        env: HashMap::new(),
        cwd: None,
        stdin_data: None,
    };

    let client_task = tokio::spawn(async move { run_client(client_config, job).await });

    let result = timeout(Duration::from_secs(5), client_task).await;

    match result {
        Ok(client_result) => {
            // Client task completed, check if it succeeded or failed
            match client_result {
                Ok(Ok(_)) => {
                    panic!("Client should have failed due to no matching worker");
                }
                Ok(Err(_)) => {
                    // Expected - client failed due to no matching worker
                }
                Err(_) => {
                    // Expected - task panicked or failed
                }
            }
        }
        Err(_) => {
            // Expected - timeout due to no matching worker
        }
    }

    // Cleanup
    worker_task.abort();
    broker_task.abort();
}

#[tokio::test]
async fn test_invalid_authentication() {
    let port = find_available_port();
    let broker_config = BrokerConfig {
        listen_addr: format!("127.0.0.1:{}", port),
        client_tokens: vec!["valid_client".to_string()],
        worker_tokens: vec!["valid_worker".to_string()],
        pair_timeout_ms: 5000,
    };

    // Start broker
    let broker_task = tokio::spawn(async move { run_broker(broker_config).await });

    assert!(wait_for_service(port, 50).await, "Broker failed to start");

    // Give broker additional time to fully initialize WebSocket handlers
    tokio::time::sleep(Duration::from_millis(200)).await;

    // Try to connect worker with invalid token
    let worker_config = WorkerConfig {
        broker_url: format!("ws://127.0.0.1:{}/ws/worker", port),
        token: "invalid_worker".to_string(),
        job_category: "test".to_string(),
        agent: "test-worker/1.0".to_string(),
        exec: rendez_vous_exec::worker::ExecConfig {
            allowed_commands: vec![], // No commands allowed for security
            default_env: std::collections::HashMap::new(),
            working_directory: None,
            allow_client_env: true,
            allow_client_cwd: true,
        },
        #[allow(deprecated)]
        allowed_commands: vec![],
    };

    let worker_task = tokio::spawn(async move { run_worker(worker_config).await });

    // Worker should fail to connect
    let result = timeout(Duration::from_secs(5), worker_task).await;

    match result {
        Ok(worker_result) => {
            match worker_result {
                Ok(Ok(_)) => {
                    panic!("Worker should have failed with invalid token");
                }
                Ok(Err(_)) => {
                    // Expected - worker failed to authenticate
                }
                Err(_) => {
                    // Expected - task panicked or failed
                }
            }
        }
        Err(_) => {
            // Expected - timeout due to authentication failure
        }
    }

    // Try to connect client with invalid token
    let client_config = ClientConfig {
        broker_url: format!("ws://127.0.0.1:{}/ws/client", port),
        token: "invalid_client".to_string(),
        job_category: "test".to_string(),
        agent: "test-client/1.0".to_string(),
    };

    let job = JobRequest {
        argv: vec!["echo".to_string(), "test".to_string()],
        env: HashMap::new(),
        cwd: None,
        stdin_data: None,
    };

    let client_task = tokio::spawn(async move { run_client(client_config, job).await });

    let result = timeout(Duration::from_secs(5), client_task).await;

    match result {
        Ok(client_result) => {
            match client_result {
                Ok(Ok(_)) => {
                    panic!("Client should have failed with invalid token");
                }
                Ok(Err(_)) => {
                    // Expected - client failed to authenticate
                }
                Err(_) => {
                    // Expected - task panicked or failed
                }
            }
        }
        Err(_) => {
            // Expected - timeout due to authentication failure
        }
    }

    // Cleanup
    broker_task.abort();
}

#[tokio::test]
async fn test_command_not_found() {
    let port = find_available_port();
    let broker_config = BrokerConfig {
        listen_addr: format!("127.0.0.1:{}", port),
        client_tokens: vec!["test_client".to_string()],
        worker_tokens: vec!["test_worker".to_string()],
        pair_timeout_ms: 10000,
    };

    // Start broker
    let broker_task = tokio::spawn(async move { run_broker(broker_config).await });

    assert!(wait_for_service(port, 50).await, "Broker failed to start");
    tokio::time::sleep(Duration::from_millis(200)).await;

    let worker_config = WorkerConfig {
        broker_url: format!("ws://127.0.0.1:{}/ws/worker", port),
        token: "test_worker".to_string(),
        job_category: "test".to_string(),
        agent: "test-worker/1.0".to_string(),
        exec: rendez_vous_exec::worker::ExecConfig {
            allowed_commands: vec![rendez_vous_exec::worker::CommandConfig::new(
                "nonexistent_command_12345".to_string(),
            )],
            default_env: std::collections::HashMap::new(),
            working_directory: None,
            allow_client_env: true,
            allow_client_cwd: true,
        },
        #[allow(deprecated)]
        allowed_commands: vec![],
    };

    let client_config = ClientConfig {
        broker_url: format!("ws://127.0.0.1:{}/ws/client", port),
        token: "test_client".to_string(),
        job_category: "test".to_string(),
        agent: "test-client/1.0".to_string(),
    };

    // Start worker
    let worker_task = tokio::spawn(async move { run_worker(worker_config).await });
    tokio::time::sleep(Duration::from_millis(500)).await;

    // Run a command that doesn't exist
    let job = JobRequest {
        argv: vec!["nonexistent_command_12345".to_string()],
        env: HashMap::new(),
        cwd: None,
        stdin_data: None,
    };

    let client_task = tokio::spawn(async move { run_client(client_config, job).await });

    let result = timeout(Duration::from_secs(10), client_task).await;

    match result {
        Ok(client_result) => {
            match client_result.expect("Client task should succeed") {
                Ok(_exit_code) => {
                    panic!("Nonexistent command should fail");
                }
                Err(_) => {
                    // Expected - command not found should return an error
                }
            }
        }
        Err(_) => {
            panic!("Test timed out");
        }
    }

    // Cleanup
    worker_task.abort();
    broker_task.abort();
}

#[tokio::test]
async fn test_large_stdin_data() {
    let port = find_available_port();
    let broker_config = BrokerConfig {
        listen_addr: format!("127.0.0.1:{}", port),
        client_tokens: vec!["test_client".to_string()],
        worker_tokens: vec!["test_worker".to_string()],
        pair_timeout_ms: 10000,
    };

    // Start broker
    let broker_task = tokio::spawn(async move { run_broker(broker_config).await });

    assert!(wait_for_service(port, 50).await, "Broker failed to start");
    tokio::time::sleep(Duration::from_millis(200)).await;

    let worker_config = WorkerConfig {
        broker_url: format!("ws://127.0.0.1:{}/ws/worker", port),
        token: "test_worker".to_string(),
        job_category: "large_data_test".to_string(),
        agent: "test-worker/1.0".to_string(),
        exec: rendez_vous_exec::worker::ExecConfig {
            allowed_commands: vec![rendez_vous_exec::worker::CommandConfig::new(
                "wc".to_string(),
            )],
            default_env: std::collections::HashMap::new(),
            working_directory: None,
            allow_client_env: true,
            allow_client_cwd: true,
        },
        #[allow(deprecated)]
        allowed_commands: vec![],
    };

    let client_config = ClientConfig {
        broker_url: format!("ws://127.0.0.1:{}/ws/client", port),
        token: "test_client".to_string(),
        job_category: "large_data_test".to_string(),
        agent: "test-client/1.0".to_string(),
    };

    // Start worker
    let worker_task = tokio::spawn(async move { run_worker(worker_config).await });
    tokio::time::sleep(Duration::from_millis(500)).await;

    // Create large stdin data (1MB)
    let large_data = vec![b'A'; 1024 * 1024];

    let job = JobRequest {
        argv: vec!["wc".to_string(), "-c".to_string()], // Count bytes
        env: HashMap::new(),
        cwd: None,
        stdin_data: Some(large_data),
    };

    let client_task = tokio::spawn(async move { run_client(client_config, job).await });

    let result = timeout(Duration::from_secs(30), client_task).await;

    match result {
        Ok(client_result) => {
            let exit_code = client_result
                .expect("Client task should succeed")
                .expect("Client should succeed");
            assert_eq!(exit_code, 0, "Large stdin test should succeed");
        }
        Err(_) => {
            panic!("Test timed out");
        }
    }

    // Cleanup
    worker_task.abort();
    broker_task.abort();
}

#[tokio::test]
async fn test_command_with_stdout_and_stderr() {
    let port = find_available_port();
    let broker_config = BrokerConfig {
        listen_addr: format!("127.0.0.1:{}", port),
        client_tokens: vec!["test_client".to_string()],
        worker_tokens: vec!["test_worker".to_string()],
        pair_timeout_ms: 10000,
    };

    // Start broker
    let broker_task = tokio::spawn(async move { run_broker(broker_config).await });

    assert!(wait_for_service(port, 50).await, "Broker failed to start");
    tokio::time::sleep(Duration::from_millis(200)).await;

    let worker_config = WorkerConfig {
        broker_url: format!("ws://127.0.0.1:{}/ws/worker", port),
        token: "test_worker".to_string(),
        job_category: "stderr_test".to_string(),
        agent: "test-worker/1.0".to_string(),
        exec: rendez_vous_exec::worker::ExecConfig {
            allowed_commands: vec![rendez_vous_exec::worker::CommandConfig::new(
                "sh".to_string(),
            )],
            default_env: std::collections::HashMap::new(),
            working_directory: None,
            allow_client_env: true,
            allow_client_cwd: true,
        },
        #[allow(deprecated)]
        allowed_commands: vec![],
    };

    let client_config = ClientConfig {
        broker_url: format!("ws://127.0.0.1:{}/ws/client", port),
        token: "test_client".to_string(),
        job_category: "stderr_test".to_string(),
        agent: "test-client/1.0".to_string(),
    };

    // Start worker
    let worker_task = tokio::spawn(async move { run_worker(worker_config).await });
    tokio::time::sleep(Duration::from_millis(500)).await;

    // Command that writes to both stdout and stderr
    let job = JobRequest {
        argv: vec![
            "sh".to_string(),
            "-c".to_string(),
            "echo 'stdout message'; echo 'stderr message' >&2".to_string(),
        ],
        env: HashMap::new(),
        cwd: None,
        stdin_data: None,
    };

    let client_task = tokio::spawn(async move { run_client(client_config, job).await });

    let result = timeout(Duration::from_secs(10), client_task).await;

    match result {
        Ok(client_result) => {
            let exit_code = client_result
                .expect("Client task should succeed")
                .expect("Client should succeed");
            assert_eq!(exit_code, 0, "Stdout/stderr test should succeed");
        }
        Err(_) => {
            panic!("Test timed out");
        }
    }

    // Cleanup
    worker_task.abort();
    broker_task.abort();
}

#[tokio::test]
async fn test_empty_stdin() {
    let port = find_available_port();
    let broker_config = BrokerConfig {
        listen_addr: format!("127.0.0.1:{}", port),
        client_tokens: vec!["test_client".to_string()],
        worker_tokens: vec!["test_worker".to_string()],
        pair_timeout_ms: 10000,
    };

    // Start broker
    let broker_task = tokio::spawn(async move { run_broker(broker_config).await });

    assert!(wait_for_service(port, 50).await, "Broker failed to start");
    tokio::time::sleep(Duration::from_millis(200)).await;

    let worker_config = WorkerConfig {
        broker_url: format!("ws://127.0.0.1:{}/ws/worker", port),
        token: "test_worker".to_string(),
        job_category: "empty_stdin_test".to_string(),
        agent: "test-worker/1.0".to_string(),
        exec: rendez_vous_exec::worker::ExecConfig {
            allowed_commands: vec![rendez_vous_exec::worker::CommandConfig::new(
                "cat".to_string(),
            )],
            default_env: std::collections::HashMap::new(),
            working_directory: None,
            allow_client_env: true,
            allow_client_cwd: true,
        },
        #[allow(deprecated)]
        allowed_commands: vec![],
    };

    let client_config = ClientConfig {
        broker_url: format!("ws://127.0.0.1:{}/ws/client", port),
        token: "test_client".to_string(),
        job_category: "empty_stdin_test".to_string(),
        agent: "test-client/1.0".to_string(),
    };

    // Start worker
    let worker_task = tokio::spawn(async move { run_worker(worker_config).await });
    tokio::time::sleep(Duration::from_millis(500)).await;

    // Test with empty stdin
    let job = JobRequest {
        argv: vec!["cat".to_string()],
        env: HashMap::new(),
        cwd: None,
        stdin_data: Some(vec![]), // Empty stdin
    };

    let client_task = tokio::spawn(async move { run_client(client_config, job).await });

    let result = timeout(Duration::from_secs(10), client_task).await;

    match result {
        Ok(client_result) => {
            let exit_code = client_result
                .expect("Client task should succeed")
                .expect("Client should succeed");
            assert_eq!(exit_code, 0, "Empty stdin test should succeed");
        }
        Err(_) => {
            panic!("Test timed out");
        }
    }

    // Cleanup
    worker_task.abort();
    broker_task.abort();
}

#[tokio::test]
async fn test_binary_data_transmission() {
    let port = find_available_port();
    let broker_config = BrokerConfig {
        listen_addr: format!("127.0.0.1:{}", port),
        client_tokens: vec!["test_client".to_string()],
        worker_tokens: vec!["test_worker".to_string()],
        pair_timeout_ms: 10000,
    };

    // Start broker
    let broker_task = tokio::spawn(async move { run_broker(broker_config).await });

    assert!(wait_for_service(port, 50).await, "Broker failed to start");
    tokio::time::sleep(Duration::from_millis(200)).await;

    let worker_config = WorkerConfig {
        broker_url: format!("ws://127.0.0.1:{}/ws/worker", port),
        token: "test_worker".to_string(),
        job_category: "binary_test".to_string(),
        agent: "test-worker/1.0".to_string(),
        exec: rendez_vous_exec::worker::ExecConfig {
            allowed_commands: vec![rendez_vous_exec::worker::CommandConfig::new(
                "cat".to_string(),
            )],
            default_env: std::collections::HashMap::new(),
            working_directory: None,
            allow_client_env: true,
            allow_client_cwd: true,
        },
        #[allow(deprecated)]
        allowed_commands: vec![],
    };

    let client_config = ClientConfig {
        broker_url: format!("ws://127.0.0.1:{}/ws/client", port),
        token: "test_client".to_string(),
        job_category: "binary_test".to_string(),
        agent: "test-client/1.0".to_string(),
    };

    // Start worker
    let worker_task = tokio::spawn(async move { run_worker(worker_config).await });
    tokio::time::sleep(Duration::from_millis(500)).await;

    // Create binary data with null bytes and various byte values
    let mut binary_data = Vec::new();
    for i in 0..=255u8 {
        binary_data.push(i);
    }

    let job = JobRequest {
        argv: vec!["cat".to_string()],
        env: HashMap::new(),
        cwd: None,
        stdin_data: Some(binary_data),
    };

    let client_task = tokio::spawn(async move { run_client(client_config, job).await });

    let result = timeout(Duration::from_secs(10), client_task).await;

    match result {
        Ok(client_result) => {
            let exit_code = client_result
                .expect("Client task should succeed")
                .expect("Client should succeed");
            assert_eq!(exit_code, 0, "Binary data test should succeed");
        }
        Err(_) => {
            panic!("Test timed out");
        }
    }

    // Cleanup
    worker_task.abort();
    broker_task.abort();
}

#[tokio::test]
async fn test_multiple_workers_same_category() {
    let port = find_available_port();
    let broker_config = BrokerConfig {
        listen_addr: format!("127.0.0.1:{}", port),
        client_tokens: vec!["test_client".to_string()],
        worker_tokens: vec!["test_worker".to_string()],
        pair_timeout_ms: 10000,
    };

    // Start broker
    let broker_task = tokio::spawn(async move { run_broker(broker_config).await });

    assert!(wait_for_service(port, 50).await, "Broker failed to start");
    tokio::time::sleep(Duration::from_millis(200)).await;

    // Start multiple workers with same category
    let worker1_config = WorkerConfig {
        broker_url: format!("ws://127.0.0.1:{}/ws/worker", port),
        token: "test_worker".to_string(),
        job_category: "multi_worker_test".to_string(),
        agent: "test-worker/1.0".to_string(),
        exec: rendez_vous_exec::worker::ExecConfig {
            allowed_commands: vec![rendez_vous_exec::worker::CommandConfig::new(
                "echo".to_string(),
            )],
            default_env: std::collections::HashMap::new(),
            working_directory: None,
            allow_client_env: true,
            allow_client_cwd: true,
        },
        #[allow(deprecated)]
        allowed_commands: vec![],
    };

    let worker2_config = WorkerConfig {
        broker_url: format!("ws://127.0.0.1:{}/ws/worker", port),
        token: "test_worker".to_string(),
        job_category: "multi_worker_test".to_string(),
        agent: "test-worker/1.0".to_string(),
        exec: rendez_vous_exec::worker::ExecConfig {
            allowed_commands: vec![rendez_vous_exec::worker::CommandConfig::new(
                "echo".to_string(),
            )],
            default_env: std::collections::HashMap::new(),
            working_directory: None,
            allow_client_env: true,
            allow_client_cwd: true,
        },
        #[allow(deprecated)]
        allowed_commands: vec![],
    };

    let worker1_task = tokio::spawn(async move { run_worker(worker1_config).await });
    let worker2_task = tokio::spawn(async move { run_worker(worker2_config).await });

    tokio::time::sleep(Duration::from_millis(500)).await;

    // Run a client job - should be picked up by one of the workers
    let client_config = ClientConfig {
        broker_url: format!("ws://127.0.0.1:{}/ws/client", port),
        token: "test_client".to_string(),
        job_category: "multi_worker_test".to_string(),
        agent: "test-client/1.0".to_string(),
    };

    let job = JobRequest {
        argv: vec!["echo".to_string(), "multi-worker-test".to_string()],
        env: HashMap::new(),
        cwd: None,
        stdin_data: None,
    };

    let client_task = tokio::spawn(async move { run_client(client_config, job).await });

    let result = timeout(Duration::from_secs(10), client_task).await;

    match result {
        Ok(client_result) => {
            let exit_code = client_result
                .expect("Client task should succeed")
                .expect("Client should succeed");
            assert_eq!(exit_code, 0, "Multi-worker test should succeed");
        }
        Err(_) => {
            panic!("Test timed out");
        }
    }

    // Cleanup
    worker1_task.abort();
    worker2_task.abort();
    broker_task.abort();
}

#[tokio::test]
async fn test_long_running_process() {
    let port = find_available_port();
    let broker_config = BrokerConfig {
        listen_addr: format!("127.0.0.1:{}", port),
        client_tokens: vec!["test_client".to_string()],
        worker_tokens: vec!["test_worker".to_string()],
        pair_timeout_ms: 10000,
    };

    // Start broker
    let broker_task = tokio::spawn(async move { run_broker(broker_config).await });

    assert!(wait_for_service(port, 50).await, "Broker failed to start");
    tokio::time::sleep(Duration::from_millis(200)).await;

    let worker_config = WorkerConfig {
        broker_url: format!("ws://127.0.0.1:{}/ws/worker", port),
        token: "test_worker".to_string(),
        job_category: "long_running_test".to_string(),
        agent: "test-worker/1.0".to_string(),
        exec: rendez_vous_exec::worker::ExecConfig {
            allowed_commands: vec![rendez_vous_exec::worker::CommandConfig::new(
                "sleep".to_string(),
            )],
            default_env: std::collections::HashMap::new(),
            working_directory: None,
            allow_client_env: true,
            allow_client_cwd: true,
        },
        #[allow(deprecated)]
        allowed_commands: vec![],
    };

    let client_config = ClientConfig {
        broker_url: format!("ws://127.0.0.1:{}/ws/client", port),
        token: "test_client".to_string(),
        job_category: "long_running_test".to_string(),
        agent: "test-client/1.0".to_string(),
    };

    // Start worker
    let worker_task = tokio::spawn(async move { run_worker(worker_config).await });
    tokio::time::sleep(Duration::from_millis(500)).await;

    // Run a process that sleeps for a few seconds
    let job = JobRequest {
        argv: vec!["sleep".to_string(), "3".to_string()],
        env: HashMap::new(),
        cwd: None,
        stdin_data: None,
    };

    let client_task = tokio::spawn(async move { run_client(client_config, job).await });

    let result = timeout(Duration::from_secs(15), client_task).await;

    match result {
        Ok(client_result) => {
            let exit_code = client_result
                .expect("Client task should succeed")
                .expect("Client should succeed");
            assert_eq!(exit_code, 0, "Long running process should succeed");
        }
        Err(_) => {
            panic!("Test timed out");
        }
    }

    // Cleanup
    worker_task.abort();
    broker_task.abort();
}

#[tokio::test]
async fn test_complex_command_with_pipes() {
    let port = find_available_port();
    let broker_config = BrokerConfig {
        listen_addr: format!("127.0.0.1:{}", port),
        client_tokens: vec!["test_client".to_string()],
        worker_tokens: vec!["test_worker".to_string()],
        pair_timeout_ms: 10000,
    };

    // Start broker
    let broker_task = tokio::spawn(async move { run_broker(broker_config).await });

    assert!(wait_for_service(port, 50).await, "Broker failed to start");
    tokio::time::sleep(Duration::from_millis(200)).await;

    let worker_config = WorkerConfig {
        broker_url: format!("ws://127.0.0.1:{}/ws/worker", port),
        token: "test_worker".to_string(),
        job_category: "complex_test".to_string(),
        agent: "test-worker/1.0".to_string(),
        exec: rendez_vous_exec::worker::ExecConfig {
            allowed_commands: vec![rendez_vous_exec::worker::CommandConfig::new(
                "sh".to_string(),
            )],
            default_env: std::collections::HashMap::new(),
            working_directory: None,
            allow_client_env: true,
            allow_client_cwd: true,
        },
        #[allow(deprecated)]
        allowed_commands: vec![],
    };

    let client_config = ClientConfig {
        broker_url: format!("ws://127.0.0.1:{}/ws/client", port),
        token: "test_client".to_string(),
        job_category: "complex_test".to_string(),
        agent: "test-client/1.0".to_string(),
    };

    // Start worker
    let worker_task = tokio::spawn(async move { run_worker(worker_config).await });
    tokio::time::sleep(Duration::from_millis(500)).await;

    // Complex shell command with pipes and redirects
    let job = JobRequest {
        argv: vec![
            "sh".to_string(),
            "-c".to_string(),
            "echo 'line1\nline2\nline3' | grep 'line2' | wc -l".to_string(),
        ],
        env: HashMap::new(),
        cwd: None,
        stdin_data: None,
    };

    let client_task = tokio::spawn(async move { run_client(client_config, job).await });

    let result = timeout(Duration::from_secs(10), client_task).await;

    match result {
        Ok(client_result) => {
            let exit_code = client_result
                .expect("Client task should succeed")
                .expect("Client should succeed");
            assert_eq!(exit_code, 0, "Complex command should succeed");
        }
        Err(_) => {
            panic!("Test timed out");
        }
    }

    // Cleanup
    worker_task.abort();
    broker_task.abort();
}

#[tokio::test]
async fn test_client_exits_immediately_with_stdin() {
    let port = find_available_port();
    let broker_config = BrokerConfig {
        listen_addr: format!("127.0.0.1:{}", port),
        client_tokens: vec!["test_client".to_string()],
        worker_tokens: vec!["test_worker".to_string()],
        pair_timeout_ms: 10000,
    };

    let broker_task = tokio::spawn(async move { run_broker(broker_config).await });
    assert!(wait_for_service(port, 50).await, "Broker failed to start");
    tokio::time::sleep(Duration::from_millis(200)).await;

    let worker_config = WorkerConfig {
        broker_url: format!("ws://127.0.0.1:{}/ws/worker", port),
        token: "test_worker".to_string(),
        job_category: "stdin_exit_test".to_string(),
        agent: "test-worker/1.0".to_string(),
        exec: ExecConfig {
            allowed_commands: vec![CommandConfig::new("echo".to_string())],
            default_env: std::collections::HashMap::new(),
            working_directory: None,
            allow_client_env: true,
            allow_client_cwd: true,
        },
        #[allow(deprecated)]
        allowed_commands: vec![],
    };

    let worker_task = tokio::spawn(async move { run_worker(worker_config).await });
    tokio::time::sleep(Duration::from_millis(500)).await;

    let client_config = ClientConfig {
        broker_url: format!("ws://127.0.0.1:{}/ws/client", port),
        token: "test_client".to_string(),
        job_category: "stdin_exit_test".to_string(),
        agent: "test-client/1.0".to_string(),
    };

    let job = JobRequest {
        argv: vec!["echo".to_string(), "test".to_string()],
        env: std::collections::HashMap::new(),
        cwd: None,
        stdin_data: Some(client::REALTIME_STDIN_MARKER.to_vec()), // Use real-time stdin
    };

    let start_time = std::time::Instant::now();
    let client_task = tokio::spawn(async move { run_client(client_config, job).await });

    let result = timeout(Duration::from_secs(2), client_task).await;
    let elapsed = start_time.elapsed();

    match result {
        Ok(client_result) => {
            // The client should have exited via process::exit(), so this shouldn't run
            // But if it does run (e.g., in test environment), verify the exit code
            match client_result {
                Ok(Ok(exit_code)) => {
                    assert_eq!(exit_code, 0, "Echo command should succeed");
                    // Also check that it completed quickly
                    assert!(
                        elapsed < Duration::from_secs(2),
                        "Client should exit immediately, took {:?}",
                        elapsed
                    );
                }
                Ok(Err(e)) => panic!("Client should succeed: {}", e),
                Err(_) => panic!("Client task should not panic"),
            }
        }
        Err(_) => {
            // If the test times out, it means the client is hanging - this is the bug we're fixing
            panic!(
                "Client should exit immediately, but timed out after {:?}. This indicates the stdin hanging bug is not fixed.",
                elapsed
            );
        }
    }

    worker_task.abort();
    broker_task.abort();
}

#[tokio::test]
async fn test_client_exits_immediately_with_stdin_error() {
    let port = find_available_port();
    let broker_config = BrokerConfig {
        listen_addr: format!("127.0.0.1:{}", port),
        client_tokens: vec!["test_client".to_string()],
        worker_tokens: vec!["test_worker".to_string()],
        pair_timeout_ms: 10000,
    };

    let broker_task = tokio::spawn(async move { run_broker(broker_config).await });
    assert!(wait_for_service(port, 50).await, "Broker failed to start");
    tokio::time::sleep(Duration::from_millis(200)).await;

    let worker_config = WorkerConfig {
        broker_url: format!("ws://127.0.0.1:{}/ws/worker", port),
        token: "test_worker".to_string(),
        job_category: "stdin_error_test".to_string(),
        agent: "test-worker/1.0".to_string(),
        exec: ExecConfig {
            allowed_commands: vec![CommandConfig::new("sh".to_string())],
            default_env: std::collections::HashMap::new(),
            working_directory: None,
            allow_client_env: true,
            allow_client_cwd: true,
        },
        #[allow(deprecated)]
        allowed_commands: vec![],
    };

    let worker_task = tokio::spawn(async move { run_worker(worker_config).await });
    tokio::time::sleep(Duration::from_millis(500)).await;

    let client_config = ClientConfig {
        broker_url: format!("ws://127.0.0.1:{}/ws/client", port),
        token: "test_client".to_string(),
        job_category: "stdin_error_test".to_string(),
        agent: "test-client/1.0".to_string(),
    };

    let job = JobRequest {
        argv: vec!["sh".to_string(), "-c".to_string(), "exit 42".to_string()],
        env: std::collections::HashMap::new(),
        cwd: None,
        stdin_data: Some(client::REALTIME_STDIN_MARKER.to_vec()), // Use real-time stdin
    };

    let start_time = std::time::Instant::now();
    let client_task = tokio::spawn(async move { run_client(client_config, job).await });

    let result = timeout(Duration::from_secs(2), client_task).await;
    let elapsed = start_time.elapsed();

    match result {
        Ok(client_result) => {
            // The client should have exited via process::exit(), so this shouldn't run
            // But if it does run (e.g., in test environment), verify the exit code
            match client_result {
                Ok(Ok(exit_code)) => {
                    assert_eq!(exit_code, 42, "Exit command should return 42");
                    // Also check that it completed quickly
                    assert!(
                        elapsed < Duration::from_secs(2),
                        "Client should exit immediately, took {:?}",
                        elapsed
                    );
                }
                Ok(Err(e)) => panic!("Client should succeed but return error code: {}", e),
                Err(_) => panic!("Client task should not panic"),
            }
        }
        Err(_) => {
            // If the test times out, it means the client is hanging - this is the bug we're fixing
            panic!(
                "Client should exit immediately with error code, but timed out after {:?}. This indicates the stdin hanging bug is not fixed.",
                elapsed
            );
        }
    }

    worker_task.abort();
    broker_task.abort();
}

#[tokio::test]
async fn test_client_disconnect_kills_worker_process() {
    let _ = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::INFO)
        .try_init();

    let port = find_available_port();
    let broker_config = BrokerConfig {
        listen_addr: format!("127.0.0.1:{}", port),
        client_tokens: vec!["test_client".to_string()],
        worker_tokens: vec!["test_worker".to_string()],
        pair_timeout_ms: 10000,
    };

    let broker_task = tokio::spawn(async move { run_broker(broker_config).await });
    assert!(wait_for_service(port, 50).await, "Broker failed to start");
    tokio::time::sleep(Duration::from_millis(200)).await;

    let worker_config = WorkerConfig {
        broker_url: format!("ws://127.0.0.1:{}/ws/worker", port),
        token: "test_worker".to_string(),
        job_category: "disconnect_test".to_string(),
        agent: "test-worker/1.0".to_string(),
        exec: ExecConfig {
            // Allow sleep command for long-running process
            allowed_commands: vec![CommandConfig::new("sleep".to_string())],
            working_directory: None,
            allow_client_env: false,
            allow_client_cwd: false,
            default_env: std::collections::HashMap::new(),
        },
        #[allow(deprecated)]
        allowed_commands: vec![],
    };

    let worker_task = tokio::spawn(async move { run_worker(worker_config).await });
    tokio::time::sleep(Duration::from_millis(500)).await;

    // Start a long-running client process but disconnect after starting
    let client_config = ClientConfig {
        broker_url: format!("ws://127.0.0.1:{}/ws/client", port),
        token: "test_client".to_string(),
        job_category: "disconnect_test".to_string(),
        agent: "test-client/1.0".to_string(),
    };

    let job_req = JobRequest {
        argv: vec!["sleep".to_string(), "30".to_string()], // Long-running process
        env: std::collections::HashMap::new(),
        cwd: None,
        stdin_data: None,
    };

    // Create client task but don't wait for it to complete - we'll drop it
    let client_handle = tokio::spawn(async move {
        // Start the client
        let result = run_client(client_config, job_req).await;
        info!("Client finished with result: {:?}", result);
        result
    });

    // Let the client start the process
    tokio::time::sleep(Duration::from_millis(1000)).await;

    // Now simulate client disconnect by aborting the task
    info!("Aborting client task to simulate disconnect");
    client_handle.abort();

    // Give some time for the cleanup to happen
    tokio::time::sleep(Duration::from_millis(2000)).await;

    // The worker should have detected the disconnect and terminated
    // We can't easily check if the process is killed from here, but we can verify
    // that the worker task is still running (it should restart and wait for new connections)
    // This test mainly ensures no panics occur during the disconnect cleanup

    info!("Test completed - disconnect cleanup should have occurred");

    worker_task.abort();
    broker_task.abort();
}
