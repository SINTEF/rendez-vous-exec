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

    // Give broker additional time to fully initialize WebSocket handlers
    tokio::time::sleep(Duration::from_millis(200)).await;

    let worker_config = WorkerConfig {
        broker_url: format!("ws://127.0.0.1:{}/ws/worker", port),
        token: "test_worker".to_string(),
        job_category: "test".to_string(),
        agent: "test-worker/1.0".to_string(),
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
