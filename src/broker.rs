use crate::protocol::{ErrorMessage, Role};
use anyhow::{bail, Result};
use axum::extract::ws::Message as WsMessage;
use axum::{
    extract::{ws::WebSocket, Query, State, WebSocketUpgrade},
    http::{HeaderMap, StatusCode},
    response::Response,
    routing::get,
    Router,
};
use dashmap::DashMap;
use futures_util::{SinkExt, StreamExt};
use serde::Deserialize;
use std::{
    sync::Arc,
    time::{Duration, Instant},
};
use subtle::ConstantTimeEq;
use tokio::{net::TcpListener, sync::mpsc};
use tracing::{debug, info, warn};
use uuid::Uuid;

/// Helper function to get a human-readable role name for logging
fn role_name(role: &Role) -> &'static str {
    match role {
        Role::Client => "client",
        Role::Worker => "worker",
    }
}

/// Helper function to mask tokens for logging (show first 8 chars + "...")
fn mask_token(token: &str) -> String {
    if token.len() <= 8 {
        "*".repeat(token.len())
    } else {
        format!("{}...", &token[..8])
    }
}

/// Helper function to check if protocol version is supported
fn is_version_supported(version: Option<u32>) -> bool {
    match version {
        None => true,     // No version specified, assume supported
        Some(0) => true,  // Version 0 is supported
        Some(_) => false, // Any other version is unsupported
    }
}

#[derive(Debug, Clone)]
pub struct BrokerConfig {
    pub listen_addr: String,
    pub client_tokens: Vec<String>,
    pub worker_tokens: Vec<String>,
    pub pair_timeout_ms: u64,
}

impl Default for BrokerConfig {
    fn default() -> Self {
        Self {
            listen_addr: "0.0.0.0:8080".to_string(),
            client_tokens: Vec::new(),
            worker_tokens: Vec::new(),
            pair_timeout_ms: 30000,
        }
    }
}

#[derive(Debug, Deserialize)]
struct ConnectQuery {
    job_category: String,
    version: Option<u32>,
}

#[derive(Debug, Clone)]
struct PendingConnection {
    id: Uuid,
    role: Role,
    job_category: String,
    sender: mpsc::UnboundedSender<WsMessage>,
    created_at: Instant,
}

#[derive(Debug)]
struct ConnectionInfo {
    sender: mpsc::UnboundedSender<WsMessage>,
    peer_id: Option<Uuid>,
}

#[derive(Debug)]
struct BrokerState {
    config: BrokerConfig,
    waiting_clients: DashMap<String, Vec<PendingConnection>>,
    waiting_workers: DashMap<String, Vec<PendingConnection>>,
    connections: DashMap<Uuid, ConnectionInfo>, // ALL active connections
}

impl BrokerState {
    fn new(config: BrokerConfig) -> Self {
        Self {
            config,
            waiting_clients: DashMap::new(),
            waiting_workers: DashMap::new(),
            connections: DashMap::new(),
        }
    }

    fn is_valid_token(&self, token: &str, role: &Role, client_info: &str) -> bool {
        let valid_tokens = match role {
            Role::Client => &self.config.client_tokens,
            Role::Worker => &self.config.worker_tokens,
        };

        // Use constant-time comparison to prevent timing attacks
        for valid_token in valid_tokens {
            if token.as_bytes().ct_eq(valid_token.as_bytes()).into() {
                info!(
                    "Authentication successful for {} {} (token: {}...)",
                    role_name(role),
                    client_info,
                    mask_token(token)
                );
                return true;
            }
        }

        warn!(
            "Authentication failed for {} {} (token: {}...)",
            role_name(role),
            client_info,
            mask_token(token)
        );
        false
    }

    fn add_waiting_connection(&self, conn: PendingConnection) -> Option<PendingConnection> {
        let job_category = conn.job_category.clone();
        let role = conn.role.clone();

        match role {
            Role::Client => {
                // Check if there's a waiting worker for this category
                if let Some(mut workers) = self.waiting_workers.get_mut(&job_category) {
                    if let Some(worker) = workers.pop() {
                        info!(
                            "Pairing client {} with worker {} for category {}",
                            conn.id, worker.id, job_category
                        );
                        return Some(worker);
                    }
                }
                // No worker available, add client to waiting list
                self.waiting_clients
                    .entry(job_category)
                    .or_default()
                    .push(conn);
            }
            Role::Worker => {
                // Check if there's a waiting client for this category
                if let Some(mut clients) = self.waiting_clients.get_mut(&job_category) {
                    if let Some(client) = clients.pop() {
                        info!(
                            "Pairing worker {} with client {} for category {}",
                            conn.id, client.id, job_category
                        );
                        return Some(client);
                    }
                }
                // No client available, add worker to waiting list
                self.waiting_workers
                    .entry(job_category)
                    .or_default()
                    .push(conn);
            }
        }
        None
    }

    fn remove_waiting_connection(&self, connection_id: Uuid) {
        // Remove from waiting clients
        for mut entry in self.waiting_clients.iter_mut() {
            entry.value_mut().retain(|conn| conn.id != connection_id);
        }

        // Remove from waiting workers
        for mut entry in self.waiting_workers.iter_mut() {
            entry.value_mut().retain(|conn| conn.id != connection_id);
        }
    }

    fn cleanup_expired_connections(&self) {
        let timeout_duration = Duration::from_millis(self.config.pair_timeout_ms);
        let now = Instant::now();

        // Clean up expired clients
        for mut entry in self.waiting_clients.iter_mut() {
            entry.value_mut().retain(|conn| {
                if now.duration_since(conn.created_at) > timeout_duration {
                    warn!("Client {} timed out waiting for worker", conn.id);
                    let error_msg = ErrorMessage {
                        r#where: "broker".to_string(),
                        stage: "pair".to_string(),
                        message: format!(
                            "No workers available for category '{}'",
                            conn.job_category
                        ),
                        retryable: true,
                    };
                    let _ = conn.sender.send(WsMessage::Text(
                        format!("E{}", serde_json::to_string(&error_msg).unwrap_or_default())
                            .into(),
                    ));
                    false
                } else {
                    true
                }
            });
        }

        // Clean up expired workers
        for mut entry in self.waiting_workers.iter_mut() {
            entry.value_mut().retain(|conn| {
                if now.duration_since(conn.created_at) > timeout_duration {
                    warn!("Worker {} timed out waiting for client", conn.id);
                    false
                } else {
                    true
                }
            });
        }
    }
}

async fn extract_bearer_token(headers: &HeaderMap) -> Option<String> {
    let auth_header = headers.get("authorization")?;
    let auth_str = auth_header.to_str().ok()?;

    auth_str
        .strip_prefix("Bearer ")
        .map(|stripped| stripped.to_string())
}

async fn handle_client_connection(
    ws: WebSocketUpgrade,
    Query(query): Query<ConnectQuery>,
    headers: HeaderMap,
    State(state): State<Arc<BrokerState>>,
) -> Result<Response, StatusCode> {
    let token = extract_bearer_token(&headers)
        .await
        .ok_or(StatusCode::UNAUTHORIZED)?;

    let client_info = headers
        .get("user-agent")
        .and_then(|ua| ua.to_str().ok())
        .unwrap_or("unknown");

    if !state.is_valid_token(&token, &Role::Client, client_info) {
        return Err(StatusCode::UNAUTHORIZED);
    }

    // Check protocol version compatibility
    if !is_version_supported(query.version) {
        warn!(
            "Client requested unsupported protocol version: {}",
            query.version.unwrap_or(0)
        );
        return Err(StatusCode::BAD_REQUEST);
    }

    Ok(ws.on_upgrade(move |socket| async move {
        handle_websocket_connection(socket, Role::Client, query.job_category, state).await
    }))
}

async fn handle_worker_connection(
    ws: WebSocketUpgrade,
    Query(query): Query<ConnectQuery>,
    headers: HeaderMap,
    State(state): State<Arc<BrokerState>>,
) -> Result<Response, StatusCode> {
    let token = extract_bearer_token(&headers)
        .await
        .ok_or(StatusCode::UNAUTHORIZED)?;

    let client_info = headers
        .get("user-agent")
        .and_then(|ua| ua.to_str().ok())
        .unwrap_or("unknown");

    if !state.is_valid_token(&token, &Role::Worker, client_info) {
        return Err(StatusCode::UNAUTHORIZED);
    }

    // Check protocol version compatibility
    if !is_version_supported(query.version) {
        warn!(
            "Worker requested unsupported protocol version: {}",
            query.version.unwrap_or(0)
        );
        return Err(StatusCode::BAD_REQUEST);
    }

    Ok(ws.on_upgrade(move |socket| async move {
        handle_websocket_connection(socket, Role::Worker, query.job_category, state).await
    }))
}

async fn handle_websocket_connection(
    socket: WebSocket,
    role: Role,
    job_category: String,
    state: Arc<BrokerState>,
) {
    let connection_id = Uuid::new_v4();
    info!(
        "New {} connection {} for category {}",
        if matches!(role, Role::Client) {
            "client"
        } else {
            "worker"
        },
        connection_id,
        job_category
    );

    let (mut sender, mut receiver) = socket.split();
    let (tx, mut rx) = mpsc::unbounded_channel::<WsMessage>();

    // Store this connection in the global map
    state.connections.insert(
        connection_id,
        ConnectionInfo {
            sender: tx.clone(),
            peer_id: None,
        },
    );

    // Create pending connection for pairing
    let pending_conn = PendingConnection {
        id: connection_id,
        role: role.clone(),
        job_category: job_category.clone(),
        sender: tx.clone(),
        created_at: Instant::now(),
    };

    // Try to pair with waiting counterpart
    let paired_conn = state.add_waiting_connection(pending_conn);

    let peer_id = if let Some(peer) = paired_conn {
        info!("Immediately paired: {} with {}", connection_id, peer.id);

        // Update both connections to know about each other
        if let Some(mut my_info) = state.connections.get_mut(&connection_id) {
            my_info.peer_id = Some(peer.id);
        }

        // Notify waiting peer and update its peer_id
        if let Some(mut peer_info) = state.connections.get_mut(&peer.id) {
            peer_info.peer_id = Some(connection_id);
            // Notify waiting peer that it's been paired
            let _ = peer_info.sender.send(WsMessage::Text("__PAIRED__".into()));
        }

        Some(peer.id)
    } else {
        // Wait for pairing
        info!("Connection {} waiting for peer", connection_id);
        let timeout = Duration::from_millis(state.config.pair_timeout_ms);
        let deadline = Instant::now() + timeout;

        loop {
            tokio::select! {
                // Check for messages (including pairing notification)
                msg = rx.recv() => {
                    if let Some(WsMessage::Text(text)) = msg {
                        if text.as_str() == "__PAIRED__" {
                            // We've been paired! Find our peer
                            let peer_id = state.connections.get(&connection_id)
                                .and_then(|info| info.peer_id);

                            if let Some(pid) = peer_id {
                                info!("Connection {} paired with {}", connection_id, pid);
                                break peer_id;
                            }
                        }
                        // Other messages ignored while waiting
                    }
                }

                // Timeout check
                _ = tokio::time::sleep_until(deadline.into()) => {
                    warn!("Connection {} timed out waiting for pair", connection_id);
                    let error_msg = ErrorMessage {
                        r#where: "broker".to_string(),
                        stage: "pair".to_string(),
                        message: format!("No {} available for category '{}'",
                            if matches!(role, Role::Client) { "workers" } else { "clients" },
                            job_category),
                        retryable: true,
                    };
                    let _ = sender.send(WsMessage::Text(format!("E{}",
                        serde_json::to_string(&error_msg).unwrap_or_default()).into())).await;

                    // Clean up and exit
                    state.remove_waiting_connection(connection_id);
                    state.connections.remove(&connection_id);
                    return;
                }
            }
        }
    };

    // At this point we're paired - start relaying
    if let Some(peer_id) = peer_id {
        info!("Starting relay between {} and {}", connection_id, peer_id);

        // Relay incoming WebSocket messages to peer
        let state_clone = state.clone();
        let conn_id = connection_id;
        let relay_to_peer = tokio::spawn(async move {
            while let Some(Ok(msg)) = receiver.next().await {
                debug!("Received WebSocket message from {}: {:?}", conn_id, msg);
                debug!(
                    "Relaying message from {} to peer {}: {:?}",
                    conn_id, peer_id, msg
                );
                // Look up peer's sender and forward
                if let Some(peer_info) = state_clone.connections.get(&peer_id) {
                    if peer_info.sender.send(msg).is_err() {
                        debug!("Failed to send message to peer {}", peer_id);
                        break;
                    }
                } else {
                    debug!("Peer {} disconnected", peer_id);
                    break; // Peer disconnected
                }
            }
            info!("Relay to peer stopped for {}", conn_id);
        });

        // Relay messages from channel to WebSocket
        let relay_from_peer = tokio::spawn(async move {
            while let Some(msg) = rx.recv().await {
                // Skip pairing notifications
                if let WsMessage::Text(text) = &msg {
                    if text.as_str() == "__PAIRED__" {
                        continue;
                    }
                }
                if sender.send(msg).await.is_err() {
                    break;
                }
            }
            info!("Relay from peer stopped for {}", connection_id);
        });

        // Wait for either relay to finish
        tokio::select! {
            _ = relay_to_peer => {},
            _ = relay_from_peer => {},
        }
    }

    // Clean up
    info!("Cleaning up connection {}", connection_id);

    // If this connection has a peer, close the peer's connection too
    if let Some(peer_id) = state
        .connections
        .get(&connection_id)
        .and_then(|info| info.peer_id)
    {
        info!(
            "Closing peer connection {} due to disconnection of {}",
            peer_id, connection_id
        );

        // Send a close frame to the peer before removing the connection
        if let Some(peer_info) = state.connections.get(&peer_id) {
            let _ = peer_info.sender.send(WsMessage::Close(None));
        }

        // Remove the peer's connection from state
        state.connections.remove(&peer_id);
        state.remove_waiting_connection(peer_id);
    }

    state.remove_waiting_connection(connection_id);
    state.connections.remove(&connection_id);
}

pub async fn run_broker(config: BrokerConfig) -> Result<()> {
    // Validate configuration
    if config.client_tokens.is_empty() {
        bail!("No client tokens configured. Please add client_tokens to your config file or set them via environment variables.");
    }
    if config.worker_tokens.is_empty() {
        bail!("No worker tokens configured. Please add worker_tokens to your config file or set them via environment variables.");
    }

    info!(
        "Broker configured with {} client tokens and {} worker tokens",
        config.client_tokens.len(),
        config.worker_tokens.len()
    );

    let state = Arc::new(BrokerState::new(config.clone()));

    // Spawn cleanup task
    let cleanup_state = state.clone();
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_secs(30));
        loop {
            interval.tick().await;
            cleanup_state.cleanup_expired_connections();
        }
    });

    let app = Router::new()
        .route("/ws/client", get(handle_client_connection))
        .route("/ws/worker", get(handle_worker_connection))
        .with_state(state);

    info!("Starting broker on {}", config.listen_addr);
    let listener = TcpListener::bind(&config.listen_addr).await?;
    axum::serve(listener, app).await?;

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::{HeaderMap, HeaderValue};
    use tokio::sync::mpsc;

    fn create_test_config() -> BrokerConfig {
        BrokerConfig {
            listen_addr: "127.0.0.1:0".to_string(),
            client_tokens: vec!["test_client_token".to_string()],
            worker_tokens: vec!["test_worker_token".to_string()],
            pair_timeout_ms: 1000, // Short timeout for tests
        }
    }

    #[test]
    fn test_broker_config_default() {
        let config = BrokerConfig::default();
        assert_eq!(config.listen_addr, "0.0.0.0:8080");
        assert!(config.client_tokens.is_empty()); // No default tokens for security
        assert!(config.worker_tokens.is_empty()); // No default tokens for security
        assert_eq!(config.pair_timeout_ms, 30000);
    }

    #[test]
    fn test_broker_state_token_validation() {
        let config = create_test_config();
        let state = BrokerState::new(config);

        // Test valid client token
        assert!(state.is_valid_token("test_client_token", &Role::Client, "test"));
        // Test invalid client token
        assert!(!state.is_valid_token("invalid_token", &Role::Client, "test"));
        // Test valid worker token
        assert!(state.is_valid_token("test_worker_token", &Role::Worker, "test"));
        // Test invalid worker token
        assert!(!state.is_valid_token("invalid_token", &Role::Worker, "test"));

        // Test cross-role validation (client token for worker role)
        assert!(!state.is_valid_token("test_client_token", &Role::Worker, "test"));
        assert!(!state.is_valid_token("test_worker_token", &Role::Client, "test"));
    }

    #[test]
    fn test_pending_connection_creation() {
        let (tx, _rx) = mpsc::unbounded_channel();
        let conn = PendingConnection {
            id: Uuid::new_v4(),
            role: Role::Client,
            job_category: "test".to_string(),
            sender: tx,
            created_at: Instant::now(),
        };

        assert_eq!(conn.role, Role::Client);
        assert_eq!(conn.job_category, "test");
    }

    #[test]
    fn test_extract_bearer_token() {
        let rt = tokio::runtime::Runtime::new().unwrap();

        rt.block_on(async {
            let mut headers = HeaderMap::new();

            // Test valid Bearer token
            headers.insert(
                "authorization",
                HeaderValue::from_static("Bearer test_token_123"),
            );
            let token = extract_bearer_token(&headers).await;
            assert_eq!(token, Some("test_token_123".to_string()));

            // Test missing authorization header
            headers.clear();
            let token = extract_bearer_token(&headers).await;
            assert_eq!(token, None);

            // Test invalid authorization format
            headers.insert("authorization", HeaderValue::from_static("Basic dGVzdA=="));
            let token = extract_bearer_token(&headers).await;
            assert_eq!(token, None);

            // Test empty Bearer token
            headers.insert("authorization", HeaderValue::from_static("Bearer "));
            let token = extract_bearer_token(&headers).await;
            assert_eq!(token, Some("".to_string()));

            // Test Bearer with spaces
            headers.insert(
                "authorization",
                HeaderValue::from_static("Bearer token with spaces"),
            );
            let token = extract_bearer_token(&headers).await;
            assert_eq!(token, Some("token with spaces".to_string()));
        });
    }

    #[test]
    fn test_connection_pairing_client_first() {
        let config = create_test_config();
        let state = BrokerState::new(config);

        let (client_tx, _client_rx) = mpsc::unbounded_channel();
        let (worker_tx, _worker_rx) = mpsc::unbounded_channel();

        // Add client first
        let client_conn = PendingConnection {
            id: Uuid::new_v4(),
            role: Role::Client,
            job_category: "compute".to_string(),
            sender: client_tx,
            created_at: Instant::now(),
        };

        // No pairing should occur (no workers available)
        let paired = state.add_waiting_connection(client_conn);
        assert!(paired.is_none());

        // Verify client is in waiting list
        assert_eq!(state.waiting_clients.get("compute").unwrap().len(), 1);
        assert_eq!(
            state
                .waiting_workers
                .get("compute")
                .map(|w| w.len())
                .unwrap_or(0),
            0
        );

        // Add worker for same category
        let worker_conn = PendingConnection {
            id: Uuid::new_v4(),
            role: Role::Worker,
            job_category: "compute".to_string(),
            sender: worker_tx,
            created_at: Instant::now(),
        };

        // Pairing should occur
        let paired = state.add_waiting_connection(worker_conn);
        assert!(paired.is_some());
        let paired_client = paired.unwrap();
        assert_eq!(paired_client.role, Role::Client);
        assert_eq!(paired_client.job_category, "compute");

        // Verify both are removed from waiting lists
        assert_eq!(
            state
                .waiting_clients
                .get("compute")
                .map(|c| c.len())
                .unwrap_or(0),
            0
        );
        assert_eq!(
            state
                .waiting_workers
                .get("compute")
                .map(|w| w.len())
                .unwrap_or(0),
            0
        );
    }

    #[test]
    fn test_connection_pairing_worker_first() {
        let config = create_test_config();
        let state = BrokerState::new(config);

        let (client_tx, _client_rx) = mpsc::unbounded_channel();
        let (worker_tx, _worker_rx) = mpsc::unbounded_channel();

        // Add worker first
        let worker_conn = PendingConnection {
            id: Uuid::new_v4(),
            role: Role::Worker,
            job_category: "gpu".to_string(),
            sender: worker_tx,
            created_at: Instant::now(),
        };

        // No pairing should occur (no clients available)
        let paired = state.add_waiting_connection(worker_conn);
        assert!(paired.is_none());

        // Verify worker is in waiting list
        assert_eq!(state.waiting_workers.get("gpu").unwrap().len(), 1);
        assert_eq!(
            state
                .waiting_clients
                .get("gpu")
                .map(|c| c.len())
                .unwrap_or(0),
            0
        );

        // Add client for same category
        let client_conn = PendingConnection {
            id: Uuid::new_v4(),
            role: Role::Client,
            job_category: "gpu".to_string(),
            sender: client_tx,
            created_at: Instant::now(),
        };

        // Pairing should occur
        let paired = state.add_waiting_connection(client_conn);
        assert!(paired.is_some());
        let paired_worker = paired.unwrap();
        assert_eq!(paired_worker.role, Role::Worker);
        assert_eq!(paired_worker.job_category, "gpu");

        // Verify both are removed from waiting lists
        assert_eq!(
            state
                .waiting_clients
                .get("gpu")
                .map(|c| c.len())
                .unwrap_or(0),
            0
        );
        assert_eq!(
            state
                .waiting_workers
                .get("gpu")
                .map(|w| w.len())
                .unwrap_or(0),
            0
        );
    }

    #[test]
    fn test_connection_pairing_different_categories() {
        let config = create_test_config();
        let state = BrokerState::new(config);

        let (client_tx, _client_rx) = mpsc::unbounded_channel();
        let (worker_tx, _worker_rx) = mpsc::unbounded_channel();

        // Add client for "compute" category
        let client_conn = PendingConnection {
            id: Uuid::new_v4(),
            role: Role::Client,
            job_category: "compute".to_string(),
            sender: client_tx,
            created_at: Instant::now(),
        };

        let paired = state.add_waiting_connection(client_conn);
        assert!(paired.is_none());

        // Add worker for "gpu" category
        let worker_conn = PendingConnection {
            id: Uuid::new_v4(),
            role: Role::Worker,
            job_category: "gpu".to_string(),
            sender: worker_tx,
            created_at: Instant::now(),
        };

        // No pairing should occur (different categories)
        let paired = state.add_waiting_connection(worker_conn);
        assert!(paired.is_none());

        // Verify both are in their respective waiting lists
        assert_eq!(state.waiting_clients.get("compute").unwrap().len(), 1);
        assert_eq!(state.waiting_workers.get("gpu").unwrap().len(), 1);
        assert_eq!(
            state
                .waiting_clients
                .get("gpu")
                .map(|c| c.len())
                .unwrap_or(0),
            0
        );
        assert_eq!(
            state
                .waiting_workers
                .get("compute")
                .map(|w| w.len())
                .unwrap_or(0),
            0
        );
    }

    #[test]
    fn test_multiple_connections_same_category() {
        let config = create_test_config();
        let state = BrokerState::new(config);

        // Add multiple clients
        for _i in 0..3 {
            let (tx, _rx) = mpsc::unbounded_channel();
            let client_conn = PendingConnection {
                id: Uuid::new_v4(),
                role: Role::Client,
                job_category: "test".to_string(),
                sender: tx,
                created_at: Instant::now(),
            };
            let paired = state.add_waiting_connection(client_conn);
            assert!(paired.is_none());
        }

        assert_eq!(state.waiting_clients.get("test").unwrap().len(), 3);

        // Add one worker - should pair with one client
        let (worker_tx, _worker_rx) = mpsc::unbounded_channel();
        let worker_conn = PendingConnection {
            id: Uuid::new_v4(),
            role: Role::Worker,
            job_category: "test".to_string(),
            sender: worker_tx,
            created_at: Instant::now(),
        };

        let paired = state.add_waiting_connection(worker_conn);
        assert!(paired.is_some());
        assert_eq!(paired.unwrap().role, Role::Client);

        // Should have 2 clients remaining
        assert_eq!(state.waiting_clients.get("test").unwrap().len(), 2);
        assert_eq!(
            state
                .waiting_workers
                .get("test")
                .map(|w| w.len())
                .unwrap_or(0),
            0
        );
    }

    #[tokio::test]
    async fn test_cleanup_expired_connections() {
        let config = BrokerConfig {
            pair_timeout_ms: 10, // Very short timeout for test
            ..create_test_config()
        };
        let state = BrokerState::new(config);

        let (client_tx, _client_rx) = mpsc::unbounded_channel();
        let (worker_tx, _worker_rx) = mpsc::unbounded_channel();

        // Add connections to different categories so they don't pair
        let client_conn = PendingConnection {
            id: Uuid::new_v4(),
            role: Role::Client,
            job_category: "test_client".to_string(),
            sender: client_tx,
            created_at: Instant::now(),
        };

        let worker_conn = PendingConnection {
            id: Uuid::new_v4(),
            role: Role::Worker,
            job_category: "test_worker".to_string(),
            sender: worker_tx,
            created_at: Instant::now(),
        };

        state.add_waiting_connection(client_conn);
        state.add_waiting_connection(worker_conn);

        assert_eq!(state.waiting_clients.get("test_client").unwrap().len(), 1);
        assert_eq!(state.waiting_workers.get("test_worker").unwrap().len(), 1);

        // Wait for timeout
        tokio::time::sleep(Duration::from_millis(20)).await;

        // Run cleanup
        state.cleanup_expired_connections();

        // Connections should be cleaned up
        assert_eq!(
            state
                .waiting_clients
                .get("test_client")
                .map(|c| c.len())
                .unwrap_or(0),
            0
        );
        assert_eq!(
            state
                .waiting_workers
                .get("test_worker")
                .map(|w| w.len())
                .unwrap_or(0),
            0
        );
    }

    #[test]
    fn test_connect_query_deserialization() {
        // Test with version
        let query_str = "job_category=compute&version=0";
        let query: ConnectQuery = serde_urlencoded::from_str(query_str).unwrap();
        assert_eq!(query.job_category, "compute");
        assert_eq!(query.version, Some(0));

        // Test without version
        let query_str = "job_category=gpu";
        let query: ConnectQuery = serde_urlencoded::from_str(query_str).unwrap();
        assert_eq!(query.job_category, "gpu");
        assert_eq!(query.version, None);

        // Test with special characters in job category
        let query_str = "job_category=data-processing&version=1";
        let query: ConnectQuery = serde_urlencoded::from_str(query_str).unwrap();
        assert_eq!(query.job_category, "data-processing");
        assert_eq!(query.version, Some(1));
    }

    #[test]
    fn test_is_version_supported() {
        // Test supported versions
        assert!(is_version_supported(None)); // No version specified
        assert!(is_version_supported(Some(0))); // Version 0

        // Test unsupported versions
        assert!(!is_version_supported(Some(1))); // Version 1
        assert!(!is_version_supported(Some(2))); // Version 2
        assert!(!is_version_supported(Some(999))); // High version number
        assert!(!is_version_supported(Some(u32::MAX))); // Maximum value
    }
}
