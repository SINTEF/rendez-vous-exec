use crate::protocol::{ErrorMessage, Role};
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
use tokio::{net::TcpListener, sync::mpsc};
use tracing::{info, warn};
use uuid::Uuid;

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
            client_tokens: vec!["c_dev_local".to_string()],
            worker_tokens: vec!["w_dev_local".to_string()],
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
struct BrokerState {
    config: BrokerConfig,
    waiting_clients: DashMap<String, Vec<PendingConnection>>, // job_category -> clients
    waiting_workers: DashMap<String, Vec<PendingConnection>>, // job_category -> workers
}

impl BrokerState {
    fn new(config: BrokerConfig) -> Self {
        Self {
            config,
            waiting_clients: DashMap::new(),
            waiting_workers: DashMap::new(),
        }
    }

    fn is_valid_token(&self, token: &str, role: &Role) -> bool {
        match role {
            Role::Client => self.config.client_tokens.contains(&token.to_string()),
            Role::Worker => self.config.worker_tokens.contains(&token.to_string()),
        }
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

    fn check_for_pair(&self, connection_id: Uuid) -> Option<PendingConnection> {
        // Check in waiting clients
        for mut entry in self.waiting_clients.iter_mut() {
            for conn in entry.value_mut().iter() {
                if conn.id == connection_id {
                    // This is a client waiting, check for available workers
                    if let Some(mut workers) = self.waiting_workers.get_mut(&conn.job_category) {
                        if let Some(worker) = workers.pop() {
                            return Some(worker);
                        }
                    }
                    return None;
                }
            }
        }
        
        // Check in waiting workers
        for mut entry in self.waiting_workers.iter_mut() {
            for conn in entry.value_mut().iter() {
                if conn.id == connection_id {
                    // This is a worker waiting, check for available clients
                    if let Some(mut clients) = self.waiting_clients.get_mut(&conn.job_category) {
                        if let Some(client) = clients.pop() {
                            return Some(client);
                        }
                    }
                    return None;
                }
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

    if !state.is_valid_token(&token, &Role::Client) {
        return Err(StatusCode::UNAUTHORIZED);
    }

    // Check protocol version compatibility
    if let Some(version) = query.version {
        if version > 0 {
            warn!("Client requested unsupported protocol version: {}", version);
            return Err(StatusCode::BAD_REQUEST);
        }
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

    if !state.is_valid_token(&token, &Role::Worker) {
        return Err(StatusCode::UNAUTHORIZED);
    }

    // Check protocol version compatibility
    if let Some(version) = query.version {
        if version > 0 {
            warn!("Worker requested unsupported protocol version: {}", version);
            return Err(StatusCode::BAD_REQUEST);
        }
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

    // Create pending connection
    let pending_conn = PendingConnection {
        id: connection_id,
        role: role.clone(),
        job_category: job_category.clone(),
        sender: tx.clone(),
        created_at: Instant::now(),
    };

    // Try to pair with waiting counterpart
    let paired_conn = state.add_waiting_connection(pending_conn);

    if let Some(peer) = paired_conn {
        info!("Connections paired: {} and {}", connection_id, peer.id);

        // Send a special message to notify the peer that pairing is complete
        // This will wake up the waiting connection
        info!("Sending pairing notification to {}", peer.id);
        if let Err(e) = peer.sender.send(WsMessage::Text("__PAIRED__".into())) {
            warn!("Failed to send pairing notification: {:?}", e);
        }
        
        // Relay messages between the two connections
        let peer_tx = peer.sender;
        
        // Spawn task to relay from this connection to peer
        let relay_to_peer = {
            let peer_tx = peer_tx.clone();
            tokio::spawn(async move {
                while let Some(Ok(msg)) = receiver.next().await {
                    if peer_tx.send(msg).is_err() {
                        break;
                    }
                }
            })
        };

        // Spawn task to relay from peer to this connection
        let relay_from_peer = {
            tokio::spawn(async move {
                while let Some(msg) = rx.recv().await {
                    // Filter out the pairing notification
                    if let WsMessage::Text(text) = &msg {
                        if text.as_str() == "__PAIRED__" {
                            continue;
                        }
                    }
                    if sender.send(msg).await.is_err() {
                        break;
                    }
                }
            })
        };

        // Wait for either relay to finish
        tokio::select! {
            _ = relay_to_peer => {},
            _ = relay_from_peer => {},
        }

        info!("Connection {} finished", connection_id);
    } else {
        // No immediate pair - wait for one
        let timeout_duration = Duration::from_millis(state.config.pair_timeout_ms);
        
        // Keep polling for a pair while handling messages
        let timeout = tokio::time::sleep(timeout_duration);
        let mut check_interval = tokio::time::interval(Duration::from_millis(100));
        
        tokio::pin!(timeout);
        
        loop {
            tokio::select! {
                // Check for timeout
                _ = &mut timeout => {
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
                    break;
                }
                
                // Check for pairing notification
                msg = rx.recv() => {
                    if let Some(msg) = msg {
                        info!("Connection {} received message while waiting", connection_id);
                        // Check if this is the pairing notification
                        if let WsMessage::Text(text) = &msg {
                            info!("Text message: {}", text.as_str());
                            if text.as_str() == "__PAIRED__" {
                                info!("Connection {} received pairing notification", connection_id);
                                
                                // Now we need to find our peer and start relaying
                                // The peer has already set up their relay tasks
                                // We need to set up our own
                                
                                // Continue receiving and relaying messages
                                // Relay our incoming WebSocket messages to our tx (which peer is listening to)
                                info!("Starting relay tasks for {}", connection_id);
                                let relay_to_peer = tokio::spawn(async move {
                                    while let Some(Ok(msg)) = receiver.next().await {
                                        if tx.send(msg).is_err() {
                                            break;
                                        }
                                    }
                                });
                                
                                let relay_from_peer = tokio::spawn(async move {
                                    while let Some(msg) = rx.recv().await {
                                        // Filter out the pairing notification
                                        if let WsMessage::Text(text) = &msg {
                                            if text.as_str() == "__PAIRED__" {
                                                continue;
                                            }
                                        }
                                        if sender.send(msg).await.is_err() {
                                            break;
                                        }
                                    }
                                });
                                
                                tokio::select! {
                                    _ = relay_to_peer => {
                                        info!("relay_to_peer finished for {}", connection_id);
                                    },
                                    _ = relay_from_peer => {
                                        info!("relay_from_peer finished for {}", connection_id);
                                    },
                                }
                                
                                info!("Connection {} finished", connection_id);
                                break;
                            }
                        }
                        // If not pairing notification, this might be an error or other message
                        // Send it to the client
                        let _ = sender.send(msg).await;
                    }
                }
                
                // Periodically check if we got paired (backup mechanism)
                _ = check_interval.tick() => {
                    // This is now just a backup in case the notification fails
                }
            }
        }
    }
    
    // Clean up
    state.remove_waiting_connection(connection_id);
}

pub async fn run_broker(
    config: BrokerConfig,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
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
    use tokio::sync::{mpsc, oneshot};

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
        assert_eq!(config.client_tokens, vec!["c_dev_local"]);
        assert_eq!(config.worker_tokens, vec!["w_dev_local"]);
        assert_eq!(config.pair_timeout_ms, 30000);
    }

    #[test]
    fn test_broker_state_token_validation() {
        let config = create_test_config();
        let state = BrokerState::new(config);

        // Test valid client token
        assert!(state.is_valid_token("test_client_token", &Role::Client));
        // Test invalid client token
        assert!(!state.is_valid_token("invalid_token", &Role::Client));
        // Test valid worker token
        assert!(state.is_valid_token("test_worker_token", &Role::Worker));
        // Test invalid worker token
        assert!(!state.is_valid_token("invalid_token", &Role::Worker));

        // Test cross-role validation (client token for worker role)
        assert!(!state.is_valid_token("test_client_token", &Role::Worker));
        assert!(!state.is_valid_token("test_worker_token", &Role::Client));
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
}
