use axum::{
    extract::{
        ws::{Message, WebSocket, WebSocketUpgrade},
        State,
    },
    response::{Html, IntoResponse},
    routing::get,
    Router,
};
use futures::{SinkExt, StreamExt};
use oc_gateway_client::client::GatewayClient;
use serde::{Deserialize, Serialize};
use std::{env, path::PathBuf, sync::Arc, time::{SystemTime, UNIX_EPOCH}};
use tokio::sync::{mpsc, Mutex};
use tower_http::cors::CorsLayer;
use tracing_subscriber;

mod persist;

#[derive(Clone)]
struct AppState {
    gateway_url: String,
    gateway_token: String,
    gateway_client: Arc<Mutex<Option<GatewayClient>>>,
    message_log: PathBuf,
}

#[derive(Serialize, Deserialize)]
struct ChatRequest {
    message: String,
}

#[derive(Serialize, Deserialize, Debug)]
struct ChatResponse {
    content: Option<String>,
    done: Option<bool>,
    error: Option<String>,
}

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt::init();

    let gateway_url = env::var("OC_WS_URL")
        .unwrap_or_else(|_| "ws://localhost:18789".to_string());
    let gateway_token = env::var("OC_TOKEN")
        .unwrap_or_else(|_| "f8f648f9c98b67bf6322840403d88544de684f113524575f".to_string());
    
    let message_log = env::var("HANK_REST_MESSAGES")
        .map(PathBuf::from)
        .unwrap_or_else(|_| persist::default_path());
    
    println!("🌐 Hank Web starting...");
    println!("📡 Gateway: {}", gateway_url);
    println!("💾 Message log: {}", message_log.display());

    let state = Arc::new(AppState {
        gateway_url: gateway_url.clone(),
        gateway_token: gateway_token.clone(),
        gateway_client: Arc::new(Mutex::new(None)),
        message_log,
    });

    // Initialize gateway client
    tokio::spawn({
        let state = state.clone();
        async move {
            if let Err(e) = init_gateway_client(&state).await {
                eprintln!("⚠️  Gateway init failed: {}", e);
            }
        }
    });

    let app = Router::new()
        .route("/", get(index_handler))
        .route("/ws", get(ws_handler))
        .route("/config", get(config_handler))
        .route("/health", get(health_handler))
        .layer(CorsLayer::permissive())
        .with_state(state);

    let addr = "0.0.0.0:3000";
    println!("🚀 Listening on http://{}", addr);
    
    let listener = tokio::net::TcpListener::bind(addr).await.unwrap();
    axum::serve(listener, app).await.unwrap();
}

async fn init_gateway_client(state: &AppState) -> Result<(), Box<dyn std::error::Error>> {
    let (pair_tx, mut pair_rx) = mpsc::channel(1);
    
    let mut client = GatewayClient::new(&state.gateway_url)
        .token(&state.gateway_token)
        .client_id("cli")
        .client_mode("cli")
        .pair_notifier(pair_tx);

    println!("🔌 Connecting to Gateway...");
    client.connect().await?;
    
    // Check for pairing request
    if let Ok(device_id) = pair_rx.try_recv() {
        println!("⚠️  Device pairing required!");
        println!("   Run: openclaw devices approve {}", device_id);
        println!("   Waiting for approval...");
        // In production, you'd want to handle this more gracefully
    }

    if let Some(session_key) = &client.main_session_key {
        println!("✅ Connected! Session: {}", session_key);
    } else {
        println!("⚠️  Connected but no session key (pairing pending?)");
    }

    *state.gateway_client.lock().await = Some(client);
    Ok(())
}

async fn health_handler() -> impl IntoResponse {
    "OK"
}

#[derive(Serialize)]
struct ConfigResponse {
    gateway_url: String,
    hank_server: String,
}

async fn index_handler() -> Html<&'static str> {
    Html(include_str!("../static/index.html"))
}

async fn config_handler(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    let hank_server = env::var("HANK_REST_URL")
        .unwrap_or_else(|_| "http://localhost:8080".to_string());
    
    axum::Json(ConfigResponse {
        gateway_url: state.gateway_url.clone(),
        hank_server,
    })
}

async fn ws_handler(
    ws: WebSocketUpgrade,
    State(state): State<Arc<AppState>>,
) -> impl IntoResponse {
    ws.on_upgrade(move |socket| handle_socket(socket, state))
}

async fn send_session_history(
    sender: &mut futures::stream::SplitSink<WebSocket, Message>,
    state: &AppState,
) -> Result<(), Box<dyn std::error::Error>> {
    let mut client_lock = state.gateway_client.lock().await;
    let client = match client_lock.as_mut() {
        Some(c) => c,
        None => return Ok(()), // Gateway not connected yet
    };

    let session_key = "agent:main:rest";
    
    // Request session history from gateway
    let result = client.request(
        "sessions.preview",
        serde_json::json!({
            "sessionKey": session_key,
            "limit": 50
        })
    ).await?;

    // Parse and send history messages
    if let Some(messages) = result.get("messages").and_then(|m| m.as_array()) {
        for msg in messages {
            if let (Some(role), Some(content)) = (
                msg.get("role").and_then(|r| r.as_str()),
                msg.get("content").and_then(|c| c.as_array())
            ) {
                // Extract text from content blocks
                let text = content.iter()
                    .filter_map(|block| {
                        if block.get("type")?.as_str()? == "text" {
                            block.get("text")?.as_str()
                        } else {
                            None
                        }
                    })
                    .collect::<Vec<_>>()
                    .join("");

                if !text.is_empty() {
                    let history_msg = serde_json::json!({
                        "type": "history",
                        "role": role,
                        "content": text
                    });
                    sender.send(Message::Text(history_msg.to_string().into())).await?;
                }
            }
        }
    }

    // Send history-end marker
    let done = serde_json::json!({ "type": "history_done" });
    sender.send(Message::Text(done.to_string().into())).await?;

    Ok(())
}

async fn handle_socket(socket: WebSocket, state: Arc<AppState>) {
    let (mut sender, mut receiver) = socket.split();

    // Send session history on connect
    if let Err(e) = send_session_history(&mut sender, &state).await {
        eprintln!("⚠️  Failed to send session history: {}", e);
    }

    while let Some(Ok(msg)) = receiver.next().await {
        if let Message::Text(text) = msg {
            // Parse incoming message
            let request: ChatRequest = match serde_json::from_str(&text) {
                Ok(r) => r,
                Err(_) => continue,
            };

            // Log user message
            log_message(&state, "user", &request.message).await;

            // Get gateway client
            let mut client_lock = state.gateway_client.lock().await;
            let client = match client_lock.as_mut() {
                Some(c) => c,
                None => {
                    let error = serde_json::json!({
                        "error": "Gateway not connected"
                    });
                    let _ = sender.send(Message::Text(error.to_string().into())).await;
                    continue;
                }
            };

            // Use shared session with hank-rest
            let session_key = "agent:main:rest".to_string();

            // Send chat message
            match client.chat(&request.message, &session_key).await {
                Ok(mut rx) => {
                    // Stream response chunks (plain strings)
                    let mut full_response = String::new();
                    while let Some(chunk) = rx.recv().await {
                        full_response.push_str(&chunk);
                        let response = serde_json::json!({
                            "content": chunk
                        });
                        if sender.send(Message::Text(response.to_string().into())).await.is_err() {
                            return;
                        }
                    }
                    
                    // Log assistant response
                    log_message(&state, "assistant", &full_response).await;
                    
                    // Send done signal
                    let done = serde_json::json!({ "done": true });
                    let _ = sender.send(Message::Text(done.to_string().into())).await;
                }
                Err(e) => {
                    let error = serde_json::json!({
                        "error": format!("Chat failed: {}", e)
                    });
                    let _ = sender.send(Message::Text(error.to_string().into())).await;
                }
            }
        }
    }
}

async fn log_message(state: &AppState, role: &str, content: &str) {
    let timestamp = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64;
    
    let entry = persist::MessageEntry {
        role: role.to_string(),
        content: content.to_string(),
        timestamp,
    };
    
    if let Err(e) = persist::append_message(&state.message_log, &entry) {
        eprintln!("⚠️  Failed to log message: {}", e);
    }
}
