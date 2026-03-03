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
use std::{env, sync::Arc};
use tokio::sync::{mpsc, Mutex};
use tower_http::cors::CorsLayer;
use tracing_subscriber;

#[derive(Clone)]
struct AppState {
    gateway_url: String,
    gateway_token: String,
    gateway_client: Arc<Mutex<Option<GatewayClient>>>,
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
    
    println!("🌐 Hank Web starting...");
    println!("📡 Gateway: {}", gateway_url);

    let state = Arc::new(AppState {
        gateway_url: gateway_url.clone(),
        gateway_token: gateway_token.clone(),
        gateway_client: Arc::new(Mutex::new(None)),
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
        .client_id("hank-web")
        .client_mode("web")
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
}

async fn index_handler() -> Html<&'static str> {
    Html(include_str!("../static/index.html"))
}

async fn config_handler(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    axum::Json(ConfigResponse {
        gateway_url: state.gateway_url.clone(),
    })
}

async fn ws_handler(
    ws: WebSocketUpgrade,
    State(state): State<Arc<AppState>>,
) -> impl IntoResponse {
    ws.on_upgrade(move |socket| handle_socket(socket, state))
}

async fn handle_socket(socket: WebSocket, state: Arc<AppState>) {
    let (mut sender, mut receiver) = socket.split();

    while let Some(Ok(msg)) = receiver.next().await {
        if let Message::Text(text) = msg {
            // Parse incoming message
            let request: ChatRequest = match serde_json::from_str(&text) {
                Ok(r) => r,
                Err(_) => continue,
            };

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

            let session_key = match &client.main_session_key {
                Some(key) => key.clone(),
                None => {
                    let error = serde_json::json!({
                        "error": "No session key (device pairing pending?)"
                    });
                    let _ = sender.send(Message::Text(error.to_string().into())).await;
                    continue;
                }
            };

            // Send chat message
            match client.chat(&request.message, &session_key).await {
                Ok(mut rx) => {
                    // Stream response chunks (plain strings)
                    while let Some(chunk) = rx.recv().await {
                        let response = serde_json::json!({
                            "content": chunk
                        });
                        if sender.send(Message::Text(response.to_string().into())).await.is_err() {
                            return;
                        }
                    }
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
