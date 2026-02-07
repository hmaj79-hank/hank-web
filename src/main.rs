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
use serde::{Deserialize, Serialize};
use std::{env, sync::Arc};
use tower_http::cors::CorsLayer;
use tracing_subscriber;

#[derive(Clone)]
struct AppState {
    hank_server: String,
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

    let hank_server = env::var("HANK_SERVER")
        .unwrap_or_else(|_| "http://localhost:8080".to_string());
    
    println!("🌐 Hank Web starting...");
    println!("📡 Backend: {}", hank_server);

    let state = Arc::new(AppState { hank_server });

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

async fn health_handler() -> impl IntoResponse {
    "OK"
}

#[derive(Serialize)]
struct ConfigResponse {
    hank_server: String,
}

async fn index_handler() -> Html<&'static str> {
    Html(include_str!("../static/index.html"))
}

async fn config_handler(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    axum::Json(ConfigResponse {
        hank_server: state.hank_server.clone(),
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

            // Send to hank-rest
            let client = reqwest::Client::new();
            let url = format!("{}/chat", state.hank_server);
            
            match client
                .post(&url)
                .json(&serde_json::json!({ "message": request.message }))
                .send()
                .await
            {
                Ok(response) => {
                    // Get full response text and parse line by line
                    match response.text().await {
                        Ok(body) => {
                            for line in body.lines() {
                                if line.trim().is_empty() {
                                    continue;
                                }
                                // Forward to WebSocket client
                                if sender.send(Message::Text(line.to_string().into())).await.is_err() {
                                    return;
                                }
                            }
                            // Always send done signal to unlock client input
                            let done = serde_json::json!({ "done": true });
                            let _ = sender.send(Message::Text(done.to_string().into())).await;
                        }
                        Err(e) => {
                            let error = serde_json::json!({
                                "error": format!("Read error: {}", e)
                            });
                            let _ = sender.send(Message::Text(error.to_string().into())).await;
                        }
                    }
                }
                Err(e) => {
                    let error = serde_json::json!({
                        "error": format!("Connection error: {}", e)
                    });
                    let _ = sender.send(Message::Text(error.to_string().into())).await;
                }
            }
        }
    }
}
