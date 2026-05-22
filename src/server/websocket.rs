use std::net::SocketAddr;
use std::sync::Arc;
use tokio::net::TcpStream;
use tokio::net::TcpListener;
use tokio_tungstenite::{accept_async, tungstenite::Message};
use futures_util::{SinkExt, StreamExt};
use super::types::AppState;
use super::handlers::handle_client_message;

pub struct WebSocketServer {
    state: Arc<AppState>,
}

impl WebSocketServer {
    pub fn new(state: Arc<AppState>) -> Self {
        Self { state }
    }
    
    pub async fn run(&self, listener: TcpListener) -> Result<(), anyhow::Error> {
        while let Ok((stream, addr)) = listener.accept().await {
            log::info!("New connection from: {}", addr);
            let state = Arc::clone(&self.state);
            tokio::spawn(Self::handle_connection(stream, state, addr));
        }
        Ok(())
    }
    
    async fn handle_connection(
        stream: TcpStream,
        state: Arc<AppState>,
        addr: SocketAddr,
    ) -> Result<(), anyhow::Error> {
        let ws_stream = accept_async(stream).await?;
        let (mut sender, mut receiver) = ws_stream.split();
        
        let client_id = format!("{}", addr);
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        
        state.add_client(client_id.clone(), tx).await;
        log::info!("Client {} connected", client_id);
        
        // Send welcome message
        let welcome = serde_json::json!({
            "type": "connected",
            "client_id": client_id,
            "message": "Connected to Kraken Agent Server"
        }).to_string();
        let _ = sender.send(Message::Text(welcome.into())).await;
        
        // Clone for spawn
        let state_clone = Arc::clone(&state);
        let client_id_clone = client_id.clone();
        
        let receive_task = tokio::spawn(async move {
            while let Some(msg) = receiver.next().await {
                match msg {
                    Ok(Message::Text(text)) => {
                        log::debug!("Received from {}: {}", client_id_clone, text);
                        handle_client_message(&state_clone, &client_id_clone, &text).await;
                    }
                    Ok(Message::Close(_)) => {
                        log::info!("Client {} disconnected", client_id_clone);
                        break;
                    }
                    Err(e) => {
                        log::error!("Error receiving message from {}: {}", client_id_clone, e);
                        break;
                    }
                    _ => {}
                }
            }
        });
        
        // Forward queued messages to client
        while let Some(msg) = rx.recv().await {
            if sender.send(msg).await.is_err() {
                break;
            }
        }
        
        state.remove_client(&client_id).await;
        receive_task.abort();
        log::info!("Client {} cleaned up", client_id);
        
        Ok(())
    }
}