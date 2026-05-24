use tokio::net::TcpListener;
use tokio_tungstenite::{connect_async, tungstenite::Message};
use futures_util::{SinkExt, StreamExt};
use kraken_agent_server::server::{AppState, WebSocketServer};
use kraken_agent_server::db;
use std::sync::Arc;

#[tokio::test]
async fn test_websocket_ping() {
    // Setup database for testing
    let pool = db::create_pool(":memory:").await.unwrap();
    
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    
    let state = Arc::new(AppState::new(pool).await);
    let server_handle = tokio::spawn(async move {
        WebSocketServer::new(state).run(listener).await.unwrap();
    });
    
    tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;
    
    let url = format!("ws://127.0.0.1:{}", port);
    let (mut ws_stream, _) = connect_async(&url).await.unwrap();
    
    // First, receive the welcome message
    let welcome = ws_stream.next().await.unwrap().unwrap();
    if let Message::Text(msg) = welcome {
        let json: serde_json::Value = serde_json::from_str(&msg).unwrap();
        assert_eq!(json["type"], "connected");
    }
    
    // Send ping
    ws_stream.send(Message::Text(r#"{"type":"ping"}"#.into())).await.unwrap();
    
    // Now receive the pong response
    let response = ws_stream.next().await.unwrap().unwrap();
    if let Message::Text(msg) = response {
        let json: serde_json::Value = serde_json::from_str(&msg).unwrap();
        assert_eq!(json["type"], "pong");
    } else {
        panic!("Expected text message");
    }
    
    server_handle.abort();
}

#[tokio::test]
async fn test_get_ticker_request() {
    // Setup database for testing
    let pool = db::create_pool(":memory:").await.unwrap();
    
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    
    let state = Arc::new(AppState::new(pool).await);
    let server_handle = tokio::spawn(async move {
        WebSocketServer::new(state).run(listener).await.unwrap();
    });
    
    tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;
    
    let url = format!("ws://127.0.0.1:{}", port);
    let (mut ws_stream, _) = connect_async(&url).await.unwrap();
    
    // Receive welcome message
    let _ = ws_stream.next().await;
    
    // Request ticker
    ws_stream.send(Message::Text(r#"{"type":"get_ticker","pair":"BTC/USD"}"#.into())).await.unwrap();
    
    // Receive ticker response
    let response = ws_stream.next().await.unwrap().unwrap();
    if let Message::Text(msg) = response {
        let json: serde_json::Value = serde_json::from_str(&msg).unwrap();
        assert_eq!(json["type"], "ticker");
        assert_eq!(json["pair"], "BTC/USD");
    } else {
        panic!("Expected text message");
    }
    
    server_handle.abort();
}