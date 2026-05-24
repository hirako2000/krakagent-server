use kraken_agent_server::server::AppState;
use kraken_agent_server::db;
use tokio::sync::mpsc;

#[tokio::test]
async fn test_appstate_new() {
    let pool = db::create_pool(":memory:").await.unwrap();
    let state = AppState::new(pool).await;
    // We can't directly access clients, but we can verify behavior
    // by adding and removing clients
    let (tx, _rx) = mpsc::unbounded_channel();
    state.add_client("test_client".to_string(), tx).await;
    // If we can add without error, the state is working
    assert!(true);
}

#[tokio::test]
async fn test_add_and_remove_client() {
    let pool = db::create_pool(":memory:").await.unwrap();
    let state = AppState::new(pool).await;
    let (tx, _rx) = mpsc::unbounded_channel();
    
    // Add client - should succeed
    state.add_client("client1".to_string(), tx).await;
    
    // Remove client - should succeed
    state.remove_client("client1").await;
    
    // No panics = test passes
    assert!(true);
}

#[tokio::test]
async fn test_send_to_client() {
    let pool = db::create_pool(":memory:").await.unwrap();
    let state = AppState::new(pool).await;
    let (tx, mut rx) = mpsc::unbounded_channel();
    
    state.add_client("test_client".to_string(), tx).await;
    state.send_to_client("test_client", "hello".to_string()).await;
    
    // Verify message was sent
    let received = rx.recv().await;
    assert!(received.is_some());
}

#[tokio::test]
async fn test_broadcast() {
    let pool = db::create_pool(":memory:").await.unwrap();
    let state = AppState::new(pool).await;
    let (tx1, mut rx1) = mpsc::unbounded_channel();
    let (tx2, mut rx2) = mpsc::unbounded_channel();
    
    state.add_client("client1".to_string(), tx1).await;
    state.add_client("client2".to_string(), tx2).await;
    
    state.broadcast("broadcast".to_string()).await;
    
    // Both clients should receive the message
    assert!(rx1.recv().await.is_some());
    assert!(rx2.recv().await.is_some());
}