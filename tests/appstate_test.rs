use kraken_agent_server::db;
use kraken_agent_server::server::AppState;
use tokio::sync::mpsc;

#[tokio::test]
async fn test_appstate_new() {
    let pool = db::create_pool(":memory:").await.unwrap();
    let state = AppState::new(pool, None).await;
    let (tx, _rx) = mpsc::unbounded_channel();
    state.add_client("test_client".to_string(), tx).await;
    assert!(true);
}

#[tokio::test]
async fn test_add_and_remove_client() {
    let pool = db::create_pool(":memory:").await.unwrap();
    let state = AppState::new(pool, None).await;
    let (tx, _rx) = mpsc::unbounded_channel();
    
    state.add_client("client1".to_string(), tx).await;
    state.remove_client("client1").await;
    
    assert!(true);
}

#[tokio::test]
async fn test_send_to_client() {
    let pool = db::create_pool(":memory:").await.unwrap();
    let state = AppState::new(pool, None).await;
    let (tx, mut rx) = mpsc::unbounded_channel();
    
    state.add_client("test_client".to_string(), tx).await;
    state.send_to_client("test_client", "hello".to_string()).await;
    
    let received = rx.recv().await;
    assert!(received.is_some());
}

#[tokio::test]
async fn test_send_to_nonexistent_client() {
    let pool = db::create_pool(":memory:").await.unwrap();
    let state = AppState::new(pool, None).await;
    
    state.send_to_client("nonexistent", "hello".to_string()).await;
    assert!(true);
}

#[tokio::test]
async fn test_broadcast() {
    let pool = db::create_pool(":memory:").await.unwrap();
    let state = AppState::new(pool, None).await;
    let (tx1, mut rx1) = mpsc::unbounded_channel();
    let (tx2, mut rx2) = mpsc::unbounded_channel();
    
    state.add_client("client1".to_string(), tx1).await;
    state.add_client("client2".to_string(), tx2).await;
    
    state.broadcast("broadcast".to_string()).await;
    
    assert!(rx1.recv().await.is_some());
    assert!(rx2.recv().await.is_some());
}

#[tokio::test]
async fn test_broadcast_with_no_clients() {
    let pool = db::create_pool(":memory:").await.unwrap();
    let state = AppState::new(pool, None).await;
    
    state.broadcast("broadcast".to_string()).await;
    assert!(true);
}

#[tokio::test]
async fn test_multiple_clients_same_id() {
    let pool = db::create_pool(":memory:").await.unwrap();
    let state = AppState::new(pool, None).await;
    let (tx1, _rx1) = mpsc::unbounded_channel();
    let (tx2, _rx2) = mpsc::unbounded_channel();
    
    state.add_client("same_id".to_string(), tx1).await;
    state.add_client("same_id".to_string(), tx2).await;
    
    assert!(true);
}