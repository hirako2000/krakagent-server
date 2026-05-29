use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::{broadcast, Mutex, mpsc};
use tokio_tungstenite::tungstenite::Message;
use crate::dsl::StrategyScheduler;
use crate::llm::LlmConfig;
use sqlx::sqlite::SqlitePool;

pub type ClientMap = Arc<Mutex<HashMap<String, mpsc::UnboundedSender<Message>>>>;

#[derive(Clone)]
pub struct AppState {
    clients: ClientMap,
    pub scheduler: Arc<StrategyScheduler>,
    pub event_tx: Arc<broadcast::Sender<String>>,
    pub pool: SqlitePool,
    pub llm_config: Option<LlmConfig>,
}

impl AppState {
    pub async fn new(pool: SqlitePool, llm_config: Option<LlmConfig>) -> Self {
        let (tx, _) = broadcast::channel(10000);
        let event_tx = Arc::new(tx);
        
        Self {
            clients: Arc::new(Mutex::new(HashMap::new())),
            scheduler: Arc::new(StrategyScheduler::new(pool.clone(), event_tx.clone()).await),
            event_tx,
            pool,
            llm_config,
        }
    }
    
    pub async fn add_client(&self, id: String, sender: mpsc::UnboundedSender<Message>) {
        let mut clients = self.clients.lock().await;
        clients.insert(id, sender);
    }
    
    pub async fn remove_client(&self, id: &str) {
        let mut clients = self.clients.lock().await;
        clients.remove(id);
    }
    
    pub async fn send_to_client(&self, client_id: &str, message: String) {
        let clients = self.clients.lock().await;
        if let Some(sender) = clients.get(client_id) {
            let _ = sender.send(Message::Text(message.into()));
        }
    }
    
    pub async fn broadcast(&self, message: String) {
        let clients = self.clients.lock().await;
        for (_, sender) in clients.iter() {
            let _ = sender.send(Message::Text(message.clone().into()));
        }
    }
    
    // Forward strategy events to all connected clients
    pub fn start_event_forwarding(&self) {
        let event_tx = self.event_tx.clone();
        let clients = self.clients.clone();
        
        tokio::spawn(async move {
            let mut rx = event_tx.subscribe();
            while let Ok(event) = rx.recv().await {
                let clients_guard = clients.lock().await;
                for (_, sender) in clients_guard.iter() {
                    let _ = sender.send(Message::Text(event.clone().into()));
                }
            }
        });
    }
}
