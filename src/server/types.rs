use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::{broadcast, Mutex, mpsc};
use tokio_tungstenite::tungstenite::Message;
use crate::dsl::StrategyScheduler;
use crate::llm::LlmConfig;
use sqlx::sqlite::SqlitePool;

pub type ClientMap = Arc<Mutex<HashMap<String, mpsc::UnboundedSender<Message>>>>;
pub type TickerSubscribers = Arc<Mutex<HashMap<String, Vec<String>>>>; // pair -> list of client_ids

#[derive(Clone)]
pub struct AppState {
    clients: ClientMap,
    pub scheduler: Arc<StrategyScheduler>,
    pub event_tx: Arc<broadcast::Sender<String>>,
    pub pool: SqlitePool,
    pub llm_config: Option<LlmConfig>,
    pub ticker_subscribers: TickerSubscribers,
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
            ticker_subscribers: Arc::new(Mutex::new(HashMap::new())),
        }
    }
    
    pub async fn add_client(&self, id: String, sender: mpsc::UnboundedSender<Message>) {
        let mut clients = self.clients.lock().await;
        clients.insert(id, sender);
    }
    
    pub async fn remove_client(&self, id: &str) {
        let mut clients = self.clients.lock().await;
        clients.remove(id);
        // Also clean up ticker subscriptions when client disconnects
        self.unsubscribe_client_from_all(id).await;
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
    
    // Ticker subscription management
    pub async fn subscribe_to_ticker(&self, client_id: &str, pair: &str) {
        let mut subs = self.ticker_subscribers.lock().await;
        let entry = subs.entry(pair.to_string()).or_insert_with(Vec::new);
        if !entry.contains(&client_id.to_string()) {
            entry.push(client_id.to_string());
            log::info!("Client {} subscribed to ticker {}", client_id, pair);
        }
    }
    
    pub async fn unsubscribe_from_ticker(&self, client_id: &str, pair: &str) {
        let mut subs = self.ticker_subscribers.lock().await;
        if let Some(entry) = subs.get_mut(pair) {
            entry.retain(|id| id != client_id);
            if entry.is_empty() {
                subs.remove(pair);
                log::info!("Removed empty subscription for ticker {}", pair);
            }
        }
    }
    
    pub async fn unsubscribe_client_from_all(&self, client_id: &str) {
        let mut subs = self.ticker_subscribers.lock().await;
        let mut to_remove = Vec::new();
        for (pair, clients) in subs.iter_mut() {
            clients.retain(|id| id != client_id);
            if clients.is_empty() {
                to_remove.push(pair.clone());
            }
        }
        for pair in to_remove {
            subs.remove(&pair);
            log::info!("Removed empty subscription for ticker {} after client {} disconnect", pair, client_id);
        }
    }
    
    pub async fn get_ticker_subscribers(&self, pair: &str) -> Vec<String> {
        let subs = self.ticker_subscribers.lock().await;
        subs.get(pair).cloned().unwrap_or_default()
    }
    
    pub async fn get_all_subscribed_pairs(&self) -> Vec<String> {
        let subs = self.ticker_subscribers.lock().await;
        subs.keys().cloned().collect()
    }
}