use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::{Mutex, mpsc};
use tokio_tungstenite::tungstenite::Message;

pub type ClientMap = Arc<Mutex<HashMap<String, mpsc::UnboundedSender<Message>>>>;

#[derive(Clone)]
pub struct AppState {
    clients: ClientMap,
}

impl AppState {
    pub fn new() -> Self {
        Self {
            clients: Arc::new(Mutex::new(HashMap::new())),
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
}