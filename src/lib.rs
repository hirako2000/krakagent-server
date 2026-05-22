// Re-export modules for testing and external use
pub mod config;
pub mod cli;
pub mod server;

// Export specific items needed for testing
pub use server::AppState;
pub use server::WebSocketServer;
pub use server::handlers::handle_client_message;