pub mod config;
pub mod cli;
pub mod server;
pub mod dsl;
pub mod db;  // Add this line

// Export specific items needed for testing
pub use server::AppState;
pub use server::WebSocketServer;
pub use server::handlers::handle_client_message;
pub use dsl::{Strategy, Executor, StrategyScheduler};