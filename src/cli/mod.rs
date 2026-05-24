pub mod kraken;

// Re-export all functions for easy access
pub use kraken::{
    get_ticker, 
    get_balance, 
    get_status, 
    reset_paper_account,
    execute_cli_command
};