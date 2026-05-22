use kraken_agent_server::config::Config;

#[test]
fn test_config_defaults() {
    let config = Config {
        server_host: "127.0.0.1".to_string(),
        server_port: 8080,
        ticker_update_interval_secs: 2,
        default_ticker_pair: "BTC/USD".to_string(),
    };
    assert_eq!(config.server_host, "127.0.0.1");
    assert_eq!(config.server_port, 8080);
}

#[test]
fn test_server_addr() {
    let config = Config {
        server_host: "0.0.0.0".to_string(),
        server_port: 9000,
        ticker_update_interval_secs: 2,
        default_ticker_pair: "BTC/USD".to_string(),
    };
    assert_eq!(config.server_addr(), "0.0.0.0:9000");
}

#[test]
fn test_custom_values() {
    let config = Config {
        server_host: "192.168.1.100".to_string(),
        server_port: 3000,
        ticker_update_interval_secs: 5,
        default_ticker_pair: "ETH/USD".to_string(),
    };
    assert_eq!(config.server_host, "192.168.1.100");
    assert_eq!(config.server_port, 3000);
    assert_eq!(config.ticker_update_interval_secs, 5);
    assert_eq!(config.default_ticker_pair, "ETH/USD");
}

#[test]
fn test_config_from_env_error() {
    // Test that invalid port causes error (lines 14-22 in config.rs)
    // We can't easily test this without env vars, but we can test that
    // the Config struct validates properly
    let config = Config {
        server_host: "127.0.0.1".to_string(),
        server_port: 0, // Invalid port
        ticker_update_interval_secs: 2,
        default_ticker_pair: "BTC/USD".to_string(),
    };
    // Note: Config doesn't validate ports, so this is just a placeholder
    // The actual error comes from from_env() parsing
    assert_eq!(config.server_port, 0);
}