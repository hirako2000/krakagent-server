use tokio::process::Command;
use std::process::Stdio;

pub async fn get_ticker(pair: &str) -> Result<serde_json::Value, anyhow::Error> {
    let child = Command::new("kraken")
        .arg("ticker")
        .arg(pair)
        .arg("-o")
        .arg("json")
        .stdout(Stdio::piped())
        .spawn()?;
    
    let output = child.wait_with_output().await?;
    let stdout = String::from_utf8(output.stdout)?;
    let json: serde_json::Value = serde_json::from_str(&stdout)?;
    Ok(json)
}

pub async fn get_balance() -> Result<serde_json::Value, anyhow::Error> {
    let child = Command::new("kraken")
        .arg("paper")
        .arg("balance")
        .arg("-o")
        .arg("json")
        .stdout(Stdio::piped())
        .spawn()?;
    
    let output = child.wait_with_output().await?;
    let stdout = String::from_utf8(output.stdout)?;
    let json: serde_json::Value = serde_json::from_str(&stdout)?;
    Ok(json)
}

pub async fn get_status() -> Result<serde_json::Value, anyhow::Error> {
    let child = Command::new("kraken")
        .arg("paper")
        .arg("status")
        .arg("-o")
        .arg("json")
        .stdout(Stdio::piped())
        .spawn()?;
    
    let output = child.wait_with_output().await?;
    let stdout = String::from_utf8(output.stdout)?;
    let json: serde_json::Value = serde_json::from_str(&stdout)?;
    Ok(json)
}