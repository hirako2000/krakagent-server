use tokio::process::Command;
use std::process::Stdio;
use anyhow::Result;
use serde_json::Value;

pub async fn get_ticker(pair: &str, output_format: Option<&str>) -> Result<Value> {
    let format = output_format.unwrap_or("json");
    let child = Command::new("kraken")
        .arg("ticker")
        .arg(pair)
        .arg("-o")
        .arg(format)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()?;
    
    let output = child.wait_with_output().await?;
    
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        return Err(anyhow::anyhow!("Failed to get ticker: {}", stderr));
    }
    
    let stdout = String::from_utf8(output.stdout)?;
    
    if format == "json" {
        let json: Value = serde_json::from_str(&stdout)?;
        Ok(json)
    } else {
        // For text output, wrap in a JSON object
        Ok(serde_json::json!({
            "text": stdout,
            "format": format
        }))
    }
}

pub async fn get_balance(output_format: Option<&str>) -> Result<Value> {
    let format = output_format.unwrap_or("json");
    let child = Command::new("kraken")
        .arg("paper")
        .arg("balance")
        .arg("-o")
        .arg(format)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()?;
    
    let output = child.wait_with_output().await?;
    
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        return Err(anyhow::anyhow!("Failed to get balance: {}", stderr));
    }
    
    let stdout = String::from_utf8(output.stdout)?;
    
    if format == "json" {
        let json: Value = serde_json::from_str(&stdout)?;
        Ok(json)
    } else {
        Ok(serde_json::json!({
            "text": stdout,
            "format": format
        }))
    }
}

pub async fn get_status(output_format: Option<&str>) -> Result<Value> {
    let format = output_format.unwrap_or("json");
    let child = Command::new("kraken")
        .arg("paper")
        .arg("status")
        .arg("-o")
        .arg(format)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()?;
    
    let output = child.wait_with_output().await?;
    
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        return Err(anyhow::anyhow!("Failed to get status: {}", stderr));
    }
    
    let stdout = String::from_utf8(output.stdout)?;
    
    if format == "json" {
        let json: Value = serde_json::from_str(&stdout)?;
        Ok(json)
    } else {
        Ok(serde_json::json!({
            "text": stdout,
            "format": format
        }))
    }
}

/// Get all tradable assets from kraken
pub async fn get_assets(output_format: Option<&str>) -> Result<Value> {
    let format = output_format.unwrap_or("json");
    let child = Command::new("kraken")
        .arg("assets")
        .arg("-o")
        .arg(format)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()?;
    
    let output = child.wait_with_output().await?;
    
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        return Err(anyhow::anyhow!("Failed to get assets: {}", stderr));
    }
    
    let stdout = String::from_utf8(output.stdout)?;
    
    if format == "json" {
        let json: Value = serde_json::from_str(&stdout)?;
        Ok(json)
    } else {
        Ok(serde_json::json!({
            "text": stdout,
            "format": format
        }))
    }
}

pub async fn place_paper_order(
    side: &str, 
    pair: &str, 
    volume: f64, 
    order_type: &str, 
    price: Option<f64>,
    output_format: Option<&str>
) -> Result<Value> {
    let format = output_format.unwrap_or("json");
    
    // Build the command: kraken paper buy BTCUSD 0.001 --type limit --price 50000 -o json
    let mut cmd = Command::new("kraken");
    cmd.arg("paper")
       .arg(side)
       .arg(pair)
       .arg(volume.to_string())
       .arg("--type")
       .arg(order_type);
    
    // Add price for limit orders
    if order_type == "limit" {
        if let Some(p) = price {
            cmd.arg("--price").arg(p.to_string());
        } else {
            return Err(anyhow::anyhow!("Limit orders require a price parameter"));
        }
    }
    
    cmd.arg("-o").arg(format);
    cmd.stdout(Stdio::piped());
    cmd.stderr(Stdio::piped());
    
    let output = cmd.spawn()?.wait_with_output().await?;
    
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        return Err(anyhow::anyhow!("Failed to place order: {}", stderr));
    }
    
    let stdout = String::from_utf8(output.stdout)?;
    
    if format == "json" {
        let json: Value = serde_json::from_str(&stdout)?;
        Ok(json)
    } else {
        Ok(serde_json::json!({
            "text": stdout,
            "format": format
        }))
    }
}

/// Get open paper orders
pub async fn get_paper_orders(output_format: Option<&str>) -> Result<Value> {
    let format = output_format.unwrap_or("json");
    let child = Command::new("kraken")
        .arg("paper")
        .arg("orders")
        .arg("-o")
        .arg(format)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()?;
    
    let output = child.wait_with_output().await?;
    
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        return Err(anyhow::anyhow!("Failed to get open orders: {}", stderr));
    }
    
    let stdout = String::from_utf8(output.stdout)?;
    
    if format == "json" {
        let json: Value = serde_json::from_str(&stdout)?;
        Ok(json)
    } else {
        Ok(serde_json::json!({
            "text": stdout,
            "format": format
        }))
    }
}

/// Cancel a paper order
pub async fn cancel_paper_order(order_id: &str, output_format: Option<&str>) -> Result<Value> {
    let format = output_format.unwrap_or("json");
    let child = Command::new("kraken")
        .arg("paper")
        .arg("cancel")
        .arg(order_id)
        .arg("-o")
        .arg(format)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()?;
    
    let output = child.wait_with_output().await?;
    
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        return Err(anyhow::anyhow!("Failed to cancel order: {}", stderr));
    }
    
    let stdout = String::from_utf8(output.stdout)?;
    
    if format == "json" {
        let json: Value = serde_json::from_str(&stdout)?;
        Ok(json)
    } else {
        Ok(serde_json::json!({
            "text": stdout,
            "format": format
        }))
    }
}

pub async fn reset_paper_account(output_format: Option<&str>) -> Result<Value> {
    let format = output_format.unwrap_or("json");
    let child = Command::new("kraken")
        .arg("paper")
        .arg("reset")
        .arg("-o")
        .arg(format)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()?;
    
    let output = child.wait_with_output().await?;
    
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        return Err(anyhow::anyhow!("Failed to reset paper account: {}", stderr));
    }
    
    let stdout = String::from_utf8(output.stdout)?;
    
    if format == "json" {
        let json: Value = serde_json::from_str(&stdout)?;
        Ok(json)
    } else {
        Ok(serde_json::json!({
            "text": stdout,
            "format": format
        }))
    }
}

/// Execute any kraken CLI command and return output
/// Supports both JSON and text output formats
pub async fn execute_cli_command(command: &str, output_format: Option<&str>) -> Result<Value> {
    let command_trimmed = command.trim();
    
    if command_trimmed.is_empty() {
        anyhow::bail!("Empty command");
    }
    
    // Check if command contains help or version flags anywhere
    let text_only_patterns = ["help", "--help", "-h", "version", "--version"];
    let is_text_only = text_only_patterns
        .iter()
        .any(|&pattern| command_trimmed.contains(pattern));
    
    let format = if is_text_only {
        None
    } else {
        Some(output_format.unwrap_or("json"))
    };
    
    // Build command - pass the entire command as a single argument to avoid shell injection
    let mut cmd = Command::new("kraken");
    
    // Split by whitespace to pass as separate args to avoid shell parsing
    let args: Vec<&str> = command_trimmed.split_whitespace().collect();
    cmd.args(&args);
    
    // Only add -o flag if the command supports it
    if let Some(fmt) = format {
        cmd.arg("-o").arg(fmt);
    }
    
    cmd.stdout(Stdio::piped());
    cmd.stderr(Stdio::piped());
    
    let output = cmd.spawn()?.wait_with_output().await?;
    
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        if format == Some("json") {
            if let Ok(error_json) = serde_json::from_slice::<Value>(&output.stdout) {
                return Err(anyhow::anyhow!(error_json.to_string()));
            }
        }
        return Err(anyhow::anyhow!("CLI command failed: {}", stderr));
    }
    
    let stdout = String::from_utf8(output.stdout)?;
    
    if format == Some("json") {
        let json: Value = serde_json::from_str(&stdout)?;
        Ok(json)
    } else {
        Ok(serde_json::json!({
            "text": stdout,
            "format": format.unwrap_or("none")
        }))
    }
}