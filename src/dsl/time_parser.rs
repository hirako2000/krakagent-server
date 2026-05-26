use anyhow::{Result, anyhow};
use chrono::{Duration, Utc};
use regex::Regex;

lazy_static::lazy_static! {
    static ref INTERVAL_PATTERN: Regex = Regex::new(r"^(\d+)([hmd]?)$").unwrap();
    static ref SINCE_PATTERN: Regex = Regex::new(r"^-(\d+)([hmd])$").unwrap();
}

pub fn parse_interval_to_minutes(interval: &str) -> Result<u64> {
    let captures = INTERVAL_PATTERN
        .captures(interval)
        .ok_or_else(|| anyhow!("Invalid interval format: '{}'. Expected e.g., '60', '1h', '1d'", interval))?;
    
    let value: u64 = captures[1].parse()?;
    let unit = captures.get(2).map(|m| m.as_str()).unwrap_or("");
    
    match unit {
        "" | "m" => Ok(value),
        "h" => Ok(value * 60),
        "d" => Ok(value * 1440),
        _ => Err(anyhow!("Unknown interval unit: '{}'", unit)),
    }
}

pub fn parse_since_to_timestamp(since: &str) -> Result<i64> {
    let captures = SINCE_PATTERN
        .captures(since)
        .ok_or_else(|| anyhow!("Invalid since format: '{}'. Expected e.g., '-50d', '-1h', '-30m'", since))?;
    
    let value: i64 = captures[1].parse()?;
    let unit = &captures[2];
    
    let now = Utc::now();
    let duration = match unit {
        "m" => Duration::minutes(value),
        "h" => Duration::hours(value),
        "d" => Duration::days(value),
        _ => return Err(anyhow!("Unknown since unit: '{}'", unit)),
    };
    
    Ok((now - duration).timestamp())
}

#[cfg(test)]
mod tests {
    use super::*;
    
    #[test]
    fn test_parse_interval() {
        assert_eq!(parse_interval_to_minutes("60").unwrap(), 60);
        assert_eq!(parse_interval_to_minutes("1h").unwrap(), 60);
        assert_eq!(parse_interval_to_minutes("2h").unwrap(), 120);
        assert_eq!(parse_interval_to_minutes("1d").unwrap(), 1440);
        assert_eq!(parse_interval_to_minutes("30m").unwrap(), 30);
    }
    
    #[test]
    fn test_parse_since_format() {
        assert!(parse_since_to_timestamp("-50d").is_ok());
        assert!(parse_since_to_timestamp("-1h").is_ok());
        assert!(parse_since_to_timestamp("-30m").is_ok());
    }
}