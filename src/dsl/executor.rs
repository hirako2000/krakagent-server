use super::models::*;
use anyhow::{Result, anyhow};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::process::Command;
use std::sync::Arc;
use tokio::sync::broadcast;


pub struct Executor {
    vars: HashMap<String, Value>,
    broadcaster: Option<Arc<broadcast::Sender<String>>>,
}

impl Executor {
    pub fn new() -> Self {
        Self {
            vars: HashMap::new(),
            broadcaster: None,
        }
    }
    
    pub fn with_broadcaster(tx: Arc<broadcast::Sender<String>>) -> Self {
        Self {
            vars: HashMap::new(),
            broadcaster: Some(tx),
        }
    }
    
    fn broadcast(&self, event: &Value) {
        if let Some(tx) = &self.broadcaster {
            if let Ok(json) = serde_json::to_string(event) {
                let _ = tx.send(json);
            }
        }
    }

    pub fn execute_strategy(&mut self, strategy: &Strategy) -> Result<()> {
        let start_time = std::time::Instant::now();
        let total_steps = strategy.steps.len();

        self.broadcast(&json!({
            "type": "strategy_start",
            "strategy": strategy.name,
            "description": strategy.description,
            "schedule": strategy.schedule,
            "timestamp": chrono::Utc::now().to_rfc3339()
        }));

        log::info!("=== Starting Strategy: {} ===", strategy.name);
        log::info!("Description: {}", strategy.description);
        log::info!("Schedule: {}", strategy.schedule);
        log::info!("Total steps: {}", total_steps);
        self.vars.clear();

        for (i, step) in strategy.steps.iter().enumerate() {
            let step_start = std::time::Instant::now();
            let step_desc = self.get_step_description(step);
            let step_index = i + 1;
            let step_type = self.get_step_type(step);

            self.broadcast(&json!({
                "type": "step_start",
                "step_type": step_type,
                "strategy": strategy.name,
                "step_index": step_index,
                "total_steps": total_steps,
                "description": step_desc,
                "timestamp": chrono::Utc::now().to_rfc3339()
            }));

            log::info!("--- Step {}/{}: {} ---", step_index, total_steps, step_desc);

            let result = self.execute_step(step);
            let duration = step_start.elapsed().as_millis();

            match result {
                Ok(_) => {
                    self.broadcast(&json!({
                        "type": "step_complete",
                        "step_type": step_type,
                        "strategy": strategy.name,
                        "step_index": step_index,
                        "total_steps": total_steps,
                        "description": step_desc,
                        "status": "success",
                        "duration_ms": duration,
                        "timestamp": chrono::Utc::now().to_rfc3339()
                    }));
                }
                Err(e) => {
                    self.broadcast(&json!({
                        "type": "step_complete",
                        "step_type": step_type,
                        "strategy": strategy.name,
                        "step_index": step_index,
                        "total_steps": total_steps,
                        "description": step_desc,
                        "status": "error",
                        "error": e.to_string(),
                        "duration_ms": duration,
                        "timestamp": chrono::Utc::now().to_rfc3339()
                    }));
                    return Err(e);
                }
            }
        }

        self.broadcast(&json!({
            "type": "strategy_complete",
            "strategy": strategy.name,
            "status": "success",
            "total_duration_ms": start_time.elapsed().as_millis(),
            "timestamp": chrono::Utc::now().to_rfc3339()
        }));

        log::info!("=== Strategy '{}' completed successfully ===", strategy.name);
        Ok(())
    }

    fn get_step_description(&self, step: &Step) -> String {
        match step {
            Step::Command(cmd) => cmd
                .description
                .clone()
                .unwrap_or_else(|| format!("Execute command: {:?}", cmd.command)),
            Step::First(op) => op
                .description
                .clone()
                .unwrap_or_else(|| format!("Get first element from '{}'", op.source)),
            Step::Last(op) => op
                .description
                .clone()
                .unwrap_or_else(|| format!("Get last element from '{}'", op.source)),
            Step::Field(op) => op
                .description
                .clone()
                .unwrap_or_else(|| format!("Extract field from '{}'", op.source)),
            Step::Aggregate(op) => op
                .description
                .clone()
                .unwrap_or_else(|| format!("Compute {} of field '{}'", op.agg, op.field)),
            Step::Compute(op) => op.description.clone().unwrap_or_else(|| {
                format!(
                    "Compute: {} {} {}",
                    op.source, op.modifier.op, op.modifier.value
                )
            }),
            Step::If(if_step) => if_step
                .description
                .clone()
                .unwrap_or_else(|| format!("Check condition and save to '{}'", if_step.save_output_as)),
        }
    }

    fn get_step_type(&self, step: &Step) -> String {
        match step {
            Step::Command(_) => "command".to_string(),
            Step::First(_) => "first".to_string(),
            Step::Last(_) => "last".to_string(),
            Step::Field(_) => "field".to_string(),
            Step::Aggregate(_) => "aggregate".to_string(),
            Step::Compute(_) => "compute".to_string(),
            Step::If(_) => "if".to_string(),
        }
    }

    fn execute_step(&mut self, step: &Step) -> Result<()> {
        match step {
            Step::Command(cmd) => self.execute_command(cmd),
            Step::First(op) => self.execute_first(op),
            Step::Last(op) => self.execute_last(op),
            Step::Field(op) => self.execute_field(op),
            Step::Aggregate(op) => self.execute_aggregate(op),
            Step::Compute(op) => self.execute_compute(op),
            Step::If(if_step) => self.execute_if(if_step),
        }
    }

    pub fn execute_if(&mut self, if_step: &IfStep) -> Result<()> {
        log::info!("⚖️ Evaluating condition for '{}'", if_step.save_output_as);

        let condition_result = self.evaluate_condition(&if_step.condition)?;

        self.vars.insert(
            if_step.save_output_as.clone(),
            Value::Bool(condition_result),
        );

        log::info!(
            "📤 Saved condition result to variable: '{}' = {}",
            if_step.save_output_as,
            condition_result
        );

        Ok(())
    }

    fn execute_command(&mut self, cmd: &CommandStep) -> Result<()> {
        // Check if there's a condition
        if let Some(condition_var) = &cmd.condition {
            let condition_value = self.get_var(condition_var)?;
            let should_execute = condition_value.as_bool().unwrap_or(false);

            if !should_execute {
                log::info!(
                    "⏭️ Skipping command '{}' (condition '{}' is false)",
                    cmd.description.as_deref().unwrap_or("unknown"),
                    condition_var
                );
                return Ok(());
            }
            log::info!(
                "✅ Condition '{}' is true, executing command",
                condition_var
            );
        }

        let expanded_args = self.expand_args(&cmd.command)?;
        log::info!("📝 Executing CLI command: {:?}", expanded_args);

        if expanded_args.is_empty() {
            return Err(anyhow!("Empty command in step {:?}", cmd.id));
        }

        match self.run_cli(&expanded_args) {
            Ok(output) => {
                log::info!("✅ Command succeeded");
                log::info!("📤 Output saved to variable: '{}'", cmd.save_output_as);
                log::debug!(
                    "📊 Output content: {}",
                    serde_json::to_string_pretty(&output)
                        .unwrap_or_else(|_| format!("{:?}", output))
                );

                if let Ok(pretty) = serde_json::to_string_pretty(&output) {
                    log::info!("📋 Command result:\n{}", pretty);
                } else {
                    log::info!("📋 Command result: {}", output);
                }

                self.vars.insert(cmd.save_output_as.clone(), output);

                if let Some(id) = &cmd.id {
                    log::info!("🔖 Step ID: '{}'", id);
                }
            }
            Err(e) => {
                log::error!("❌ Command failed: {}", e);
                return Err(e);
            }
        }

        Ok(())
    }

    fn run_cli(&self, args: &[String]) -> Result<Value> {
        log::debug!("🚀 Running: {} {}", args[0], args[1..].join(" "));

        let output = Command::new(&args[0])
            .args(&args[1..])
            .output()
            .map_err(|e| anyhow!("Failed to execute command {:?}: {}", args, e))?;

        if !output.status.success() {
            let stderr = String::from_utf8_lossy(&output.stderr);
            log::error!("❌ CLI stderr: {}", stderr);
            return Err(anyhow!(
                "CLI execution failed with exit code {:?}: {}",
                output.status.code(),
                stderr
            ));
        }

        let stdout = String::from_utf8_lossy(&output.stdout);
        log::debug!("📄 Raw stdout: {}", stdout);

        let json: Value = serde_json::from_str(&stdout)
            .map_err(|e| anyhow!("Failed to parse JSON output: {}\nOutput was: {}", e, stdout))?;

        Ok(json)
    }

    pub fn execute_first(&mut self, op: &FirstOp) -> Result<()> {
        log::info!("🔍 Getting first element from array '{}'", op.source);

        let source = self.get_var(&op.source)?;
        let array = source
            .as_array()
            .ok_or_else(|| anyhow!("Source '{}' is not an array", op.source))?;

        let first = array
            .first()
            .ok_or_else(|| anyhow!("Array '{}' is empty", op.source))?;

        log::info!("✅ First element: {}", first);
        log::info!("📤 Saved as: '{}'", op.save_as);

        self.vars.insert(op.save_as.clone(), first.clone());
        Ok(())
    }

    pub fn execute_last(&mut self, op: &LastOp) -> Result<()> {
        log::info!("🔍 Getting last element from array '{}'", op.source);

        let source = self.get_var(&op.source)?;
        let array = source
            .as_array()
            .ok_or_else(|| anyhow!("Source '{}' is not an array", op.source))?;

        let last = array
            .last()
            .ok_or_else(|| anyhow!("Array '{}' is empty", op.source))?;

        log::info!("✅ Last element: {}", last);
        log::info!("📤 Saved as: '{}'", op.save_as);

        self.vars.insert(op.save_as.clone(), last.clone());
        Ok(())
    }

    pub fn execute_field(&mut self, op: &FieldOp) -> Result<()> {
        log::info!(
            "🔍 Extracting field from '{}' with path: {:?}",
            op.source,
            op.path
        );

        let source = self.get_var(&op.source)?;
        let mut current = source;

        for key in &op.path {
            current = current
                .get(key)
                .ok_or_else(|| anyhow!("Path segment '{}' not found in '{}'", key, op.source))?;
        }

        log::info!("✅ Extracted value: {}", current);
        log::info!("📤 Saved as: '{}'", op.save_as);

        self.vars.insert(op.save_as.clone(), current.clone());
        Ok(())
    }

    pub fn execute_aggregate(&mut self, op: &AggregateOp) -> Result<()> {
        log::info!(
            "📊 Computing {} of field '{}' from array '{}'",
            op.agg,
            op.field,
            op.source
        );

        let source = self.get_var(&op.source)?;
        let array = source
            .as_array()
            .ok_or_else(|| anyhow!("Source '{}' is not an array", op.source))?;

        let values: Vec<f64> = array
            .iter()
            .filter_map(|item| item.get(&op.field))
            .filter_map(|v| v.as_f64())
            .collect();

        if values.is_empty() {
            return Err(anyhow!(
                "No valid numbers found in array '{}' for field '{}'",
                op.source,
                op.field
            ));
        }

        let result = match op.agg.as_str() {
            "sum" => {
                let sum: f64 = values.iter().sum();
                log::info!("📊 Sum of {} values: {}", values.len(), sum);
                sum
            }
            "avg" => {
                let avg = values.iter().sum::<f64>() / values.len() as f64;
                log::info!("📊 Average of {} values: {}", values.len(), avg);
                avg
            }
            "max" => {
                let max = values.iter().fold(f64::NEG_INFINITY, |a, &b| a.max(b));
                log::info!("📊 Maximum value: {}", max);
                max
            }
            "min" => {
                let min = values.iter().fold(f64::INFINITY, |a, &b| a.min(b));
                log::info!("📊 Minimum value: {}", min);
                min
            }
            _ => return Err(anyhow!("Unknown aggregation rule '{}'", op.agg)),
        };

        log::info!("✅ Result: {}", result);
        log::info!("📤 Saved as: '{}'", op.save_as);

        self.vars.insert(
            op.save_as.clone(),
            Value::Number(
                serde_json::Number::from_f64(result).unwrap_or(serde_json::Number::from(0)),
            ),
        );
        Ok(())
    }

    pub fn execute_compute(&mut self, op: &ComputeOp) -> Result<()> {
        log::info!(
            "🧮 Computing: {} {} {}",
            op.source,
            op.modifier.op,
            op.modifier.value
        );

        let source = self.resolve_number(&op.source)?;

        let result = match op.modifier.op.as_str() {
            "*" => source * op.modifier.value,
            "/" => source / op.modifier.value,
            "+" => source + op.modifier.value,
            "-" => source - op.modifier.value,
            _ => return Err(anyhow!("Unknown computation operator '{}'", op.modifier.op)),
        };

        log::info!(
            "✅ Result: {} {} {} = {}",
            source,
            op.modifier.op,
            op.modifier.value,
            result
        );
        log::info!("📤 Saved as: '{}'", op.save_as);

        self.vars.insert(
            op.save_as.clone(),
            Value::Number(
                serde_json::Number::from_f64(result).unwrap_or(serde_json::Number::from(0)),
            ),
        );
        Ok(())
    }

    fn evaluate_condition(&mut self, cond: &Condition) -> Result<bool> {
        match cond {
            Condition::Binary(binary) => self.evaluate_binary(binary),
            Condition::And(and) => {
                for c in &and.conditions {
                    if !self.evaluate_condition(c)? {
                        return Ok(false);
                    }
                }
                Ok(true)
            }
            Condition::Or(or) => {
                for c in &or.conditions {
                    if self.evaluate_condition(c)? {
                        return Ok(true);
                    }
                }
                Ok(false)
            }
        }
    }

    pub fn evaluate_binary(&mut self, binary: &BinaryCondition) -> Result<bool> {
        let left = self.resolve_number(&binary.left)?;

        let right = match &binary.right {
            RightValue::Variable(var) => {
                let var_name = var.strip_prefix('$').ok_or_else(|| {
                    anyhow!(
                        "Variable references in conditions must use '$' prefix: {}",
                        var
                    )
                })?;
                self.resolve_number(var_name)?
            }
            RightValue::Number(num) => *num,
        };

        let right_modified = if let Some(modifier) = &binary.modifier {
            match modifier.op.as_str() {
                "*" => right * modifier.value,
                "/" => right / modifier.value,
                "+" => right + modifier.value,
                "-" => right - modifier.value,
                _ => {
                    return Err(anyhow!(
                        "Unknown condition modifier operator '{}'",
                        modifier.op
                    ));
                }
            }
        } else {
            right
        };

        match binary.op.as_str() {
            "==" => Ok(left == right_modified),
            "!=" => Ok(left != right_modified),
            ">" => Ok(left > right_modified),
            "<" => Ok(left < right_modified),
            ">=" => Ok(left >= right_modified),
            "<=" => Ok(left <= right_modified),
            _ => Err(anyhow!("Unknown logical operator '{}'", binary.op)),
        }
    }

    fn resolve_number(&self, var_name: &str) -> Result<f64> {
        let value = self.get_var(var_name)?;

        if let Some(num) = value.as_f64() {
            return Ok(num);
        }

        if let Some(str_val) = value.as_str() {
            return str_val.parse::<f64>().map_err(|_| {
                anyhow!(
                    "Variable '{}' has string '{}' but cannot be parsed as number",
                    var_name,
                    str_val
                )
            });
        }

        Err(anyhow!(
            "Variable '{}' must be a number or numeric string, got {:?}",
            var_name,
            value
        ))
    }

    pub fn get_var(&self, name: &str) -> Result<&Value> {
        self.vars
            .get(name)
            .ok_or_else(|| anyhow!("Variable '{}' not found", name))
    }

    fn expand_args(&self, args: &[String]) -> Result<Vec<String>> {
        let mut expanded = Vec::new();

        for arg in args {
            if let Some(var_name) = arg.strip_prefix('$') {
                let val = self.get_var(var_name)?;
                log::debug!("  Expanding variable '{}' = {}", var_name, val);

                let extracted_str = match val {
                    Value::String(s) => s.clone(),
                    Value::Number(n) => n.to_string(),
                    Value::Bool(b) => b.to_string(),
                    _ => val.to_string(),
                };
                expanded.push(extracted_str);
            } else {
                expanded.push(arg.clone());
            }
        }

        Ok(expanded)
    }

    pub fn vars_mut(&mut self) -> &mut HashMap<String, Value> {
        &mut self.vars
    }
}

impl Default for Executor {
    fn default() -> Self {
        Self::new()
    }
}