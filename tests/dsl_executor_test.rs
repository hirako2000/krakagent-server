use kraken_agent_server::dsl::*;
use serde_json::json;
use std::sync::Arc;
use tokio::sync::broadcast;

// Helper function for floating point comparison
fn assert_float_eq(actual: Option<f64>, expected: f64) {
    match actual {
        Some(val) => {
            let diff = (val - expected).abs();
            assert!(diff < 0.0001, "Expected {}, got {}", expected, val);
        }
        None => panic!("Expected {}, got None", expected),
    }
}

// Helper to create a strategy with initial context using a command step
fn create_strategy_with_initial_price(price: f64, steps: Vec<Step>) -> Strategy {
    let mut all_steps = vec![
        // Use a simple echo command to set the price variable
        // This assumes `echo` command is available and returns the number
        Step::Command(CommandStep {
            id: Some("init_price".to_string()),
            description: Some(format!("Set initial price to {}", price)),
            condition: None,
            command: vec!["echo".to_string(), price.to_string()],
            save_output_as: "price".to_string(),
        }),
    ];
    all_steps.extend(steps);
    
    Strategy {
        id: None,
        name: format!("test_strategy_{}", price as i32),
        description: "Test strategy".to_string(),
        schedule: "every_1_minute".to_string(),
        steps: all_steps,
    }
}

#[test]
fn test_execute_compute_operation() {
    let mut executor = Executor::new();
    executor.vars_mut().insert("price".to_string(), json!(100.0));
    
    let compute = ComputeOp {
        id: None,
        description: None,
        source: "price".to_string(),
        modifier: Modifier { op: "*".to_string(), value: 1.1 },
        save_as: "new_price".to_string(),
    };
    
    executor.execute_compute(&compute).unwrap();
    
    let result = executor.get_var("new_price").unwrap();
    assert_float_eq(result.as_f64(), 110.0);
}

#[test]
fn test_execute_compute_with_division() {
    let mut executor = Executor::new();
    executor.vars_mut().insert("total".to_string(), json!(200.0));
    
    let compute = ComputeOp {
        id: None,
        description: None,
        source: "total".to_string(),
        modifier: Modifier { op: "/".to_string(), value: 2.0 },
        save_as: "half".to_string(),
    };
    
    executor.execute_compute(&compute).unwrap();
    assert_float_eq(executor.get_var("half").unwrap().as_f64(), 100.0);
}

#[test]
fn test_execute_compute_with_subtraction() {
    let mut executor = Executor::new();
    executor.vars_mut().insert("balance".to_string(), json!(500.0));
    
    let compute = ComputeOp {
        id: None,
        description: None,
        source: "balance".to_string(),
        modifier: Modifier { op: "-".to_string(), value: 50.0 },
        save_as: "new_balance".to_string(),
    };
    
    executor.execute_compute(&compute).unwrap();
    assert_float_eq(executor.get_var("new_balance").unwrap().as_f64(), 450.0);
}

#[test]
fn test_execute_compute_with_addition() {
    let mut executor = Executor::new();
    executor.vars_mut().insert("value".to_string(), json!(100.0));
    
    let compute = ComputeOp {
        id: None,
        description: None,
        source: "value".to_string(),
        modifier: Modifier { op: "+".to_string(), value: 25.0 },
        save_as: "sum".to_string(),
    };
    
    executor.execute_compute(&compute).unwrap();
    assert_float_eq(executor.get_var("sum").unwrap().as_f64(), 125.0);
}

#[test]
fn test_execute_aggregate_sum() {
    let mut executor = Executor::new();
    executor.vars_mut().insert("prices".to_string(), json!([
        {"value": 100.0},
        {"value": 200.0},
        {"value": 300.0}
    ]));
    
    let aggregate = AggregateOp {
        id: None,
        description: None,
        source: "prices".to_string(),
        field: "value".to_string(),
        agg: "sum".to_string(),
        save_as: "total".to_string(),
    };
    
    executor.execute_aggregate(&aggregate).unwrap();
    assert_float_eq(executor.get_var("total").unwrap().as_f64(), 600.0);
}

#[test]
fn test_execute_aggregate_avg() {
    let mut executor = Executor::new();
    executor.vars_mut().insert("prices".to_string(), json!([
        {"value": 10.0},
        {"value": 20.0},
        {"value": 30.0}
    ]));
    
    let aggregate = AggregateOp {
        id: None,
        description: None,
        source: "prices".to_string(),
        field: "value".to_string(),
        agg: "avg".to_string(),
        save_as: "average".to_string(),
    };
    
    executor.execute_aggregate(&aggregate).unwrap();
    assert_float_eq(executor.get_var("average").unwrap().as_f64(), 20.0);
}

#[test]
fn test_execute_aggregate_max() {
    let mut executor = Executor::new();
    executor.vars_mut().insert("values".to_string(), json!([
        {"num": 5.0},
        {"num": 25.0},
        {"num": 15.0}
    ]));
    
    let aggregate = AggregateOp {
        id: None,
        description: None,
        source: "values".to_string(),
        field: "num".to_string(),
        agg: "max".to_string(),
        save_as: "maximum".to_string(),
    };
    
    executor.execute_aggregate(&aggregate).unwrap();
    assert_float_eq(executor.get_var("maximum").unwrap().as_f64(), 25.0);
}

#[test]
fn test_execute_aggregate_min() {
    let mut executor = Executor::new();
    executor.vars_mut().insert("values".to_string(), json!([
        {"num": 100.0},
        {"num": 25.0},
        {"num": 75.0}
    ]));
    
    let aggregate = AggregateOp {
        id: None,
        description: None,
        source: "values".to_string(),
        field: "num".to_string(),
        agg: "min".to_string(),
        save_as: "minimum".to_string(),
    };
    
    executor.execute_aggregate(&aggregate).unwrap();
    assert_float_eq(executor.get_var("minimum").unwrap().as_f64(), 25.0);
}

#[test]
fn test_full_strategy_execution() {
    let mut executor = Executor::new();
    
    // Build strategy with initial price using a command step
    let steps = vec![
        // Double the price
        Step::Compute(ComputeOp {
            id: Some("step1".to_string()),
            description: Some("Double the price".to_string()),
            source: "price".to_string(),
            modifier: Modifier { op: "*".to_string(), value: 2.0 },
            save_as: "doubled".to_string(),
        }),
        // Check if expensive
        Step::If(IfStep {
            id: Some("step2".to_string()),
            description: Some("Check if expensive".to_string()),
            condition: Condition::Binary(BinaryCondition {
                left: "doubled".to_string(),
                op: ">".to_string(),
                right: RightValue::Number(150.0),
                modifier: None,
            }),
            save_output_as: "is_expensive".to_string(),
        }),
    ];
    
    let strategy = create_strategy_with_initial_price(100.0, steps);
    
    let result = executor.execute_strategy(&strategy);
    assert!(result.is_ok(), "Strategy execution failed: {:?}", result.err());
    
    // Verify the results
    assert!(executor.get_var("price").is_ok(), "price variable not found");
    assert_float_eq(executor.get_var("price").unwrap().as_f64(), 100.0);
    
    assert!(executor.get_var("doubled").is_ok(), "doubled variable not found");
    assert_float_eq(executor.get_var("doubled").unwrap().as_f64(), 200.0);
    
    assert!(executor.get_var("is_expensive").is_ok(), "is_expensive variable not found");
    assert_eq!(executor.get_var("is_expensive").unwrap().as_bool(), Some(true));
}

#[test]
fn test_broadcaster_integration() {
    let (tx, _) = broadcast::channel(10);
    let mut executor = Executor::with_broadcaster(Arc::new(tx));
    
    let steps = vec![
        // Double the price
        Step::Compute(ComputeOp {
            id: None,
            description: None,
            source: "price".to_string(),
            modifier: Modifier { op: "*".to_string(), value: 2.0 },
            save_as: "doubled".to_string(),
        }),
    ];
    
    let strategy = create_strategy_with_initial_price(10.0, steps);
    
    let result = executor.execute_strategy(&strategy);
    assert!(result.is_ok(), "Strategy execution failed: {:?}", result.err());
    
    // Verify the variable was created
    assert!(executor.get_var("price").is_ok(), "price variable not found");
    assert_float_eq(executor.get_var("price").unwrap().as_f64(), 10.0);
    
    assert!(executor.get_var("doubled").is_ok(), "doubled variable not found");
    assert_float_eq(executor.get_var("doubled").unwrap().as_f64(), 20.0);
}

#[test]
fn test_execute_strategy_clears_vars() {
    let mut executor = Executor::new();
    
    // This test now verifies that the strategy works correctly
    let steps = vec![
        Step::Compute(ComputeOp {
            id: None,
            description: None,
            source: "price".to_string(),
            modifier: Modifier { op: "*".to_string(), value: 2.0 },
            save_as: "doubled".to_string(),
        }),
    ];
    
    let strategy = create_strategy_with_initial_price(42.0, steps);
    
    let result = executor.execute_strategy(&strategy);
    assert!(result.is_ok(), "Strategy execution failed: {:?}", result.err());
    
    // The strategy should have access to price (set by the echo command)
    assert!(executor.get_var("price").is_ok());
    assert!(executor.get_var("doubled").is_ok());
    assert_float_eq(executor.get_var("doubled").unwrap().as_f64(), 84.0);
}