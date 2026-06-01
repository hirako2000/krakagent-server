use kraken_agent_server::dsl::*;
use serde_json::{Value};
use std::sync::Arc;
use tokio::sync::broadcast;

fn assert_float_eq(actual: Option<f64>, expected: f64) {
    match actual {
        Some(val) => {
            let diff = (val - expected).abs();
            assert!(diff < 0.0001, "Expected {}, got {}", expected, val);
        }
        None => panic!("Expected {}, got None", expected),
    }
}

fn get_var(executor: &mut Executor, name: &str) -> Option<Value> {
    executor.vars_mut().get(name).cloned()
}

#[test]
fn test_execute_compute_operation() {
    let mut executor = Executor::new();
    
    let strategy = Strategy {
        id: None,
        name: "test".to_string(),
        description: "test".to_string(),
        schedule: "every_1_minute".to_string(),
        steps: vec![
            Step::Command(CommandStep {
                id: None,
                description: Some("Set price".to_string()),
                condition: None,
                command: vec!["echo".to_string(), "100".to_string()],
                save_output_as: "price".to_string(),
            }),
            Step::Compute(ComputeOp {
                id: None,
                description: None,
                source: "price".to_string(),
                modifier: Modifier { 
                    op: "*".to_string(), 
                    value: ModifierValue::Number(1.1) 
                },
                save_as: "new_price".to_string(),
            }),
        ],
    };
    
    executor.execute_strategy(&strategy).unwrap();
    
    let result = get_var(&mut executor, "new_price");
    assert_float_eq(result.and_then(|v| v.as_f64()), 110.0);
}

#[test]
fn test_execute_compute_with_division() {
    let mut executor = Executor::new();
    
    let strategy = Strategy {
        id: None,
        name: "test".to_string(),
        description: "test".to_string(),
        schedule: "every_1_minute".to_string(),
        steps: vec![
            Step::Command(CommandStep {
                id: None,
                description: Some("Set total".to_string()),
                condition: None,
                command: vec!["echo".to_string(), "200".to_string()],
                save_output_as: "total".to_string(),
            }),
            Step::Compute(ComputeOp {
                id: None,
                description: None,
                source: "total".to_string(),
                modifier: Modifier { 
                    op: "/".to_string(), 
                    value: ModifierValue::Number(2.0) 
                },
                save_as: "half".to_string(),
            }),
        ],
    };
    
    executor.execute_strategy(&strategy).unwrap();
    
    let result = get_var(&mut executor, "half");
    assert_float_eq(result.and_then(|v| v.as_f64()), 100.0);
}

#[test]
fn test_execute_compute_with_subtraction() {
    let mut executor = Executor::new();
    
    let strategy = Strategy {
        id: None,
        name: "test".to_string(),
        description: "test".to_string(),
        schedule: "every_1_minute".to_string(),
        steps: vec![
            Step::Command(CommandStep {
                id: None,
                description: Some("Set balance".to_string()),
                condition: None,
                command: vec!["echo".to_string(), "500".to_string()],
                save_output_as: "balance".to_string(),
            }),
            Step::Compute(ComputeOp {
                id: None,
                description: None,
                source: "balance".to_string(),
                modifier: Modifier { 
                    op: "-".to_string(), 
                    value: ModifierValue::Number(50.0) 
                },
                save_as: "new_balance".to_string(),
            }),
        ],
    };
    
    executor.execute_strategy(&strategy).unwrap();
    
    let result = get_var(&mut executor, "new_balance");
    assert_float_eq(result.and_then(|v| v.as_f64()), 450.0);
}

#[test]
fn test_execute_compute_with_addition() {
    let mut executor = Executor::new();
    
    let strategy = Strategy {
        id: None,
        name: "test".to_string(),
        description: "test".to_string(),
        schedule: "every_1_minute".to_string(),
        steps: vec![
            Step::Command(CommandStep {
                id: None,
                description: Some("Set value".to_string()),
                condition: None,
                command: vec!["echo".to_string(), "100".to_string()],
                save_output_as: "value".to_string(),
            }),
            Step::Compute(ComputeOp {
                id: None,
                description: None,
                source: "value".to_string(),
                modifier: Modifier { 
                    op: "+".to_string(), 
                    value: ModifierValue::Number(25.0) 
                },
                save_as: "sum".to_string(),
            }),
        ],
    };
    
    executor.execute_strategy(&strategy).unwrap();
    
    let result = get_var(&mut executor, "sum");
    assert_float_eq(result.and_then(|v| v.as_f64()), 125.0);
}

#[test]
fn test_execute_compute_with_variable_modifier() {
    let mut executor = Executor::new();
    
    let strategy = Strategy {
        id: None,
        name: "test".to_string(),
        description: "test".to_string(),
        schedule: "every_1_minute".to_string(),
        steps: vec![
            Step::Command(CommandStep {
                id: None,
                description: Some("Set price".to_string()),
                condition: None,
                command: vec!["echo".to_string(), "100".to_string()],
                save_output_as: "price".to_string(),
            }),
            Step::Command(CommandStep {
                id: None,
                description: Some("Set multiplier".to_string()),
                condition: None,
                command: vec!["echo".to_string(), "2.5".to_string()],
                save_output_as: "multiplier".to_string(),
            }),
            Step::Compute(ComputeOp {
                id: None,
                description: None,
                source: "price".to_string(),
                modifier: Modifier { 
                    op: "*".to_string(), 
                    value: ModifierValue::Variable("$multiplier".to_string()) 
                },
                save_as: "result".to_string(),
            }),
        ],
    };
    
    executor.execute_strategy(&strategy).unwrap();
    
    let result = get_var(&mut executor, "result");
    assert_float_eq(result.and_then(|v| v.as_f64()), 250.0);
}

#[test]
fn test_execute_aggregate_sum() {
    let mut executor = Executor::new();
    
    let strategy = Strategy {
        id: None,
        name: "test".to_string(),
        description: "test".to_string(),
        schedule: "every_1_minute".to_string(),
        steps: vec![
            Step::Command(CommandStep {
                id: None,
                description: Some("Set prices".to_string()),
                condition: None,
                command: vec!["echo".to_string(), r#"[{"value":100},{"value":200},{"value":300}]"#.to_string()],
                save_output_as: "prices".to_string(),
            }),
            Step::Aggregate(AggregateOp {
                id: None,
                description: None,
                source: "prices".to_string(),
                path: vec![],
                field: "value".to_string(),
                agg: "sum".to_string(),
                save_as: "total".to_string(),
            }),
        ],
    };
    
    executor.execute_strategy(&strategy).unwrap();
    
    let result = get_var(&mut executor, "total");
    assert_float_eq(result.and_then(|v| v.as_f64()), 600.0);
}

#[test]
fn test_execute_aggregate_avg() {
    let mut executor = Executor::new();
    
    let strategy = Strategy {
        id: None,
        name: "test".to_string(),
        description: "test".to_string(),
        schedule: "every_1_minute".to_string(),
        steps: vec![
            Step::Command(CommandStep {
                id: None,
                description: Some("Set prices".to_string()),
                condition: None,
                command: vec!["echo".to_string(), r#"[{"value":10},{"value":20},{"value":30}]"#.to_string()],
                save_output_as: "prices".to_string(),
            }),
            Step::Aggregate(AggregateOp {
                id: None,
                description: None,
                source: "prices".to_string(),
                path: vec![],
                field: "value".to_string(),
                agg: "avg".to_string(),
                save_as: "average".to_string(),
            }),
        ],
    };
    
    executor.execute_strategy(&strategy).unwrap();
    
    let result = get_var(&mut executor, "average");
    assert_float_eq(result.and_then(|v| v.as_f64()), 20.0);
}

#[test]
fn test_execute_aggregate_max() {
    let mut executor = Executor::new();
    
    let strategy = Strategy {
        id: None,
        name: "test".to_string(),
        description: "test".to_string(),
        schedule: "every_1_minute".to_string(),
        steps: vec![
            Step::Command(CommandStep {
                id: None,
                description: Some("Set values".to_string()),
                condition: None,
                command: vec!["echo".to_string(), r#"[{"num":5},{"num":25},{"num":15}]"#.to_string()],
                save_output_as: "values".to_string(),
            }),
            Step::Aggregate(AggregateOp {
                id: None,
                description: None,
                source: "values".to_string(),
                path: vec![],
                field: "num".to_string(),
                agg: "max".to_string(),
                save_as: "maximum".to_string(),
            }),
        ],
    };
    
    executor.execute_strategy(&strategy).unwrap();
    
    let result = get_var(&mut executor, "maximum");
    assert_float_eq(result.and_then(|v| v.as_f64()), 25.0);
}

#[test]
fn test_execute_aggregate_min() {
    let mut executor = Executor::new();
    
    let strategy = Strategy {
        id: None,
        name: "test".to_string(),
        description: "test".to_string(),
        schedule: "every_1_minute".to_string(),
        steps: vec![
            Step::Command(CommandStep {
                id: None,
                description: Some("Set values".to_string()),
                condition: None,
                command: vec!["echo".to_string(), r#"[{"num":100},{"num":25},{"num":75}]"#.to_string()],
                save_output_as: "values".to_string(),
            }),
            Step::Aggregate(AggregateOp {
                id: None,
                description: None,
                source: "values".to_string(),
                path: vec![],
                field: "num".to_string(),
                agg: "min".to_string(),
                save_as: "minimum".to_string(),
            }),
        ],
    };
    
    executor.execute_strategy(&strategy).unwrap();
    
    let result = get_var(&mut executor, "minimum");
    assert_float_eq(result.and_then(|v| v.as_f64()), 25.0);
}

#[test]
fn test_execute_aggregate_with_path() {
    let mut executor = Executor::new();
    
    let strategy = Strategy {
        id: None,
        name: "test".to_string(),
        description: "test".to_string(),
        schedule: "every_1_minute".to_string(),
        steps: vec![
            Step::Command(CommandStep {
                id: None,
                description: Some("Set data".to_string()),
                condition: None,
                command: vec!["echo".to_string(), r#"{"nested":{"array":[{"val":10},{"val":20},{"val":30}]}}"#.to_string()],
                save_output_as: "data".to_string(),
            }),
            Step::Aggregate(AggregateOp {
                id: None,
                description: None,
                source: "data".to_string(),
                path: vec!["nested".to_string(), "array".to_string()],
                field: "val".to_string(),
                agg: "sum".to_string(),
                save_as: "total".to_string(),
            }),
        ],
    };
    
    executor.execute_strategy(&strategy).unwrap();
    
    let result = get_var(&mut executor, "total");
    assert_float_eq(result.and_then(|v| v.as_f64()), 60.0);
}

#[test]
fn test_execute_if_binary_condition() {
    let mut executor = Executor::new();
    
    let strategy = Strategy {
        id: None,
        name: "test".to_string(),
        description: "test".to_string(),
        schedule: "every_1_minute".to_string(),
        steps: vec![
            Step::Command(CommandStep {
                id: None,
                description: Some("Set price".to_string()),
                condition: None,
                command: vec!["echo".to_string(), "150".to_string()],
                save_output_as: "price".to_string(),
            }),
            Step::If(IfStep {
                id: None,
                description: Some("Check if price > 100".to_string()),
                condition: Condition::Binary(BinaryCondition {
                    left: "price".to_string(),
                    op: ">".to_string(),
                    right: RightValue::Number(100.0),
                    modifier: None,
                }),
                save_output_as: "is_high".to_string(),
            }),
        ],
    };
    
    executor.execute_strategy(&strategy).unwrap();
    
    let result = get_var(&mut executor, "is_high");
    assert_eq!(result.and_then(|v| v.as_bool()), Some(true));
}

#[test]
fn test_execute_if_and_condition() {
    let mut executor = Executor::new();
    
    let strategy = Strategy {
        id: None,
        name: "test".to_string(),
        description: "test".to_string(),
        schedule: "every_1_minute".to_string(),
        steps: vec![
            Step::Command(CommandStep {
                id: None,
                description: Some("Set price".to_string()),
                condition: None,
                command: vec!["echo".to_string(), "150".to_string()],
                save_output_as: "price".to_string(),
            }),
            Step::Command(CommandStep {
                id: None,
                description: Some("Set volume".to_string()),
                condition: None,
                command: vec!["echo".to_string(), "1000".to_string()],
                save_output_as: "volume".to_string(),
            }),
            Step::If(IfStep {
                id: None,
                description: None,
                condition: Condition::And(AndCondition {
                    conditions: vec![
                        Condition::Binary(BinaryCondition {
                            left: "price".to_string(),
                            op: ">".to_string(),
                            right: RightValue::Number(100.0),
                            modifier: None,
                        }),
                        Condition::Binary(BinaryCondition {
                            left: "volume".to_string(),
                            op: ">".to_string(),
                            right: RightValue::Number(500.0),
                            modifier: None,
                        }),
                    ],
                }),
                save_output_as: "both_conditions".to_string(),
            }),
        ],
    };
    
    executor.execute_strategy(&strategy).unwrap();
    
    let result = get_var(&mut executor, "both_conditions");
    assert_eq!(result.and_then(|v| v.as_bool()), Some(true));
}

#[test]
fn test_execute_if_or_condition() {
    let mut executor = Executor::new();
    
    let strategy = Strategy {
        id: None,
        name: "test".to_string(),
        description: "test".to_string(),
        schedule: "every_1_minute".to_string(),
        steps: vec![
            Step::Command(CommandStep {
                id: None,
                description: Some("Set price".to_string()),
                condition: None,
                command: vec!["echo".to_string(), "50".to_string()],
                save_output_as: "price".to_string(),
            }),
            Step::Command(CommandStep {
                id: None,
                description: Some("Set volume".to_string()),
                condition: None,
                command: vec!["echo".to_string(), "1000".to_string()],
                save_output_as: "volume".to_string(),
            }),
            Step::If(IfStep {
                id: None,
                description: None,
                condition: Condition::Or(OrCondition {
                    conditions: vec![
                        Condition::Binary(BinaryCondition {
                            left: "price".to_string(),
                            op: ">".to_string(),
                            right: RightValue::Number(100.0),
                            modifier: None,
                        }),
                        Condition::Binary(BinaryCondition {
                            left: "volume".to_string(),
                            op: ">".to_string(),
                            right: RightValue::Number(500.0),
                            modifier: None,
                        }),
                    ],
                }),
                save_output_as: "either_condition".to_string(),
            }),
        ],
    };
    
    executor.execute_strategy(&strategy).unwrap();
    
    let result = get_var(&mut executor, "either_condition");
    assert_eq!(result.and_then(|v| v.as_bool()), Some(true));
}

#[test]
fn test_execute_if_not_condition() {
    let mut executor = Executor::new();
    
    let strategy = Strategy {
        id: None,
        name: "test".to_string(),
        description: "test".to_string(),
        schedule: "every_1_minute".to_string(),
        steps: vec![
            Step::Command(CommandStep {
                id: None,
                description: Some("Set price".to_string()),
                condition: None,
                command: vec!["echo".to_string(), "50".to_string()],
                save_output_as: "price".to_string(),
            }),
            Step::If(IfStep {
                id: None,
                description: None,
                condition: Condition::Not(NotCondition {
                    condition: Box::new(Condition::Binary(BinaryCondition {
                        left: "price".to_string(),
                        op: ">".to_string(),
                        right: RightValue::Number(100.0),
                        modifier: None,
                    })),
                }),
                save_output_as: "not_high".to_string(),
            }),
        ],
    };
    
    executor.execute_strategy(&strategy).unwrap();
    
    let result = get_var(&mut executor, "not_high");
    assert_eq!(result.and_then(|v| v.as_bool()), Some(true));
}

#[test]
fn test_execute_if_with_modifier() {
    let mut executor = Executor::new();
    
    let strategy = Strategy {
        id: None,
        name: "test".to_string(),
        description: "test".to_string(),
        schedule: "every_1_minute".to_string(),
        steps: vec![
            Step::Command(CommandStep {
                id: None,
                description: Some("Set price".to_string()),
                condition: None,
                command: vec!["echo".to_string(), "100".to_string()],
                save_output_as: "price".to_string(),
            }),
            Step::If(IfStep {
                id: None,
                description: None,
                condition: Condition::Binary(BinaryCondition {
                    left: "price".to_string(),
                    op: ">".to_string(),
                    right: RightValue::Number(50.0),
                    modifier: Some(Modifier {
                        op: "*".to_string(),
                        value: ModifierValue::Number(2.0),
                    }),
                }),
                save_output_as: "price_doubled_check".to_string(),
            }),
        ],
    };
    
    executor.execute_strategy(&strategy).unwrap();
    
    let result = get_var(&mut executor, "price_doubled_check");
    assert_eq!(result.and_then(|v| v.as_bool()), Some(false));
}

#[test]
fn test_execute_first() {
    let mut executor = Executor::new();
    
    let strategy = Strategy {
        id: None,
        name: "test".to_string(),
        description: "test".to_string(),
        schedule: "every_1_minute".to_string(),
        steps: vec![
            Step::Command(CommandStep {
                id: None,
                description: Some("Set items".to_string()),
                condition: None,
                command: vec!["echo".to_string(), "[10,20,30]".to_string()],
                save_output_as: "items".to_string(),
            }),
            Step::First(FirstOp {
                id: None,
                description: None,
                source: "items".to_string(),
                save_as: "first_item".to_string(),
            }),
        ],
    };
    
    executor.execute_strategy(&strategy).unwrap();
    
    let result = get_var(&mut executor, "first_item");
    assert_eq!(result.and_then(|v| v.as_i64()), Some(10));
}

#[test]
fn test_execute_first_empty_array() {
    let mut executor = Executor::new();
    
    let strategy = Strategy {
        id: None,
        name: "test".to_string(),
        description: "test".to_string(),
        schedule: "every_1_minute".to_string(),
        steps: vec![
            Step::Command(CommandStep {
                id: None,
                description: Some("Set empty items".to_string()),
                condition: None,
                command: vec!["echo".to_string(), "[]".to_string()],
                save_output_as: "items".to_string(),
            }),
            Step::First(FirstOp {
                id: None,
                description: None,
                source: "items".to_string(),
                save_as: "first_item".to_string(),
            }),
        ],
    };
    
    executor.execute_strategy(&strategy).unwrap();
    
    let result = get_var(&mut executor, "first_item");
    assert_eq!(result, Some(Value::Null));
}

#[test]
fn test_execute_last() {
    let mut executor = Executor::new();
    
    let strategy = Strategy {
        id: None,
        name: "test".to_string(),
        description: "test".to_string(),
        schedule: "every_1_minute".to_string(),
        steps: vec![
            Step::Command(CommandStep {
                id: None,
                description: Some("Set items".to_string()),
                condition: None,
                command: vec!["echo".to_string(), "[10,20,30]".to_string()],
                save_output_as: "items".to_string(),
            }),
            Step::Last(LastOp {
                id: None,
                description: None,
                source: "items".to_string(),
                save_as: "last_item".to_string(),
            }),
        ],
    };
    
    executor.execute_strategy(&strategy).unwrap();
    
    let result = get_var(&mut executor, "last_item");
    assert_eq!(result.and_then(|v| v.as_i64()), Some(30));
}

#[test]
fn test_execute_field() {
    let mut executor = Executor::new();
    
    let strategy = Strategy {
        id: None,
        name: "test".to_string(),
        description: "test".to_string(),
        schedule: "every_1_minute".to_string(),
        steps: vec![
            Step::Command(CommandStep {
                id: None,
                description: Some("Set user".to_string()),
                condition: None,
                command: vec!["echo".to_string(), r#"{"name":"Alice","address":{"city":"New York","zip":10001}}"#.to_string()],
                save_output_as: "user".to_string(),
            }),
            Step::Field(FieldOp {
                id: None,
                description: None,
                source: "user".to_string(),
                path: vec!["address".to_string(), "city".to_string()],
                save_as: "city_name".to_string(),
            }),
        ],
    };
    
    executor.execute_strategy(&strategy).unwrap();
    
    let result = get_var(&mut executor, "city_name");
    if let Some(val) = result {
        assert_eq!(val.as_str(), Some("New York"));
    } else {
        panic!("Expected Some value");
    }
}

#[test]
fn test_execute_field_array_index() {
    let mut executor = Executor::new();
    
    let strategy = Strategy {
        id: None,
        name: "test".to_string(),
        description: "test".to_string(),
        schedule: "every_1_minute".to_string(),
        steps: vec![
            Step::Command(CommandStep {
                id: None,
                description: Some("Set items".to_string()),
                condition: None,
                command: vec!["echo".to_string(), "[100,200,300]".to_string()],
                save_output_as: "items".to_string(),
            }),
            Step::Field(FieldOp {
                id: None,
                description: None,
                source: "items".to_string(),
                path: vec!["1".to_string()],
                save_as: "second_item".to_string(),
            }),
        ],
    };
    
    executor.execute_strategy(&strategy).unwrap();
    
    let result = get_var(&mut executor, "second_item");
    assert_eq!(result.and_then(|v| v.as_i64()), Some(200));
}

#[test]
fn test_execute_filter() {
    let mut executor = Executor::new();
    
    let strategy = Strategy {
        id: None,
        name: "test".to_string(),
        description: "test".to_string(),
        schedule: "every_1_minute".to_string(),
        steps: vec![
            Step::Command(CommandStep {
                id: None,
                description: Some("Set users".to_string()),
                condition: None,
                command: vec!["echo".to_string(), r#"[{"name":"Alice","age":25},{"name":"Bob","age":30},{"name":"Charlie","age":35}]"#.to_string()],
                save_output_as: "users".to_string(),
            }),
            Step::Filter(FilterOp {
                id: None,
                description: None,
                source: "users".to_string(),
                path: vec![],
                condition: FilterCondition {
                    field: "age".to_string(),
                    op: ">".to_string(),
                    value: FilterValue::Number(28.0),
                },
                save_as: "older_users".to_string(),
            }),
        ],
    };
    
    executor.execute_strategy(&strategy).unwrap();
    
    let result = get_var(&mut executor, "older_users");
    if let Some(Value::Array(arr)) = result {
        assert_eq!(arr.len(), 2);
        assert_eq!(arr[0]["name"].as_str(), Some("Bob"));
        assert_eq!(arr[1]["name"].as_str(), Some("Charlie"));
    } else {
        panic!("Expected array");
    }
}

#[test]
fn test_execute_filter_string_equality() {
    let mut executor = Executor::new();
    
    let strategy = Strategy {
        id: None,
        name: "test".to_string(),
        description: "test".to_string(),
        schedule: "every_1_minute".to_string(),
        steps: vec![
            Step::Command(CommandStep {
                id: None,
                description: Some("Set users".to_string()),
                condition: None,
                command: vec!["echo".to_string(), r#"[{"name":"Alice"},{"name":"Bob"},{"name":"Charlie"}]"#.to_string()],
                save_output_as: "users".to_string(),
            }),
            Step::Filter(FilterOp {
                id: None,
                description: None,
                source: "users".to_string(),
                path: vec![],
                condition: FilterCondition {
                    field: "name".to_string(),
                    op: "==".to_string(),
                    value: FilterValue::String("Bob".to_string()),
                },
                save_as: "bob".to_string(),
            }),
        ],
    };
    
    executor.execute_strategy(&strategy).unwrap();
    
    let result = get_var(&mut executor, "bob");
    if let Some(Value::Array(arr)) = result {
        assert_eq!(arr.len(), 1);
        assert_eq!(arr[0]["name"].as_str(), Some("Bob"));
    } else {
        panic!("Expected array");
    }
}

#[test]
fn test_execute_is_empty_true() {
    let mut executor = Executor::new();
    
    let strategy = Strategy {
        id: None,
        name: "test".to_string(),
        description: "test".to_string(),
        schedule: "every_1_minute".to_string(),
        steps: vec![
            Step::Command(CommandStep {
                id: None,
                description: Some("Set empty items".to_string()),
                condition: None,
                command: vec!["echo".to_string(), "[]".to_string()],
                save_output_as: "items".to_string(),
            }),
            Step::IsEmpty(IsEmptyOp {
                id: None,
                description: None,
                source: "items".to_string(),
                save_as: "is_empty".to_string(),
            }),
        ],
    };
    
    executor.execute_strategy(&strategy).unwrap();
    
    let result = get_var(&mut executor, "is_empty");
    assert_eq!(result.and_then(|v| v.as_bool()), Some(true));
}

#[test]
fn test_execute_is_empty_false() {
    let mut executor = Executor::new();
    
    let strategy = Strategy {
        id: None,
        name: "test".to_string(),
        description: "test".to_string(),
        schedule: "every_1_minute".to_string(),
        steps: vec![
            Step::Command(CommandStep {
                id: None,
                description: Some("Set non-empty items".to_string()),
                condition: None,
                command: vec!["echo".to_string(), "[1,2,3]".to_string()],
                save_output_as: "items".to_string(),
            }),
            Step::IsEmpty(IsEmptyOp {
                id: None,
                description: None,
                source: "items".to_string(),
                save_as: "is_empty".to_string(),
            }),
        ],
    };
    
    executor.execute_strategy(&strategy).unwrap();
    
    let result = get_var(&mut executor, "is_empty");
    assert_eq!(result.and_then(|v| v.as_bool()), Some(false));
}

#[test]
fn test_execute_multiple_steps() {
    let mut executor = Executor::new();
    
    let strategy = Strategy {
        id: None,
        name: "test".to_string(),
        description: "Test multiple steps".to_string(),
        schedule: "every_1_minute".to_string(),
        steps: vec![
            Step::Command(CommandStep {
                id: None,
                description: Some("Set price".to_string()),
                condition: None,
                command: vec!["echo".to_string(), "100".to_string()],
                save_output_as: "price".to_string(),
            }),
            Step::Compute(ComputeOp {
                id: None,
                description: Some("Double the price".to_string()),
                source: "price".to_string(),
                modifier: Modifier { 
                    op: "*".to_string(), 
                    value: ModifierValue::Number(2.0) 
                },
                save_as: "doubled".to_string(),
            }),
            Step::If(IfStep {
                id: None,
                description: Some("Check if expensive".to_string()),
                condition: Condition::Binary(BinaryCondition {
                    left: "doubled".to_string(),
                    op: ">".to_string(),
                    right: RightValue::Number(150.0),
                    modifier: None,
                }),
                save_output_as: "is_expensive".to_string(),
            }),
        ],
    };
    
    executor.execute_strategy(&strategy).unwrap();
    
    let doubled = get_var(&mut executor, "doubled");
    assert_float_eq(doubled.and_then(|v| v.as_f64()), 200.0);
    
    let is_expensive = get_var(&mut executor, "is_expensive");
    assert_eq!(is_expensive.and_then(|v| v.as_bool()), Some(true));
}

#[test]
fn test_broadcaster_integration() {
    let (tx, _rx) = broadcast::channel(10);
    let mut executor = Executor::with_broadcaster(Arc::new(tx));
    
    let strategy = Strategy {
        id: None,
        name: "test_broadcast".to_string(),
        description: "Test broadcast".to_string(),
        schedule: "every_1_minute".to_string(),
        steps: vec![
            Step::Command(CommandStep {
                id: None,
                description: Some("Set price".to_string()),
                condition: None,
                command: vec!["echo".to_string(), "10".to_string()],
                save_output_as: "price".to_string(),
            }),
            Step::Compute(ComputeOp {
                id: None,
                description: None,
                source: "price".to_string(),
                modifier: Modifier { 
                    op: "*".to_string(), 
                    value: ModifierValue::Number(2.0) 
                },
                save_as: "doubled".to_string(),
            }),
        ],
    };
    
    executor.execute_strategy(&strategy).unwrap();
    
    let doubled = get_var(&mut executor, "doubled");
    assert_float_eq(doubled.and_then(|v| v.as_f64()), 20.0);
}

#[test]
fn test_strategy_clears_vars_between_executions() {
    let mut executor = Executor::new();
    
    let strategy = Strategy {
        id: None,
        name: "test".to_string(),
        description: "Test".to_string(),
        schedule: "every_1_minute".to_string(),
        steps: vec![
            Step::Command(CommandStep {
                id: None,
                description: Some("Set price".to_string()),
                condition: None,
                command: vec!["echo".to_string(), "42".to_string()],
                save_output_as: "price".to_string(),
            }),
            Step::Compute(ComputeOp {
                id: None,
                description: None,
                source: "price".to_string(),
                modifier: Modifier { 
                    op: "*".to_string(), 
                    value: ModifierValue::Number(2.0) 
                },
                save_as: "result".to_string(),
            }),
        ],
    };
    
    executor.execute_strategy(&strategy).unwrap();
    let result1 = get_var(&mut executor, "result");
    assert_float_eq(result1.and_then(|v| v.as_f64()), 84.0);
    
    let strategy2 = Strategy {
        id: None,
        name: "test2".to_string(),
        description: "Test2".to_string(),
        schedule: "every_1_minute".to_string(),
        steps: vec![
            Step::Command(CommandStep {
                id: None,
                description: Some("Set price".to_string()),
                condition: None,
                command: vec!["echo".to_string(), "10".to_string()],
                save_output_as: "price".to_string(),
            }),
            Step::Compute(ComputeOp {
                id: None,
                description: None,
                source: "price".to_string(),
                modifier: Modifier { 
                    op: "*".to_string(), 
                    value: ModifierValue::Number(2.0) 
                },
                save_as: "result".to_string(),
            }),
        ],
    };
    
    executor.execute_strategy(&strategy2).unwrap();
    let result2 = get_var(&mut executor, "result");
    assert_float_eq(result2.and_then(|v| v.as_f64()), 20.0);
}

#[test]
fn test_compute_with_string_number() {
    let mut executor = Executor::new();
    
    let strategy = Strategy {
        id: None,
        name: "test".to_string(),
        description: "test".to_string(),
        schedule: "every_1_minute".to_string(),
        steps: vec![
            Step::Command(CommandStep {
                id: None,
                description: Some("Set price as string".to_string()),
                condition: None,
                command: vec!["echo".to_string(), "123.45".to_string()],
                save_output_as: "price".to_string(),
            }),
            Step::Compute(ComputeOp {
                id: None,
                description: None,
                source: "price".to_string(),
                modifier: Modifier { 
                    op: "*".to_string(), 
                    value: ModifierValue::Number(2.0) 
                },
                save_as: "doubled".to_string(),
            }),
        ],
    };
    
    executor.execute_strategy(&strategy).unwrap();
    
    let result = get_var(&mut executor, "doubled");
    assert_float_eq(result.and_then(|v| v.as_f64()), 246.9);
}

#[test]
fn test_condition_with_variable_right_value() {
    let mut executor = Executor::new();
    
    let strategy = Strategy {
        id: None,
        name: "test".to_string(),
        description: "test".to_string(),
        schedule: "every_1_minute".to_string(),
        steps: vec![
            Step::Command(CommandStep {
                id: None,
                description: Some("Set price".to_string()),
                condition: None,
                command: vec!["echo".to_string(), "150".to_string()],
                save_output_as: "price".to_string(),
            }),
            Step::Command(CommandStep {
                id: None,
                description: Some("Set threshold".to_string()),
                condition: None,
                command: vec!["echo".to_string(), "100".to_string()],
                save_output_as: "threshold".to_string(),
            }),
            Step::If(IfStep {
                id: None,
                description: None,
                condition: Condition::Binary(BinaryCondition {
                    left: "price".to_string(),
                    op: ">".to_string(),
                    right: RightValue::Variable("$threshold".to_string()),
                    modifier: None,
                }),
                save_output_as: "above_threshold".to_string(),
            }),
        ],
    };
    
    executor.execute_strategy(&strategy).unwrap();
    
    let result = get_var(&mut executor, "above_threshold");
    assert_eq!(result.and_then(|v| v.as_bool()), Some(true));
}

#[test]
fn test_condition_with_variable_modifier() {
    let mut executor = Executor::new();
    
    let strategy = Strategy {
        id: None,
        name: "test".to_string(),
        description: "test".to_string(),
        schedule: "every_1_minute".to_string(),
        steps: vec![
            Step::Command(CommandStep {
                id: None,
                description: Some("Set price".to_string()),
                condition: None,
                command: vec!["echo".to_string(), "150".to_string()],
                save_output_as: "price".to_string(),
            }),
            Step::Command(CommandStep {
                id: None,
                description: Some("Set multiplier".to_string()),
                condition: None,
                command: vec!["echo".to_string(), "2".to_string()],
                save_output_as: "multiplier".to_string(),
            }),
            Step::If(IfStep {
                id: None,
                description: None,
                condition: Condition::Binary(BinaryCondition {
                    left: "price".to_string(),
                    op: ">".to_string(),
                    right: RightValue::Number(50.0),
                    modifier: Some(Modifier {
                        op: "*".to_string(),
                        value: ModifierValue::Variable("$multiplier".to_string()),
                    }),
                }),
                save_output_as: "result".to_string(),
            }),
        ],
    };
    
    executor.execute_strategy(&strategy).unwrap();
    
    let result = get_var(&mut executor, "result");
    assert_eq!(result.and_then(|v| v.as_bool()), Some(true));
}

#[test]
fn test_filter_with_path() {
    let mut executor = Executor::new();
    
    let strategy = Strategy {
        id: None,
        name: "test".to_string(),
        description: "test".to_string(),
        schedule: "every_1_minute".to_string(),
        steps: vec![
            Step::Command(CommandStep {
                id: None,
                description: Some("Set data".to_string()),
                condition: None,
                command: vec!["echo".to_string(), r#"{"items":[{"value":10,"status":"active"},{"value":20,"status":"inactive"},{"value":30,"status":"active"}]}"#.to_string()],
                save_output_as: "data".to_string(),
            }),
            Step::Filter(FilterOp {
                id: None,
                description: None,
                source: "data".to_string(),
                path: vec!["items".to_string()],
                condition: FilterCondition {
                    field: "status".to_string(),
                    op: "==".to_string(),
                    value: FilterValue::String("active".to_string()),
                },
                save_as: "active_items".to_string(),
            }),
        ],
    };
    
    executor.execute_strategy(&strategy).unwrap();
    
    let result = get_var(&mut executor, "active_items");
    if let Some(Value::Array(arr)) = result {
        assert_eq!(arr.len(), 2);
        assert_eq!(arr[0]["value"].as_i64(), Some(10));
        assert_eq!(arr[1]["value"].as_i64(), Some(30));
    } else {
        panic!("Expected array");
    }
}