
## what is this?

A Domain Specific Language allows non-programmers to create trading strategies without code. AI generates these JSON blobs from natural language prompts.

## Stateless

The design is stateless. The system currently does not keep any information between execution.

## Has access to CLI and more

Interfaces with the cli, but also aggregates, and operations.

LLMs are still not good at math.


## Common Mistakes

### 1. Amount Confusion
```json
// WRONG - mixing token and USD semantics
{"type": "buy", "amount": 100, "pair": "BTCUSD"}

// CORRECT - USD amount for buys
{"type": "buy", "amount_usd": 100, "pair": "BTCUSD"}

// CORRECT - Token amount for sells
{"type": "sell", "amount": 0.001, "pair": "BTCUSD"}
```

### 2. Variable reference Syntax
```json
// WRONG
{"left": "price", "op": ">", "right": "threshold"}

// CORRECT - variables need $ prefix in conditions
{"left": "price", "op": ">", "right": "$threshold"}
```

### 3. Condition Composition
```json
// WRONG - no AND type
{"condition": ["cond1", "cond2"]}

// CORRECT
{"type": "and", "conditions": ["cond1", "cond2"]}
```

### 4. Price Types in limit orders
```json
// WRONG
{"type": "limit_sell", "price": 50000}

// CORRECT - price as string (preserves precision)
{"type": "limit_sell", "price": "50000"}
```

## What works well

### Sequential Logic

The executor handles sequential steps correctly. Use `save_output_as` to pass data between steps.

### Balance Checks

Always check balances before trading:
1. Get balance
2. Compute remaining
3. Verify threshold
4. Execute trade

### Price Validation

Never assume price exists:
1. Get price
2. Check > 0
3. Use in computation

## Testing generated DSL

Before trusting a generated strategy:
1. Validate JSON schema (the server logic does that for you)
2. Check variable references exist (server logic does not do that)
3. Monitor logs for eval errors

## Irony

This DSL exists because while LLMs could be given a powerful MCP server, very frequent executions would become prohibitively expensive. 

Assuming LLMs can one shot correct code flows, we would then have to sandbox the runtime.
God knows what hackers may come up with to defeat sandboxing. The given scope would have access to sensitive information, ports open to the wild, access to potentially unbounded compute, memory and storage resources.

Trading strategies in JSON with a constrained schema is the compromise. Mistakes are still possible but at least they won't segfault.

The executor has extensive logging and some error handling. It will log what went wrong. Read the logs.