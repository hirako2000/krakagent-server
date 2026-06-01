
## About

Rust is unforgiving. The compiler catches what you miss, but that doesn't you can make a mess. These boundaries exist because we value sanity.

## Boundaries

### Unsafe Code
Never write `unsafe` blocks. If you think you need unsafe, you're likely wrong. Ask a human.

### Async Runtime

You may use `tokio::spawn` but will not:
- Mix runtimes (no `std::thread` with tokio)
- Block the async thread with sync operations without `spawn_blocking`
- Create unbounded channel leaks

**Why**: Async in Rust is subtle. You tend to block the executor or create subtle deadlocks.

### Mutex & lock management

You will:
- Use `tokio::sync::Mutex` for async contexts
- Keep lock scopes minimal
- `?` operator inside locks is forbidden (use `.lock().await?` then assign)

You will **not**:

- Hold locks across await points without justification, in doubt ASK.
- Use `std::sync::Mutex` in async contexts
- Implement custom locking strategies

**Why**: Lock poisoning, deadlocks, and await-in-lock are common even among humans. Don't. in doubt ask.

## What you are good at

### Data structures

- Implementing `Serialize`/`Deserialize` for new types
- Adding fields to existing structs
- Creating typed wrappers for primitive values

But consider reusing existing structures.

### Error handling

- Adding `anyhow::Context` to existing errors
- Implementing `Display` for error types
- Converting between error types with `map_err`

### Database operations

- Writing SQLx queries with proper bindings
- Adding new repository methods following existing patterns
- Creating migration SQL (with rollbacks)

### CLI integration

- Adding new `kraken` subcommand wrappers
- Parsing JSON responses into structs
- Error handling for external commands

## WebSocket rules

### Message types

When adding a new message type:
1. Add variant to `handle_client_message` match
2. Create handler function (keep it small)
3. Add test in `handlers_test.rs`
4. Document the request/response format

### Broadcasting

- Use `state.broadcast()` for messages to all clients
- Use `state.send_to_client()` for targeted responses
- Never send raw strings - always use `serde_json::json!`

**Why**: The WebSocket protocol is the API contract. Breaking it breaks the UI.

## Database guidelines

### Schema changes

You may suggest migrations but will not:
- Delete columns without deprecation strategy
- Change column types without handling existing data
- Remove indexes without justification

In doubt, ASK.

### Queries

- Always use parameter binding (`?` or `$1`)
- Never concatenate strings into SQL
- Return `Result<T, anyhow::Error>` from repository methods

## Testing Expectations

You are expected to:
- Add tests for new handlers
- Update existing tests when changing behavior
- Use `:memory:` database for unit tests

You are **not** expected to:
- Achieve 100% coverage
- Make Mocks so complex that it becomes unmaintainable, consider throwing the towel.
- Write integration tests for the CLI

## Configuration

The server uses environment variables. You may:
- Suggest new config keys
- Add defaults in `Config::from_env()`

You will **not**:
- Hardcode paths (use `std::env::current_dir()`)
- Assume directory structure

## DSL Executor Rules

The DSL executor is the most complex part. When modifying it:

1. **Test with actual commands** - Mocking misses real CLI quirks
2. **Variable resolution** - `$variable` syntax is sacred
3. **Condition evaluation** - Types matter (string vs number)
4. **Error propagation** - Use `anyhow::bail!()` for clear messages

Do not "simplify" the executor. It works. Complexity exists for a reason.

## Final Instructions

### Before Writing Code
1. Check existing patterns, copy patterns what works
2. Consider error cases
3. Think about cancellation, tasks should clean up

### When Unsure

Say "I need clarity on X" rather than guessing. The compiler will catch syntax errors but not logic errors.

### Code Review Flags
Use comments for anything questionable:
- `// FIXME:` for known issues
- `// TODO:` for future work
- `// AI-NOTE:` for AI-generated code needing review

### What will Be Rejected
- `unwrap()` outside of tests or startup
- `expect("message")` without justification
- `clone()` on large structs when references work
- `Arc<Mutex<T>>` when `RwLock` might be better

## Reality

Rust is not that hard. But you make it harder by generating code that looks correct but violates borrowing rules in subtle ways.

If the compiler fails, don't brute force your way. Consider local refactor first.


Now write some code. We'll fix the lifetimes. Again.