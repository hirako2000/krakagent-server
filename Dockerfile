# Build stage
FROM rust:1.94.1-bullseye AS builder

RUN apt-get update && \
    apt-get install -y pkg-config libssl-dev git && \
    rm -rf /var/lib/apt/lists/*

WORKDIR /app

# Build kraken CLI from source
# there is no binary compatible with debian
RUN git clone https://github.com/krakenfx/kraken-cli.git && \
    cd kraken-cli && \
    cargo build --release

# Copy your app source and build it
COPY . ./
RUN cargo build --release

# Runtime stage
FROM debian:bullseye-slim


RUN apt-get update && \
    apt-get install -y ca-certificates libssl1.1 curl && \
    rm -rf /var/lib/apt/lists/*

WORKDIR /app

# Copy kraken CLI from builder stage (already compiled)
COPY --from=builder /app/kraken-cli/target/release/kraken /usr/local/bin/kraken

# Copy your app binary
COPY --from=builder /app/target/release/kraken-agent-server /app/kraken-agent-server
COPY --from=builder /app/.env /app/.env

# Make binaries executable
RUN chmod +x /app/kraken-agent-server && \
    chmod +x /usr/local/bin/kraken

# Create user and chown
RUN adduser --disabled-password --gecos "" appuser && \
    chown -R appuser:appuser /app

# Switch to non-root user
USER appuser

# Start the application
CMD ["/app/kraken-agent-server"]