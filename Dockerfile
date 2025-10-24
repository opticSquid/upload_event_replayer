# ---------- Stage 1: Build ----------
FROM golang:1.25-bookworm AS builder

# Install build dependencies (librdkafka-dev for confluent-kafka-go)
RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential \
    pkg-config \
    librdkafka-dev \
    libssl-dev \
    ca-certificates \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /src

# Copy modules and download first to leverage layer cache
COPY go.mod go.sum ./
RUN go mod download

# Copy source
COPY . .

# Build with CGO enabled (needed for confluent-kafka-go)
ENV CGO_ENABLED=1
ENV GOOS=linux
ENV GOARCH=amd64

# Build the binary
RUN go build -o /out/upload_event_replayer main.go

# ---------- Stage 2: Runtime ----------
FROM debian:bookworm-slim

# Install runtime dependencies for librdkafka and CA certs
RUN apt-get update && apt-get install -y --no-install-recommends \
    librdkafka1 \
    ca-certificates \
    && rm -rf /var/lib/apt/lists/*

# Create non-root user
RUN useradd --create-home --shell /bin/false appuser

WORKDIR /app

# Copy binary from builder
COPY --from=builder /out/upload_event_replayer /app/upload_event_replayer

# Use non-root user
USER appuser

# Entrypoint
ENTRYPOINT ["/app/upload_event_replayer"]
