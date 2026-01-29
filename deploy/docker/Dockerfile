# Multi-stage build
FROM golang:1.24-alpine AS builder

WORKDIR /app

# Install build dependencies
RUN apk add --no-cache git make

# Copy module files
COPY go.mod go.sum ./
RUN go mod download

# Copy source code
COPY . .

# Build binaries
# We use make build-all to ensure consistent build flags
RUN make build-all

# Final image
FROM alpine:3.19

# Install runtime dependencies
RUN apk add --no-cache ca-certificates tzdata

# Create non-root user
RUN addgroup -S cache && adduser -S cache -G cache

# Copy binaries
COPY --from=builder /app/bin/cache-node /usr/local/bin/
COPY --from=builder /app/bin/cache-cli /usr/local/bin/

# Set ownership
RUN chown cache:cache /usr/local/bin/cache-node /usr/local/bin/cache-cli

# Use non-root user
USER cache

# Expose ports
# 7000: Gossip
# 8080: HTTP
# 9000: gRPC
# 9090: Metrics
EXPOSE 7000 8080 9000 9090

ENTRYPOINT ["cache-node"]
