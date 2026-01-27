FROM golang:1.22-alpine AS builder

WORKDIR /app

# Install build dependencies
RUN apk add --no-cache git make

# Copy go mod files first for better caching
COPY go.mod go.sum ./
RUN go mod download

# Copy source code
COPY . .

# Build binary
RUN CGO_ENABLED=0 GOOS=linux go build -ldflags="-s -w" -o /cache-node ./cmd/node

# Runtime image
FROM alpine:3.19

RUN apk add --no-cache ca-certificates tzdata

# Create non-root user
RUN adduser -D -g '' cacheuser
USER cacheuser

COPY --from=builder /cache-node /usr/local/bin/cache-node

# Gossip port
EXPOSE 7000
# HTTP port
EXPOSE 8080
# gRPC port
EXPOSE 9000
# Metrics port
EXPOSE 9090

ENTRYPOINT ["cache-node"]
