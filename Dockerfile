# 1️⃣ Build stage
FROM golang:1.21-alpine AS builder

# workdir
WORKDIR /app

# Dependencies copy
COPY go.mod go.sum ./
RUN go mod download

# Source copy
COPY . .

# Build binary
RUN go build -o sse-server .

# 2️⃣ Production stage
FROM alpine:3.18

# Certificates for HTTPS (agar kerak bo‘lsa)
RUN apk add --no-cache ca-certificates

WORKDIR /app

# Copy binary from builder
COPY --from=builder /app/sse-server .

# Environment variables (Kafka host / port)
ENV KAFKA_BROKERS=192.168.25.64:9092

# Expose port
EXPOSE 8080

# Command to run
CMD ["./sse-server"]
