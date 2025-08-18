# Multi-stage Docker build for rendez-vous-exec
# Creates a minimal, secure container with the compiled binary

#===============================================================================
# Build Stage: Compile the Rust application
#===============================================================================
FROM rust:1.89-bookworm AS builder

# Install build dependencies
RUN apt-get update && apt-get install -y \
    pkg-config \
    libssl-dev \
    && rm -rf /var/lib/apt/lists/*

# Set working directory
WORKDIR /app

# Copy dependency manifests first for better caching
COPY Cargo.toml Cargo.lock ./

# Create a dummy main.rs to build dependencies
RUN mkdir src && echo "fn main() {}" > src/main.rs && echo "" > src/lib.rs

# Build dependencies (this layer will be cached unless Cargo.toml changes)
RUN cargo build --release && rm -rf src

# Copy source code
COPY src ./src

# Build the actual application
# Touch src/main.rs to ensure cargo rebuilds the binary
RUN touch src/main.rs && \
    cargo build --release --bin rendez-vous-exec && \
    strip target/release/rendez-vous-exec

#===============================================================================
# Runtime Stage: Minimal secure container
#===============================================================================
FROM gcr.io/distroless/cc-debian12:nonroot

# Add metadata
LABEL org.opencontainers.image.title="rendez-vous-exec"
LABEL org.opencontainers.image.description="A tiny remote execution system over WebSockets"
LABEL org.opencontainers.image.vendor="rendez-vous-exec"
LABEL org.opencontainers.image.licenses="MIT"

# Accept build arguments for metadata
ARG BUILDTIME
ARG VERSION=dev
ARG REVISION=unknown

LABEL org.opencontainers.image.created="${BUILDTIME}"
LABEL org.opencontainers.image.version="${VERSION}"
LABEL org.opencontainers.image.revision="${REVISION}"

# Copy the compiled binary from builder stage
COPY --from=builder /app/target/release/rendez-vous-exec /usr/local/bin/rendez-vous-exec

# Set environment variables
ENV RUST_LOG=info
ENV RUST_BACKTRACE=1

# Expose default port
EXPOSE 8080

# Default command
ENTRYPOINT ["/usr/local/bin/rendez-vous-exec"]
CMD ["--help"]