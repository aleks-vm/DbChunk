# syntax=docker/dockerfile:1
#
# Multi-stage build for the dbchunk CLI and MCP server.
# Build:  docker build -t dbchunk:local .
# Run:    docker run --rm dbchunk:local --help

FROM rust:1-bookworm AS builder

WORKDIR /build

# Cache dependency compilation separately from application sources.
COPY Cargo.toml Cargo.lock ./
RUN mkdir -p src benches \
    && printf 'pub fn _dbchunk_dep_cache() {}\n' > src/lib.rs \
    && printf 'fn main() {}\n' > src/main.rs \
    && printf 'fn main() {}\n' > benches/throughput.rs \
    && cargo build --release --locked --bin dbchunk \
    && rm -rf src benches

COPY src ./src
COPY benches ./benches

# Docker COPY preserves source mtimes, which can be older than the placeholder
# files created above; refresh them so Cargo rebuilds the real package instead
# of reusing the cached placeholder artifacts.
RUN find src benches -type f -exec touch {} + \
    && cargo build --release --locked --bin dbchunk

FROM debian:bookworm-slim AS runtime

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --system --uid 10001 --create-home --home-dir /home/dbchunk \
         --shell /usr/sbin/nologin dbchunk \
    && mkdir -p /data /plans \
    && chown -R dbchunk:dbchunk /data /plans

COPY --from=builder /build/target/release/dbchunk /usr/local/bin/dbchunk

USER dbchunk
WORKDIR /data

# MCP server port (see `dbchunk mcp`).
EXPOSE 8765

ENTRYPOINT ["dbchunk"]
CMD ["--help"]
