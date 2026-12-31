FROM rust:1.93.1-slim-bookworm
WORKDIR /app
ENV CARGO_NET_OFFLINE=true CARGO_TARGET_DIR=/tmp/turnstile-build CARGO_INCREMENTAL=0
COPY project/ ./
