FROM python:3.11.12-slim-bookworm AS runtime
FROM rust:1.93.1-slim-bookworm
COPY --from=runtime /usr/local/ /usr/local/
WORKDIR /app
ENV CARGO_NET_OFFLINE=true PYTHONDONTWRITEBYTECODE=1 PYTHONUTF8=1 CARGO_INCREMENTAL=0
COPY . /tests/
