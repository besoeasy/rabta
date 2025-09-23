# syntax=docker/dockerfile:1
FROM rust:1-alpine AS builder
RUN apk add --no-cache build-base
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY ui ./ui
COPY src ./src
RUN cargo build --release --locked

FROM alpine:3
RUN apk add --no-cache ca-certificates \
    && adduser -D -u 1000 rabta \
    && mkdir -p /data \
    && chown rabta:rabta /data
COPY --from=builder /src/target/release/rabta /usr/local/bin/rabta
WORKDIR /data
VOLUME /data
EXPOSE 3232
USER rabta
ENV DATA=/data \
    PORT=3232 \
    STORAGE=20GB \
    RUST_LOG=info
HEALTHCHECK --interval=30s --timeout=3s --retries=3 \
  CMD wget -q --spider http://127.0.0.1:3232/api/v1/health || exit 1
ENTRYPOINT ["/usr/local/bin/rabta"]
