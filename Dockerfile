FROM rust:1-slim AS builder
WORKDIR /app
COPY . .
RUN cargo build --release --bin crdtdb-daemon

FROM debian:bookworm-slim
COPY --from=builder /app/target/release/crdtdb-daemon /usr/local/bin/crdtdb-daemon
ENV BIND_ADDR=0.0.0.0:8080 \
    DB_PATH=/data
VOLUME /data
EXPOSE 8080
CMD ["crdtdb-daemon"]
