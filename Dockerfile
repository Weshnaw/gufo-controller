# syntax=docker/dockerfile:1
FROM rust:1-slim AS builder
WORKDIR /app

COPY Cargo.toml Cargo.lock ./
COPY build.rs ./
COPY src ./src
COPY templates ./templates
COPY deploy ./deploy

RUN cargo build --release --locked

FROM gcr.io/distroless/cc-debian12:latest
ARG BUILD_DATE
ARG VCS_REF
LABEL org.opencontainers.image.title="gufo-controller" \
      org.opencontainers.image.description="Kubernetes operator and OpenAI gateway for gufo-served models" \
      org.opencontainers.image.created=${BUILD_DATE} \
      org.opencontainers.image.revision=${VCS_REF}
COPY --from=builder /app/target/release/gufo-controller /usr/local/bin/gufo-controller
EXPOSE 8080 8090
ENTRYPOINT ["/usr/local/bin/gufo-controller"]
