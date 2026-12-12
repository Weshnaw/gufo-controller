# syntax=docker/dockerfile:1
FROM rust:1-slim AS builder
WORKDIR /app

# Dependency layer: compile every crate against a dummy binary. Only
# invalidated by Cargo.toml/Cargo.lock or build.rs's CRD include, so
# ordinary src edits reuse the compiled dependency tree.
COPY Cargo.toml Cargo.lock build.rs ./
COPY src/kubernetes/crd.rs src/kubernetes/crd.rs
RUN mkdir -p src \
    && printf '%s\n' \
        '// Placeholder binary: caches compiled dependencies only.' \
        'const CRDS_YAML: &str = include_str!(concat!(env!("OUT_DIR"), "/crds.yaml"));' \
        '#[allow(dead_code)]' \
        'fn main() { let _ = CRDS_YAML; }' \
        > src/main.rs \
    && cargo build --release --locked

# Real source: cargo reuses the dependency artifacts and builds only the
# crate itself (plus the cheap build.rs rerun).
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
