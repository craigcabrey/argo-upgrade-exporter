FROM rust:1-bookworm AS builder

WORKDIR /app
COPY Cargo.toml Cargo.lock ./
COPY src ./src
RUN cargo build --release --locked

FROM gcr.io/distroless/cc-debian12:nonroot

COPY --from=builder /app/target/release/argo-upgrade-exporter /usr/local/bin/argo-upgrade-exporter

EXPOSE 9108
USER 65532:65532

ENTRYPOINT ["/usr/local/bin/argo-upgrade-exporter"]
