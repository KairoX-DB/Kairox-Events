# syntax=docker/dockerfile:1
FROM rust:1-bookworm AS build
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY src ./src
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/usr/local/cargo/git \
    --mount=type=cache,target=/src/target \
    cargo build --release --locked --bin kairox-events \
 && cp target/release/kairox-events /usr/local/bin/kairox-events

FROM debian:bookworm-slim
RUN useradd --system --uid 10001 --home-dir /data kairox \
 && install -d -o kairox -g kairox -m 0750 /data
COPY --from=build /usr/local/bin/kairox-events /usr/bin/kairox-events
USER kairox
VOLUME ["/data"]
HEALTHCHECK --interval=10s --timeout=5s --start-period=10s CMD ["kairox-events", "health"]
ENTRYPOINT ["/usr/bin/kairox-events"]
