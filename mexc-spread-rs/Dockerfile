FROM rust:1-bookworm AS build
WORKDIR /app
COPY Cargo.toml ./
COPY src ./src
COPY tests ./tests
COPY config.json ./config.json
RUN cargo test && cargo build --release
FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates && rm -rf /var/lib/apt/lists/* && useradd --system --uid 10001 bot
WORKDIR /app
COPY --from=build /app/target/release/mexc-spread /usr/local/bin/mexc-spread
COPY config.json /app/config.json
RUN mkdir /app/state && chown bot:bot /app/state
USER bot
ENTRYPOINT ["/usr/local/bin/mexc-spread"]
CMD ["paper", "config.json"]
