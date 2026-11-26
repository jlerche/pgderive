FROM rust:1.95.0-bookworm AS build
RUN apt-get update && apt-get install -y --no-install-recommends libclang-dev zstd && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY Cargo.toml Cargo.lock ./
COPY engine engine
COPY services/api services/api
RUN --mount=type=cache,id=pgderive-api-build,target=/app/target,sharing=locked cargo build --release --locked -p pgderive-api && cp target/release/pgderive-api /usr/local/bin/pgderive-api

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends libssl3 libstdc++6 ca-certificates && rm -rf /var/lib/apt/lists/*
COPY --from=build /usr/local/bin/pgderive-api /usr/local/bin/pgderive-api
USER 10001:10001
STOPSIGNAL SIGINT
ENTRYPOINT ["/usr/local/bin/pgderive-api"]
