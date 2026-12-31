FROM rust:1-bookworm AS build
WORKDIR /app
RUN apt-get update && apt-get install -y --no-install-recommends protobuf-compiler && rm -rf /var/lib/apt/lists/*
COPY Cargo.toml .
COPY src src
RUN cargo build --release

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates && rm -rf /var/lib/apt/lists/*
COPY --from=build /app/target/release/trenitalia-gtfs-rt /usr/local/bin/
RUN install -d -o 65534 -g 65534 /var/cache/trenitalia
ENV CACHE_DIR=/var/cache/trenitalia
USER 65534:65534
EXPOSE 8080
ENTRYPOINT ["trenitalia-gtfs-rt"]
