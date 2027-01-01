FROM rust:1.93-bookworm AS build
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY crates ./crates
RUN cargo build --locked --release --package bridge-bridge

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/* && useradd --system bridge
COPY --from=build /src/target/release/bridge-bridge /usr/local/bin/whatsapp-bridge
USER bridge
EXPOSE 8098
ENTRYPOINT ["whatsapp-bridge"]
