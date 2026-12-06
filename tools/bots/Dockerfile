# Bots for the distributed harness (plan section 19.2), packaged to run on a
# separate machine against a dotsix server. Build from the repository root:
#
#   docker build -t dotsix-bots -f tools/bots/Dockerfile .
#
# See tools/bots/README.md for running it confined.

FROM rust:1.100.1-bookworm AS build
# aws-lc-rs (rustls) builds with CMake.
RUN apt-get update \
 && apt-get install -y --no-install-recommends cmake \
 && rm -rf /var/lib/apt/lists/*
WORKDIR /src
COPY . .
RUN cargo build --release --locked -p dotsix-bench --bin distributed

FROM debian:bookworm-slim
COPY --from=build /src/target/release/distributed /usr/local/bin/distributed
# No shell needs, no packages, no root.
USER 10001:10001
ENTRYPOINT ["/usr/local/bin/distributed", "bots"]
