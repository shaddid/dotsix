# The distributed harness (plan section 19.2), packaged so the server or the
# bots can run confined on another machine. Build from the repository root:
#
#   docker build -t dotsix-distributed -f tools/distributed/Dockerfile .
#
# Run `dotsix-distributed server ...` or `dotsix-distributed bots ...`;
# see tools/distributed/README.md.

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
ENTRYPOINT ["/usr/local/bin/distributed"]
