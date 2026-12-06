# Linux environment for the transport benchmark (plan section 9.1):
# the pinned Rust toolchain plus GameNetworkingSockets built from source.
#
#   docker build -t dotsix-transport-bench -f tools/gns/Dockerfile tools/gns
#   (see tools/gns/README.md for running it)
FROM rust:1-bookworm

ARG GNS_VERSION=v1.6.1
RUN apt-get update \
 && apt-get install -y --no-install-recommends \
      cmake ninja-build pkg-config protobuf-compiler libprotobuf-dev libssl-dev git \
 && rm -rf /var/lib/apt/lists/*
RUN git clone --depth 1 --branch "${GNS_VERSION}" \
      https://github.com/ValveSoftware/GameNetworkingSockets.git /opt/gns-src \
 && cmake -S /opt/gns-src -B /opt/gns-build -G Ninja \
      -DCMAKE_BUILD_TYPE=Release -DBUILD_EXAMPLES=OFF -DBUILD_TESTS=OFF \
      -DCMAKE_INSTALL_PREFIX=/usr/local \
 && cmake --build /opt/gns-build \
 && cmake --install /opt/gns-build \
 && ldconfig \
 && rm -rf /opt/gns-build
ENV DOTSIX_GNS_LIB_DIR=/usr/local/lib
