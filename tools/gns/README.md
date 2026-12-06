# Transport benchmark environment

`crates/dotsix-transport-bench` compares quinn with GameNetworkingSockets
(plan section 9.1, DR-004). quinn is pure Rust and always builds. The
GameNetworkingSockets backend is behind the `gns` cargo feature, so the
workspace and CI never need the native library.

## Linux (the reference platform for the results)

The Dockerfile pins the Rust image and builds GameNetworkingSockets v1.6.1
from source.

```sh
docker build -t dotsix-transport-bench -f tools/gns/Dockerfile tools/gns
docker run --rm -v "$PWD:/src" -v dotsix-linux-target:/target \
  -e CARGO_TARGET_DIR=/target -w /src dotsix-transport-bench \
  cargo build --release -p dotsix-transport-bench --features gns
docker run --rm -v "$PWD:/src" -v dotsix-linux-target:/target -w /src \
  dotsix-transport-bench sh tools/gns/matrix.sh \
  /target/release/dotsix-transport-bench docs/transport-bench/linux.jsonl 15
```

On Windows hosts, Docker Desktop runs this in its WSL2 virtual machine.

## Windows

vcpkg from the Visual Studio Build Tools builds GameNetworkingSockets 1.6.1
(about 25 minutes the first time):

```sh
cd tools/gns
vcpkg install --triplet x64-windows --x-install-root=../../target/vcpkg
```

Build with the feature, then put `target/vcpkg/x64-windows/bin` on `PATH` so
the DLLs load at run time:

```sh
cargo build --release -p dotsix-transport-bench --features gns
```

`DOTSIX_GNS_DIR` overrides where the build looks for `include/` and `lib/`.

## Running one comparison

```sh
transport-bench run --backend gns   --clients 2048 --seconds 15
transport-bench run --backend quinn --clients 2048 --seconds 15 --endpoints 4
# Through a lossy relay: 2% loss, 25 ± 5 ms each way
transport-bench run --backend quinn --clients 256 --loss 0.02 --delay-ms 25 --jitter-ms 5
```

Server, relay, and clients run as separate processes, so the server's CPU
time and memory are its own. Add `--out FILE` to append each run as JSON.
