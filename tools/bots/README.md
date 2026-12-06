# Bots on another machine

The `distributed` harness's bots, in a container, for running load from a
machine other than the server's (plan section 19.2). Bots only connect out:
the container publishes no ports and needs no privileges.

Any network the two machines share works. Over Tailscale, nothing is
special: the transport keeps every packet within the 1,200 bytes of UDP
payload every QUIC path carries (`dotsix_net::INITIAL_MTU`), so the tunnel's
1,280-byte MTU is not a problem.

## 1. Build the image on the bot machine

From a checkout of the repository (any architecture Docker and Rust support):

```sh
docker build -t dotsix-bots -f tools/bots/Dockerfile .
```

Or build it elsewhere for the same architecture and copy it over:
`docker save dotsix-bots | ssh BOTHOST docker load`.

Optional, outside the container: raise the host's socket buffer cap so the
bots get the 8 MiB they ask for (`sudo sysctl -w net.core.rmem_max=8388608`).
Without it they warn and still run.

## 2. Start the server

On the server machine, allow the endpoints' UDP ports from the tailnet only.
On Windows, once, as administrator:

```powershell
New-NetFirewallRule -DisplayName "dotsix server (tailnet)" -Direction Inbound `
  -Protocol UDP -LocalPort 47100-47103 -RemoteAddress 100.64.0.0/10 -Action Allow
```

Then start the server, which waits up to `--join-timeout` seconds (default
120) for every bot:

```sh
distributed server --clients 2048 --cert cert.der --check
```

It prints `LISTENING 0.0.0.0:47100,...` (endpoints `47100` to `47103` with
the default `--endpoints 4`) and writes a fresh certificate to `cert.der`.
Copy the certificate to the bot machine each run, for example with
`tailscale file cp cert.der BOTHOST:` or `scp`.

## 3. Run the bots, confined

On the bot machine, with `SERVER` the server's tailnet address
(`tailscale ip -4` on the server):

```sh
docker run --rm --name dotsix-bots \
  --read-only --cap-drop ALL --security-opt no-new-privileges \
  --cpus 4 --memory 2g --pids-limit 256 \
  -v "$PWD/cert.der:/run/dotsix/cert.der:ro" \
  dotsix-bots \
  --servers $SERVER:47100,$SERVER:47101,$SERVER:47102,$SERVER:47103 \
  --cert /run/dotsix/cert.der --count 2048 --threads 4
```

- `--read-only`, `--cap-drop ALL`, `no-new-privileges`, and the non-root
  user baked into the image confine the process; `--cpus`, `--memory`, and
  `--pids-limit` cap what it can take from the host. 2,048 bots use about
  1–2 cores and well under 1 GB.
- The container uses Docker's default bridge network: it can reach the
  tailnet through the host, and nothing can reach it.
- To split the bots across machines or containers, give each `--first` and
  `--count` (for example `--first 0 --count 1024` and `--first 1024 --count
  1024`). Every id from 0 to `--clients` must be covered once.

The server prints the results, checks consistency with what every bot holds,
and checks the budgets, exactly as `distributed run` does. Each bot process
prints its own load and transport counts, so a saturated bot machine shows.

To narrow it further, a Tailscale ACL can allow the bot machine only UDP
47100–47103 on the server.
