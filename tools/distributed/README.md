# The distributed harness on two machines

`distributed` runs a dotsix server and bots in separate processes (plan
section 19.2). This image packages it so either side can run confined on
another machine: `dotsix-distributed server ...` or
`dotsix-distributed bots ...`.

Any network the two machines share works. Tailscale needs nothing special:
the transport keeps every packet within the 1,200 bytes of UDP payload that
every QUIC path carries (`dotsix_net::INITIAL_MTU`), so the tunnel's
1,280-byte MTU is not a problem. Prefer the tailnet to a public address: the
benchmark server accepts any client that names a free id.

## Build the image

On the machine that runs it, from a checkout of the repository (any
architecture Docker and Rust support):

```sh
docker build -t dotsix-distributed -f tools/distributed/Dockerfile .
```

Or build it elsewhere for the same architecture and copy it:
`docker save dotsix-distributed | ssh HOST docker load`.

On Linux hosts, raise the socket buffer cap once so the transport gets the
8 MiB it asks for (`sudo sysctl -w net.core.rmem_max=8388608`; add it to
`/etc/sysctl.d/` to keep it). Without it both sides warn and still run, but
a busy server drops packets.

## Server on a remote Linux machine, bots here

On the server machine (`TSIP` is its tailnet address, `tailscale ip -4`):

```sh
mkdir -p ~/dotsix-run
docker run --rm --name dotsix-server \
  --read-only --cap-drop ALL --security-opt no-new-privileges \
  --cpus 8 --memory 4g --pids-limit 512 \
  --user "$(id -u):$(id -g)" -v ~/dotsix-run:/run/dotsix \
  -p $TSIP:47100-47103:47100-47103/udp \
  dotsix-distributed server --clients 2048 --join-timeout 600 \
  --cert /run/dotsix/cert.der --check
```

- The ports are published on the tailnet address only, so nothing reaches
  the server through the machine's public address.
- The server writes a fresh certificate to `~/dotsix-run/cert.der` each run
  and waits up to `--join-timeout` seconds for every bot. Copy the
  certificate to the bot machine, for example with
  `tailscale file cp ~/dotsix-run/cert.der BOTHOST:` (on Windows, then
  `tailscale file get .` in the folder you run the bots from).
- `--cpus` should leave the server the cores it would have in production;
  its CPU figures are that machine's, not the reference class's.
- Port publishing goes through Docker's NAT. For measurements without it,
  replace `-p ...` with `--network host` and add `--bind $TSIP:47100`.

Then the bots, here on Windows, from the repository:

```sh
cargo build --release -p dotsix-bench --bin distributed
./target/release/distributed bots \
  --servers $TSIP:47100,$TSIP:47101,$TSIP:47102,$TSIP:47103 \
  --cert cert.der --count 2048 --threads 4
```

The server prints the results when the run ends (`docker logs dotsix-server`
if started with `-d`): consistency with what every bot holds, and the
budgets.

## Bots on a remote machine, server here

Allow the server's ports from the tailnet only. On Windows, once, as
administrator:

```powershell
New-NetFirewallRule -DisplayName "dotsix server (tailnet)" -Direction Inbound `
  -Protocol UDP -LocalPort 47100-47103 -RemoteAddress 100.64.0.0/10 -Action Allow
```

Start the server (`distributed server --clients 2048 --cert cert.der
--join-timeout 600 --check`), copy `cert.der` to the bot machine, and run
there (`SERVER` is the server's tailnet address):

```sh
docker run --rm --name dotsix-bots \
  --read-only --cap-drop ALL --security-opt no-new-privileges \
  --cpus 4 --memory 2g --pids-limit 256 \
  -v "$PWD/cert.der:/run/dotsix/cert.der:ro" \
  dotsix-distributed bots \
  --servers $SERVER:47100,$SERVER:47101,$SERVER:47102,$SERVER:47103 \
  --cert /run/dotsix/cert.der --count 2048 --threads 4
```

The bots container publishes nothing: it connects out through the host.

## Notes

- **Confinement.** `--read-only`, `--cap-drop ALL`, `no-new-privileges`, and
  the image's non-root user confine the process; `--cpus`, `--memory`, and
  `--pids-limit` cap what it takes from the host. A Tailscale ACL can narrow
  it further, to UDP 47100–47103 between the two machines.
- **Tunnels.** A VPN tunnel works for control and small runs, but a software
  tunnel's interface queue can overflow on the server's per-tick sends
  above a few hundred players. The server paces each tick's sends over 10 ms
  (`--pace-ms`) to soften this. For large runs, send game traffic over a
  direct path, with the ports allowed from the bot machine's address only.
  Published Docker ports bypass host firewalls such as ufw, so on a public
  address use `--network host` with `--bind ADDRESS:47100` and a firewall
  rule.
- **Bandwidth.** Downstream is about 70 kbps per player, so 2,048 players
  need about 150 Mbps from server to bots, and about 15 Mbps back. Start at
  256 or 512 players and scale up. If the link is the limit, the bots report
  lost packets and the server's skipped or late messages show it.
- **Splitting bots** across processes or machines: give each `--first` and
  `--count` (for example `--first 0 --count 1024` and `--first 1024 --count
  1024`). Every id below `--clients` must be covered once.
