# TickerAll Node

TickerAll Node is a small service you run on your own machine, next to your application. It
connects to your MetaTrader 5 broker accounts through TickerAll and serves them to your app on
localhost (or your private network) over HTTP and gRPC: account state, positions, history,
candles, a live tick stream and trading.

This repository holds the instructions and client examples. The node itself ships as a Docker
image from the TickerAll registry.

- [Requirements](#requirements)
- [Production or staging](#production-or-staging)
- [Try it locally, step by step](#try-it-locally-step-by-step)
- [1. Get your node token](#1-get-your-node-token)
- [2. Install the node](#2-install-the-node)
- [3. Check that it runs](#3-check-that-it-runs)
- [4. Call the node from your app](#4-call-the-node-from-your-app)
- [Configuration](#configuration)
- [Reaching the node from other machines (TLS)](#reaching-the-node-from-other-machines-tls)
- [Upgrade, stop, remove](#upgrade-stop-remove)
- [Troubleshooting](#troubleshooting)
- More: [API reference](docs/api.md) · [Running in production](docs/production.md) ·
  [Examples](examples/)

## Requirements

- **Docker** on a Linux x86-64 machine.
- **A TickerAll account with the Node licence**, the self-hosted node add-on to the Enterprise
  plan. [Contact us](https://tickerall.com/contact) to have it enabled.
- **Outbound internet access** from that machine to TickerAll (HTTPS) and to your brokers'
  trade servers. The node needs no inbound access from the internet.
- **A TickerAll API key** for your app ([dashboard → API keys](https://tickerall.com/dashboard/api-keys)),
  used to get the short-lived grants your app presents to the node (step 4).

## Production or staging

TickerAll runs two environments, and a node belongs to exactly one of them: its node token,
its image, the API it signs in to and the grants your app sends it all come from the same
environment.

**Production is the default.** The steps in this guide use the production addresses, and the
node and the examples talk to production when `TICKERALL_API_URL` is unset. Staging is
available for evaluation; to use it, take the staging address wherever a production one
appears:

| | Production | Staging |
|---|---|---|
| Website / node token page | `https://tickerall.com/dashboard/node-licence` | `https://staging.tickerall.com/dashboard/node-licence` |
| API keys | `https://tickerall.com/dashboard/api-keys` | the same keys (see below) |
| Installer | `https://tickerall.com/install-node` | `https://staging.tickerall.com/install-node` |
| Registry | `registry.tickerall.com` | `registry.staging.tickerall.com` |
| API (grants) | `https://api.tickerall.com` | `https://api.staging.tickerall.com` |
| Node and examples setting `TICKERALL_API_URL` | unset (the default) | `https://api.staging.tickerall.com` |

What is different on staging:

- **Your sign-in and your API keys are shared.** Sign in at `staging.tickerall.com` with your
  usual TickerAll sign-in. Your API keys belong to that sign-in and work on **both**
  environments, so a key you use against staging is also a production credential that can
  read and trade your production accounts. Treat it as one, and use a key with the narrowest
  scope you need.
- **Its own data.** Broker accounts, node tokens and the node licence are separate per
  environment: connect your broker accounts on staging, and a staging node token does not work
  on production (or the reverse).
- **The licence is enabled per environment**, and each environment binds its own node. If the
  staging node token page says your account does not hold the Node licence,
  [contact us](https://tickerall.com/contact) to enable it on staging.
- **Staging is for evaluation.** It is updated more often than production, can be restarted
  without notice and has no uptime commitment.
- **Moving from staging to production:** create a node token on the production page, run the
  production installer and answer `y` when it asks to replace the stored token (or, by hand,
  run `login` again without `TICKERALL_API_URL` and start the node without it), and unset
  `TICKERALL_API_URL` in your app. Your API key stays the same. The production licence binds
  the node on its first sign-in there; no binding reset is needed.

### Staging quick start

The whole install against staging, end to end:

```sh
# 1. Node token: open https://staging.tickerall.com/dashboard/node-licence, sign in,
#    click "Create node token" and copy the cf_node_... token.

# 2. Install: the staging installer already points the node at staging.
curl -fsSL https://staging.tickerall.com/install-node | sh

# 3. Check it.
curl -s http://127.0.0.1:8080/healthz

# 4. Get a grant from the STAGING API (your usual API key).
curl -s -X POST https://api.staging.tickerall.com/v1/node/grant \
  -H "Authorization: Bearer $TICKERALL_API_KEY" \
  -H 'Content-Type: application/json' -d '{"ttlSeconds": 300}'

# 5. Run any example against staging.
export TICKERALL_API_URL=https://api.staging.tickerall.com
```

By hand, the only differences from [Option B](#option-b-by-hand) are the registry host and
`TICKERALL_API_URL`. **Every** `docker run` of the node image needs
`-e TICKERALL_API_URL=...` on staging: the `login` step, the node itself, and the TLS setup in
[Reaching the node from other machines](#reaching-the-node-from-other-machines-tls). Without it
they sign in to production, where your staging token is unknown (exit code 3):

```sh
IMAGE=registry.staging.tickerall.com/tickerall/node:latest
API=https://api.staging.tickerall.com

docker login registry.staging.tickerall.com -u node     # paste the staging node token
docker pull "$IMAGE"
docker run -it --rm -v tickerall-node-data:/data -e TICKERALL_API_URL="$API" "$IMAGE" login
docker run -d --name tickerall-node --restart unless-stopped \
  -v tickerall-node-data:/data \
  -e TICKERALL_NODE_KEY_FILE=/data/node-token \
  -e TICKERALL_API_URL="$API" \
  -e NODE_ALLOW_PLAINTEXT=1 \
  -p 127.0.0.1:8080:8080 \
  -p 127.0.0.1:8081:8081 \
  "$IMAGE"
```

With docker compose, follow the staging notes at the top of
[`examples/docker/compose.yml`](examples/docker/compose.yml).

## Try it locally, step by step

From nothing to the examples and the benchmark on your own machine. You need Docker access (the
`docker` group or `sudo`), Python 3.9+ with `venv`, and Go 1.26+.

1. **Install or update the node**, then check it. The first time, create a node token first
   ([step 1](#1-get-your-node-token)); the installer asks for it once.
   Running the installer again updates the node and keeps the stored node token (answer `N`,
   the default, when it offers to replace it) and the licence binding (the node's data volume
   stays).

   ```sh
   curl -fsSL https://tickerall.com/install-node | sh   # staging: https://staging.tickerall.com/install-node
   curl -s http://127.0.0.1:8080/healthz
   ```

2. **Get the examples.**

   ```sh
   git clone https://github.com/TickerAll/tickerall-node && cd tickerall-node
   ```

3. **Save your settings once** in a private file, and load it in each new terminal. The file
   holds credentials: keep it out of git, and remember the API key is a production credential
   on staging too.

   ```sh
   cat > ~/tickerall-node.env <<'EOF'
   # export TICKERALL_API_URL=https://api.staging.tickerall.com   # staging only
   export TICKERALL_API_KEY='...'
   export MT5_LOGIN=12345678
   export MT5_PASSWORD='...'
   export MT5_SERVER='MetaQuotes-Demo'
   export SYMBOL=EURUSD
   EOF
   chmod 600 ~/tickerall-node.env
   . ~/tickerall-node.env
   ```

4. **Run a quickstart, then the benchmark.** The quickstart opens a session, reads the account,
   its positions and a quote, and closes the session:

   ```sh
   sh examples/curl/quickstart.sh
   ```

   The benchmark ([details and settings](examples/benchmark/README.md)), first in Python. This
   run measures everything except trades:

   ```sh
   cd examples/benchmark/python
   python3 -m venv .venv && . .venv/bin/activate
   pip install -r requirements.txt
   python -m grpc_tools.protoc -I ../../../proto --python_out=. --grpc_python_out=. tickerall/node/v1/node.proto
   BENCH=baseline,open,unary,ticks BENCH_OUT=run1.json python bench.py
   cd ../../..
   ```

   Then in Go:

   ```sh
   cd examples/benchmark/go
   BENCH=baseline,open,unary,ticks BENCH_OUT=run1.csv go run .
   BENCH=trade BENCH_TRADES=3 go run .      # optional, DEMO ACCOUNTS ONLY: times 3 open-and-close trades
   cd ../../..
   ```

   Type each `BENCH=... go run .` (or `python bench.py`) as one line: settings on a line of
   their own are not passed to the next command, and the run falls back to the defaults (a
   trade run then does not trade). If you `export` them instead, `unset BENCH BENCH_TRADES`
   afterwards so later runs do not trade.

   Each run opens a session (one broker login) unless the node already holds one for the
   account: add `BENCH_KEEP_SESSION=1` to keep it for the next run. On a reused session the
   benchmark skips `GetCandles` unless you set `BENCH_CANDLE_ITERATIONS`. If a login fails,
   fix the settings before running again; never retry a failed login in a loop, because
   brokers count failed logins.

5. **Go further** with the [recipes](examples/recipes) (ticks, events, export, demo trade,
   several accounts) and the templates ([compose app](examples/compose-app),
   [bot skeleton](examples/bot-skeleton)). All the examples: [Examples](#examples).

## 1. Get your node token

The node signs in to TickerAll with a **node token**. You get it in your browser:

1. Open **https://tickerall.com/dashboard/node-licence** and sign in.
2. Click **Create node token**. The token starts with `cf_node_` and is shown **once**: copy it
   now. If you lose it, click **Rotate token** to get a new one (the old one stops working).

The node token is good for one thing only: starting your node and pulling its image. It cannot
read accounts or trade. Keep it secret anyway. One node token exists per account; rotating or
revoking it stops a running node at its next hourly sign-in.

## 2. Install the node

### Option A: the installer (recommended)

On the machine that will run the node:

```sh
curl -fsSL https://tickerall.com/install-node | sh
```

The installer prints the link from step 1, asks you to paste the node token once (the input is
hidden), signs in to the registry, pulls the image and starts the node as the container
`tickerall-node`, with its data in the Docker volume `tickerall-node-data`. Both ports are
published on this machine's loopback only:

| | Address |
|---|---|
| HTTP | `http://127.0.0.1:8080` |
| gRPC | `127.0.0.1:8081` (plaintext) |

Optional environment for the installer: `TICKERALL_NODE_HTTP_PORT` / `TICKERALL_NODE_GRPC_PORT`
(host ports, default `8080` / `8081`), `TICKERALL_NODE_NAME` (container name),
`TICKERALL_NODE_VOLUME` (volume name), `TICKERALL_NODE_TAG` (image tag, default `latest`).
`NODE_DEMO_ONLY=1` makes the node refuse trades on accounts that are not demo accounts.
Run the installer again at any time to upgrade; the stored token is reused.

You can read the script before running it: `curl -fsSL https://tickerall.com/install-node | less`.

### Option B: by hand

```sh
IMAGE=registry.tickerall.com/tickerall/node:latest

# 1. Sign in to the TickerAll registry with your node token (any user name works).
docker login registry.tickerall.com -u node        # paste the node token as the password

# 2. Pull the image.
docker pull "$IMAGE"

# 3. Store the node token in the node's data volume (asks for the token, input hidden).
docker run -it --rm -v tickerall-node-data:/data "$IMAGE" login

# 4. Start the node, published on this machine's loopback only.
docker run -d --name tickerall-node --restart unless-stopped \
  -v tickerall-node-data:/data \
  -e TICKERALL_NODE_KEY_FILE=/data/node-token \
  -e NODE_ALLOW_PLAINTEXT=1 \
  -p 127.0.0.1:8080:8080 \
  -p 127.0.0.1:8081:8081 \
  "$IMAGE"
```

`NODE_ALLOW_PLAINTEXT=1` is needed because inside the container the node listens on `0.0.0.0`,
and the node only serves plaintext on loopback. It is safe **only** with the ports published on
`127.0.0.1` as above. Never combine it with `-p 8080:8080`: that would put grants and broker
passwords on the network unencrypted. To reach the node from other machines, use TLS
([below](#reaching-the-node-from-other-machines-tls)).

`docker login` keeps the token in `~/.docker/config.json` (base64, not encrypted unless you use
a Docker credential helper) so later pulls work. `docker logout registry.tickerall.com` removes
it.

**Keep the data volume.** `tickerall-node-data` holds the node token and the node's ID. Your
licence is bound to the first node that signs in; a node started with a new, empty volume (or on
another machine) is refused until support resets that binding.

## 3. Check that it runs

```sh
curl -s http://127.0.0.1:8080/healthz
# {"status":"ok","node_version":"0.1.0",...,"sessions":0}

docker inspect --format '{{.State.Health.Status}}' tickerall-node   # healthy
docker logs -f tickerall-node
```

The node answers `/healthz` once it has signed in and is ready, usually within a few seconds
(allow up to a minute). The container has a built-in Docker health check on the same endpoint.

## 4. Call the node from your app

### Authenticate: node grants

Every call to the node (except `/healthz` and gRPC `HealthService.Check`) carries a **node
grant**: a short-lived signed token (60 to 300 seconds) that your app gets from the TickerAll API
with your API key, and sends to the node as `Authorization: Bearer <grant>`. The node checks the
grant itself, offline; it never sees your API key.

```sh
curl -s -X POST https://api.tickerall.com/v1/node/grant \
  -H "Authorization: Bearer $TICKERALL_API_KEY" \
  -H 'Content-Type: application/json' \
  -d '{"accountRefs": ["metaquotes-demo/12345678"], "ttlSeconds": 300}'
# {"token":"eyJ...","exp":1767225600}
```

- Request a new grant before the current one expires (at half its lifetime is a good rule).
  Use one grant for many calls; there is no need to request one per call.
- `accountRefs` limits the grant to the listed accounts, each written
  `<server name in lower case>/<login>`. Leave it out for all your accounts. `readOnly: true`
  gives a grant that cannot trade; `maxLots` caps the volume of a single order.
- Only the account that holds the licence can get grants, and only after its node has started
  at least once (until then the API answers `403 NOT_LICENSED`).
- Keep the API key on your server side. The grant is what travels to the node.

Details and error codes: [docs/api.md](docs/api.md#node-grants).

### HTTP

```sh
GRANT=...   # from the call above

# Open a session: connects the broker account and keeps it connected.
curl -s -X POST http://127.0.0.1:8080/v1/sessions \
  -H "Authorization: Bearer $GRANT" -H 'Content-Type: application/json' \
  -d '{"account": 12345678, "password": "<broker password>", "server": "MetaQuotes-Demo"}'
# {"session_id":"s1a2b3...","warm":true,"account":12345678,"detail":"..."}

curl -s -H "Authorization: Bearer $GRANT" http://127.0.0.1:8080/v1/sessions/s1a2b3...            # account
curl -s -H "Authorization: Bearer $GRANT" http://127.0.0.1:8080/v1/sessions/s1a2b3.../positions  # positions
curl -s -X DELETE -H "Authorization: Bearer $GRANT" http://127.0.0.1:8080/v1/sessions/s1a2b3...  # close
```

`server` is the broker server name exactly as your MT5 app shows it; the node looks up that
server's addresses itself and tries them in order. To pin one address, add `"host"` (and
`"port"`, default 443). `server` is always required, even with `host`: the grant is checked
against it, so an empty one is refused with `403`. An unknown name returns
`422 BROKER_NOT_FOUND` with close matches. The broker
password is held in the node's memory only. Do not retry a failed `POST /v1/sessions` in a loop:
a failure is often a wrong password, and brokers count repeated failed logins.

All HTTP routes: [docs/api.md](docs/api.md#http-api). Live streams (ticks, account events) are
on gRPC.

### gRPC

The gRPC API is defined in [`proto/tickerall/node/v1/node.proto`](proto/tickerall/node/v1/node.proto).
Generate a client for your language from it, and send the grant as metadata
(`authorization: Bearer <grant>`) on every call.

Streams (`StreamTicks`, `StreamEvents`) can run for hours, longer than any grant. Keep them
alive by handing each fresh grant to the open stream: read the stream id from the
`x-tickerall-stream-id` response header, and call `SessionService.RenewStreamGrant { stream_id }`
with the new grant in that call's metadata. Send renewals on a separate connection. Every
example below does this.

### Examples

Each example gets a grant, checks health, opens a session, reads the account and positions,
streams ticks while renewing the grant in place, and closes the session. With `DEMO_TRADE=1`
it also opens and closes a 0.01-lot position, **on demo accounts only**: try trading on a demo
account first.

| Language | Folder | Run |
|---|---|---|
| curl (HTTP) | [examples/curl](examples/curl) | `sh quickstart.sh` |
| Python | [examples/python](examples/python) | `python quickstart.py` |
| TypeScript / Node.js | [examples/typescript](examples/typescript) | `npm start` |
| Go | [examples/go](examples/go) | `go run .` |
| Rust | [examples/rust](examples/rust) | `cargo run` |

More examples:

| Example | Folder | What it shows |
|---|---|---|
| Recipe: ticks | [examples/recipes](examples/recipes) | Every tick of several symbols until Ctrl-C, grant renewed in place (Python, TypeScript) |
| Recipe: events | [examples/recipes](examples/recipes) | Positions opened, changed and closed, account changes and pending orders, live (Python, TypeScript) |
| Recipe: export | [examples/recipes](examples/recipes) | Candles, closed positions and deals to CSV files (Python, TypeScript) |
| Recipe: demo-trade | [examples/recipes](examples/recipes) | Market order with SL/TP, modify, close; demo accounts only (Python, TypeScript) |
| Recipe: multi-account | [examples/recipes](examples/recipes) | One grant for several accounts, a session, balance and tick each (Python, TypeScript) |
| Template: compose app | [examples/compose-app](examples/compose-app) | The node plus your app in docker compose, no port published |
| Template: bot skeleton | [examples/bot-skeleton](examples/bot-skeleton) | Signal, risk caps and orders; read-only unless `DEMO_TRADE=1` on a demo account (Python) |
| Benchmark | [examples/benchmark](examples/benchmark) | Latency in ms of unary calls (gRPC and HTTP), tick delivery, session open and, opt-in on a demo account, trades (Python, Go) |

They all read the same environment:

| Variable | Meaning |
|---|---|
| `TICKERALL_API_KEY` | Your TickerAll API key (required) |
| `TICKERALL_API_URL` | TickerAll API for grants (default `https://api.tickerall.com`; staging: `https://api.staging.tickerall.com`) |
| `MT5_LOGIN`, `MT5_PASSWORD`, `MT5_SERVER` | The broker account and its server name (required) |
| `MT5_HOST`, `MT5_PORT` | Optional: pin one trade server address (port default `443`). Without them the node finds the addresses from `MT5_SERVER`. |
| `NODE_GRPC_ADDR` | gRPC address of the node (default `127.0.0.1:8081`) |
| `NODE_URL` | HTTP address of the node, curl example (default `http://127.0.0.1:8080`) |
| `NODE_GRPC_CA` | CA certificate (PEM) when the node serves TLS |
| `SYMBOL` | Symbol to stream / trade (default `EURUSD`) |
| `STREAM_SECONDS` | How long to stream ticks (default `30`) |
| `PRINT_TICKS` | How many of the streamed ticks to print: a number (default `3`) or `all` |
| `GRANT_TTL_SECONDS` | Grant lifetime to request, 60 to 300 (default `300`) |
| `DEMO_TRADE` | `1` to run the demo trade |

**Trading: the node trades real accounts too.** It sends trades to whichever account you open a
session for, real or demo. To have it refuse every account that the broker does not report as a demo
account, set `NODE_DEMO_ONLY=1` on the node: a trade call then returns `ok: false` with the reason in
`detail`. The examples here trade only on demo accounts, and check that themselves.

With the installer:

```sh
curl -fsSL https://tickerall.com/install-node | NODE_DEMO_ONLY=1 sh
```

An update with the installer keeps the setting, `NODE_DEMO_ONLY=0` switches it off, and the last lines
of the installer say which accounts the node trades. With `sudo`, write `| sudo env NODE_DEMO_ONLY=1 sh`.

## Configuration

The node is configured with environment variables on `docker run` (`-e NAME=value`).

| Variable | Default in the image | Meaning |
|---|---|---|
| `NODE_ADDR` | `0.0.0.0:8080` | HTTP listen address (`ip:port` or `localhost:port`). |
| `NODE_GRPC_ADDR` | `0.0.0.0:8081` | gRPC listen address; `off` disables gRPC. |
| `NODE_TLS_CERT`, `NODE_TLS_KEY` | unset | PEM certificate and key for HTTPS. |
| `NODE_GRPC_TLS_CERT`, `NODE_GRPC_TLS_KEY` | unset | PEM certificate and key for gRPC over TLS. |
| `NODE_GRPC_TLS_CLIENT_CA` | unset | PEM CA: gRPC clients must present a certificate it signed (mutual TLS). |
| `NODE_ALLOW_PLAINTEXT` | unset | `1` (or `true`) allows plaintext on a non-loopback address. Only for a container whose ports are published on `127.0.0.1`. Any other value refuses to start. |
| `NODE_DEMO_ONLY` | unset | `1` (or `true`) refuses trades on every account the broker does not report as a demo account. Unset, the node trades real accounts too. |
| `TICKERALL_NODE_KEY_FILE` | unset | File holding the node token (the installer uses `/data/node-token`). |
| `TICKERALL_NODE_KEY` | unset | The node token itself, for orchestrators that inject secrets as environment. Prefer the file. |
| `TICKERALL_API_URL` | unset (production, `https://api.tickerall.com`) | The TickerAll API the node signs in to. `https://api.staging.tickerall.com` for staging; set it on `login` too. See [Production or staging](#production-or-staging). |

The rule behind the listener settings: **plaintext on loopback only.** A listener bound to
anything other than `127.0.0.0/8`, `::1` or `localhost` needs its TLS certificate and key, or
the node refuses to start. The one exception is `NODE_ALLOW_PLAINTEXT=1` for the
loopback-published container. A certificate without its key (or a client CA without both) also
refuses to start; the node never falls back to plaintext silently.

The volume mounted at `/data` holds the node's state (token, node ID). Without
`TICKERALL_NODE_KEY` or `TICKERALL_NODE_KEY_FILE` the node reads `/data/node-token`, and if
there is none and a terminal is attached (`docker run -it`), it asks for the token.

## Reaching the node from other machines (TLS)

To call the node from another machine, serve TLS and publish the ports normally:

```sh
docker run -d --name tickerall-node --restart unless-stopped \
  -v tickerall-node-data:/data \
  -v /etc/tickerall-node/tls:/tls:ro \
  -e TICKERALL_NODE_KEY_FILE=/data/node-token \
  -e NODE_TLS_CERT=/tls/cert.pem -e NODE_TLS_KEY=/tls/key.pem \
  -e NODE_GRPC_TLS_CERT=/tls/cert.pem -e NODE_GRPC_TLS_KEY=/tls/key.pem \
  -p 8080:8080 -p 8081:8081 \
  registry.tickerall.com/tickerall/node:latest
```

- Do **not** set `NODE_ALLOW_PLAINTEXT` here.
- On staging, use the staging image and add
  `-e TICKERALL_API_URL=https://api.staging.tickerall.com`
  ([Production or staging](#production-or-staging)).
- The certificate must name the host your clients connect to. The key file must be readable by
  the container user (uid `10001`).
- Add `-e NODE_GRPC_TLS_CLIENT_CA=/tls/clients-ca.pem` to require client certificates on gRPC.
- Clients point at `https://<host>:8080` (HTTP) and `<host>:8081` with TLS (gRPC); the examples
  take the CA file in `NODE_GRPC_CA`, and curl takes `--cacert` (or `CURL_CA_BUNDLE`).
- Every call still needs a node grant. Restrict the ports to your own networks with a firewall
  as well.

More (docker compose, logs, monitoring): [docs/production.md](docs/production.md).

## Upgrade, stop, remove

```sh
# Upgrade: run the installer again, or by hand:
docker pull registry.tickerall.com/tickerall/node:latest
docker rm -f tickerall-node
docker run -d --name tickerall-node ...        # the same command as before; keep the volume

docker stop tickerall-node                     # stop
docker start tickerall-node                    # start again
docker rm -f tickerall-node                    # remove the container (the volume stays)
```

Removing the volume (`docker volume rm tickerall-node-data`) deletes the node token and the
node's ID; a new volume counts as a new node (see *Keep the data volume* above).

Open sessions do not survive a restart: after the node restarts, your app opens its sessions
again.

## Troubleshooting

| Symptom | What it means | What to do |
|---|---|---|
| `docker login` / `docker pull`: `401 Unauthorized` | The registry did not accept the token: mistyped, rotated or revoked. | Copy the current token from the dashboard (rotate it if lost), `docker login` again. |
| `docker login` / `docker pull`: `403 Forbidden`, "does not hold the Node licence" | Your account does not have the Node licence (or not any more). | Check the dashboard page; contact us. |
| The node exits at start with *node token revoked or invalid* (exit code 3) | The stored token was rotated or revoked, or it belongs to the other environment (a staging token with `TICKERALL_API_URL` unset, or the reverse). | Check `TICKERALL_API_URL` matches where the token came from ([Production or staging](#production-or-staging)). Otherwise re-run the installer, or `docker run -it --rm -v tickerall-node-data:/data <image> login` (on staging add `-e TICKERALL_API_URL=https://api.staging.tickerall.com`), then start the node again. |
| `docker login` / `docker pull`: `401` with a token that works on the other registry | Staging tokens only work on `registry.staging.tickerall.com`, production tokens only on `registry.tickerall.com`. | Use the registry of the environment the token came from. |
| The node exits with *licence missing* (exit code 4) | The licence is missing on your account. | Contact us. |
| The node exits with *the licence is bound to another node* (exit code 5) | The licence is bound to another node (another machine, or a lost data volume). | Start it with the original volume, or ask support to reset the binding. |
| The node exits with exit code 6 | It could not reach TickerAll. | Check outbound HTTPS from the machine (proxy, firewall, DNS). |
| The node refuses to start: *is not a loopback address and no TLS is configured* | A listener is bound off loopback without TLS. | Set the TLS certificate and key, or `NODE_ALLOW_PLAINTEXT=1` with ports published on `127.0.0.1` only. |
| The node refuses to start: `NODE_ALLOW_PLAINTEXT` invalid | The flag must be exactly `1` or `true`. | Fix the value. |
| Port already in use | Another program has 8080 or 8081 on the host. | Publish other host ports (`-p 127.0.0.1:9080:8080`) or set `TICKERALL_NODE_HTTP_PORT` / `TICKERALL_NODE_GRPC_PORT` for the installer. |
| Calls return `401` / gRPC `UNAUTHENTICATED` | Missing, expired or invalid grant. | Request a fresh grant; check the `Authorization: Bearer` header. |
| Calls return `403` / gRPC `PERMISSION_DENIED` | The grant does not cover this account (`accountRefs`), is read-only, or the volume is above `maxLots`. | Request a grant with the right scope. |
| `POST /v1/sessions` returns `502` (gRPC `UNAVAILABLE`, `BROKER_UNREACHABLE`) | The broker did not accept the login or could not be reached. `detail` names the address and the reason. | Check login, password and server name. Do not retry in a loop. |
| `POST /v1/sessions` returns `422` (gRPC `NOT_FOUND`, `BROKER_NOT_FOUND`) | No server with that name. | Copy the server name exactly from your MT5 app; the message lists close matches. |
| `POST /v1/sessions` returns `503` (gRPC `UNAVAILABLE`, `DISCOVERY_UNAVAILABLE`) | The node could not reach the server directory. | Retry later, or pass `host` and `port`. |
| The grant request returns `403 NOT_LICENSED` | The account has no active licence yet, or the node has never started. | Start the node once, then request grants with an API key of the same account. |
| A trade returns `ok: false` | The broker or the node refused it (e.g. market closed, not a demo account). | Read `detail` and `retcode`. |

Still stuck? Contact [TickerAll support](https://tickerall.com/contact) with the output of
`docker logs tickerall-node` (it never prints your full token or passwords).

## Security

Report security issues privately: see [SECURITY.md](SECURITY.md).

## License

The examples and documentation in this repository are MIT licensed ([LICENSE](LICENSE)). The
TickerAll Node image is provided under your TickerAll agreement.
