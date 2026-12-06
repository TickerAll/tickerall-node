# Running TickerAll Node in production

Start on your own machine with the installer (see the [README](../README.md)), then move to
your production environment with the same image and the notes below.

## Where to run it

- One node per licence. Run it on the machine (or private network) where your trading
  application runs, so calls between them stay local.
- Linux x86-64 with Docker. The node needs **outbound** access to TickerAll (HTTPS) and to
  your brokers' trade servers; it needs no inbound access from the internet.
- The licence is bound to the node's data volume. Plan the move to your production servers as
  "start there with a fresh volume, after support resets the binding", or move the volume
  itself. (Moving from TickerAll's staging environment to its production environment is
  different: each environment binds its own node, so no reset is needed.)

## Docker compose

[`examples/docker/compose.yml`](../examples/docker/compose.yml) runs the node with a restart
policy, log rotation and the named volume the installer uses:

```sh
docker login registry.tickerall.com -u node      # paste the node token
docker compose run --rm -it node login           # store the token in the volume, once
docker compose up -d
```

On TickerAll's staging environment, sign in to `registry.staging.tickerall.com` instead. In the
compose file, comment out the production `image:` line, uncomment the staging `image:` line and
`ATLAS_BASE`, and do this before running `login`.

The file has two variants: plaintext published on `127.0.0.1` (the app runs on the same
machine), and TLS published on all interfaces (the app runs elsewhere).

Without a terminal (for example in CI or an orchestrator), skip `login` and pass the token as a
secret instead: mount a file and point `TICKERALL_NODE_KEY_FILE` at it (preferred), or set
`TICKERALL_NODE_KEY` (visible to anyone who can run `docker inspect`).

## TLS

Use TLS whenever the node is reachable from anything other than the machine it runs on:

- `NODE_TLS_CERT` / `NODE_TLS_KEY` for HTTP, `NODE_GRPC_TLS_CERT` / `NODE_GRPC_TLS_KEY` for
  gRPC (the same pair works for both). PEM files, mounted read-only, readable by uid `10001`.
- The certificate must name the host clients use (DNS name or IP in its subject alternative
  names). A certificate from your internal CA is fine; give clients that CA.
- `NODE_GRPC_TLS_CLIENT_CA` makes gRPC require client certificates signed by that CA (mutual
  TLS). HTTP uses server TLS only; every call on both still needs a node grant.
- After renewing the certificate, restart the container to load it.

A quick self-signed setup for testing (not for production):

```sh
mkdir -p tls && cd tls
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes \
  -keyout ca.key -out ca.pem -days 30 -subj "/CN=test CA"
openssl req -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes \
  -keyout key.pem -out node.csr -subj "/CN=node.example.com"
printf 'subjectAltName=DNS:node.example.com\n' > ext.cnf
openssl x509 -req -in node.csr -CA ca.pem -CAkey ca.key -CAcreateserial \
  -out cert.pem -days 30 -extfile ext.cnf
chmod 644 cert.pem key.pem
```

Mount `tls/` at `/tls`, set the four variables, and give clients `ca.pem` (`NODE_GRPC_CA` in the
examples, `--cacert` for curl).

Keep a firewall in front of the published ports too: allow only the hosts that run your app.

## Health and monitoring

- `GET /healthz` returns `200` with `{"status":"ok", ...}` when the node is ready; the image's
  Docker health check uses it (`docker inspect --format '{{.State.Health.Status}}' tickerall-node`).
- gRPC `HealthService.Check` returns the same fields: `status`, `node_version`, `features` (the
  API areas the node serves) and `sessions` (the number of sessions it holds).
- Alert on the container restarting or turning unhealthy, and on your app's session errors
  (`BROKER_UNREACHABLE`, `SESSION_GONE`).
- The node checks its licence with TickerAll while it runs. If the licence is withdrawn, or
  cannot be confirmed for a few minutes (for example because outbound access is blocked), the
  node stops; with `restart: unless-stopped` Docker starts it again once it can sign in.

## Logs

`docker logs tickerall-node` (or `docker compose logs -f`). The node writes to standard error
and never prints a full node token, grant or broker password. Rotate logs with Docker's
logging options (the compose file keeps 5 files of 20 MB).

## Upgrades

- `latest` is the current release. Upgrade with `docker compose pull && docker compose up -d`,
  or by re-running the installer.
- To control upgrades, pin the image by digest:
  `docker inspect --format '{{index .RepoDigests 0}}' registry.tickerall.com/tickerall/tickerall-rs-node:latest`
  gives `registry.tickerall.com/tickerall/tickerall-rs-node@sha256:...`; use that as `image:`.
- A restart closes all sessions. Upgrade in a quiet period, and have your app reopen its
  sessions when the node comes back (it does not keep broker passwords across restarts).

## Data volume

`/data` holds the node token (`node-token`) and the node's ID (`node-id`), both mode `0600`,
owned by uid `10001`. A volume created by an older image has the ID in a file called `hwid`
instead: the node copies it to `node-id` unchanged on its first start and leaves the old file
in place. Back it up with the rest of the machine's configuration. If you replace
it, either restore it or ask support to reset the licence binding. A bind mount instead of a
named volume must be `chown 10001:10001` first.

## Sessions and broker accounts

- Open each account's session once and reuse it; do not open and close sessions per request.
- Read the account state from the session (and `StreamEvents`) instead of polling in a tight
  loop. Use `StreamTicks` for prices.
- A failed `CreateSession` is usually wrong credentials: surface it, do not retry it in a loop.
  Brokers count repeated failed logins.
- Spread many accounts over several gRPC connections (around 100 accounts per connection), and
  send grant renewals on a connection of their own ([API](api.md#streams-and-grant-renewal)).
