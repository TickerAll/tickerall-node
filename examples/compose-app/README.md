# Node and app with docker compose

A template for running your app next to the node on one machine: [`compose.yml`](compose.yml)
starts the node and a sample Python app ([`app/app.py`](app/app.py)) that calls it over the
compose network at `node:8081`.

The node publishes **no port**. It serves plaintext on the compose network, so the connection
never leaves the machine; every call still needs a node grant. If your app runs on another
machine, serve TLS instead (see [`../docker/compose.yml`](../docker/compose.yml) and the README
section on TLS).

```sh
cd examples/compose-app
docker login registry.tickerall.com -u node          # paste the node token
docker compose run --rm -it node login               # store the token in the volume, once
cp .env.example .env                                 # then fill in your API key and account
docker compose up -d --build
docker compose logs -f app
```

Staging (early access): sign in to `registry.staging.tickerall.com` instead, switch the node's
`image:` and `TICKERALL_API_URL` lines as the comments in `compose.yml` say (before `login`), and set
`TICKERALL_API_URL=https://api.staging.tickerall.com` in `.env`.

The node uses the volume `tickerall-node-data`, the same one the installer creates, so it is
the same node as far as your licence is concerned. Stop any other node container first: one
node runs per licence. Output of the app looks like:

```
node node:8081: status=ok version=0.1.0
session open (warm=True)
account: type=Demo balance=...
tick #1 EURUSD bid=... ask=...
```

**A failed login stops the app, on purpose.** If the broker refuses the login (wrong password
or server), a setting is missing or `SYMBOL` is unknown, the app prints the reason and exits
without being restarted, because brokers count repeated failed logins. Fix `.env` and run
`docker compose up -d` again. A dropped stream (for example after the node restarts) exits
with an error, and Docker restarts the app (`restart: on-failure`).

`docker compose stop` sends the app SIGTERM; it closes its session before it exits. Replace
`app/` with your own service and keep `NODE_GRPC_ADDR: node:8081`.
