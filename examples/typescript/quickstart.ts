// TickerAll Node quickstart (TypeScript / Node.js, gRPC).
//
// Connects to a running TickerAll Node, opens a session for one MT5 account, reads the
// account and its positions, streams ticks while renewing the node grant in place, and
// (only with DEMO_TRADE=1, on a demo account) opens and closes a 0.01-lot position.
//
// See README.md in this folder for setup.

import { readFileSync } from 'node:fs'
import { dirname, join } from 'node:path'
import { fileURLToPath } from 'node:url'
import * as grpc from '@grpc/grpc-js'
import * as protoLoader from '@grpc/proto-loader'

function env(name: string, fallback?: string): string {
  const v = process.env[name]
  if (v) return v
  if (fallback === undefined) throw new Error(`${name} is required`)
  return fallback
}

const API_URL = env('TICKERALL_API_URL', 'https://api.tickerall.com').replace(/\/+$/, '')
const API_KEY = env('TICKERALL_API_KEY')
const NODE = env('NODE_GRPC_ADDR', '127.0.0.1:8081')
const LOGIN = env('MT5_LOGIN')
const PASSWORD = env('MT5_PASSWORD')
const SERVER = env('MT5_SERVER')
// Optional: pin one trade server. Without MT5_HOST the node resolves MT5_SERVER itself.
const HOST = process.env.MT5_HOST ?? ''
const PORT = Number(env('MT5_PORT', '443'))
const SYMBOL = env('SYMBOL', 'EURUSD')
const STREAM_SECONDS = Number(env('STREAM_SECONDS', '30'))
// How many ticks to print: a number (default 3) or "all".
const PRINT_TICKS = env('PRINT_TICKS', '3')
const PRINT_LIMIT = PRINT_TICKS.toLowerCase() === 'all' ? Infinity : Number(PRINT_TICKS)
if (!Number.isInteger(PRINT_LIMIT) && PRINT_LIMIT !== Infinity) throw new Error('PRINT_TICKS must be a number or "all"')
const GRANT_TTL = Number(env('GRANT_TTL_SECONDS', '300'))
const ACCOUNT_REF = `${SERVER.toLowerCase()}/${LOGIN}`

// ---- load the API from proto/ (no code generation step) ---------------------------------

const here = dirname(fileURLToPath(import.meta.url))
const definition = protoLoader.loadSync(join(here, '../../proto/tickerall/node/v1/node.proto'), {
  includeDirs: [join(here, '../../proto')],
  keepCase: true, // field names as in the .proto (session_id, account_type, ...)
  longs: String, // uint64 tickets and logins as strings, so no precision is lost
  defaults: true,
})
const api = (grpc.loadPackageDefinition(definition) as any).tickerall.node.v1

// ---- node grants ------------------------------------------------------------------------

async function requestGrant(): Promise<{ token: string; exp: number }> {
  const res = await fetch(`${API_URL}/v1/node/grant`, {
    method: 'POST',
    headers: { Authorization: `Bearer ${API_KEY}`, 'Content-Type': 'application/json' },
    body: JSON.stringify({ accountRefs: [ACCOUNT_REF], ttlSeconds: GRANT_TTL }),
  })
  if (!res.ok) throw new Error(`node grant: HTTP ${res.status} ${await res.text()}`)
  return (await res.json()) as { token: string; exp: number }
}

let grant = (await requestGrant()).token

function auth(): grpc.Metadata {
  const md = new grpc.Metadata()
  md.set('authorization', `Bearer ${grant}`)
  return md
}

function deadline(seconds: number): grpc.CallOptions {
  return { deadline: new Date(Date.now() + seconds * 1000) }
}

// Promise wrapper for a unary call.
function call<T>(client: any, method: string, request: object, seconds = 10): Promise<T> {
  return new Promise((resolve, reject) => {
    client[method](request, auth(), deadline(seconds), (err: grpc.ServiceError | null, res: T) =>
      err ? reject(err) : resolve(res),
    )
  })
}

// ---- connection -------------------------------------------------------------------------

function credentials(): grpc.ChannelCredentials {
  const ca = process.env.NODE_GRPC_CA
  // TLS when the node is reachable beyond localhost; plaintext on loopback only.
  return ca ? grpc.credentials.createSsl(readFileSync(ca)) : grpc.credentials.createInsecure()
}

// Clients for the same address share one connection; renewals get a connection of their
// own (a connection whose stream slots are all taken by streams cannot carry the renewal).
const health = new api.HealthService(NODE, credentials())
const sessions = new api.SessionService(NODE, credentials())
const accounts = new api.AccountService(NODE, credentials())
const quotes = new api.QuoteService(NODE, credentials())
const trades = new api.TradeService(NODE, credentials())
const renewals = new api.SessionService(NODE, credentials(), { 'grpc.use_local_subchannel_pool': 1 })

const openStreams = new Set<string>()

// Every half grant lifetime: get a fresh grant and hand it to every open stream. After a
// failure, retry every 5 s (up to 6 times) before waiting for the next round.
let renewFailures = 0
let renewTimer: ReturnType<typeof setTimeout> | undefined
let renewStopped = false
async function renew() {
  let ok = true
  try {
    grant = (await requestGrant()).token
    for (const id of openStreams) {
      try {
        const r: any = await call(renewals, 'RenewStreamGrant', { stream_id: id })
        console.log(`  renewed stream ${id.slice(0, 8)}..., valid until ${r.valid_until_unix}`)
      } catch (e) {
        const err = e as grpc.ServiceError
        console.log(`  renew stream ${id.slice(0, 8)}... failed: ${err.code} ${err.details}`)
        ok = false
      }
    }
  } catch (e) {
    console.log(`  renew: could not get a grant: ${(e as Error).message}`)
    ok = false
  }
  renewFailures = ok ? 0 : renewFailures + 1
  scheduleRenew()
}
function scheduleRenew() {
  if (renewStopped) return
  const seconds = renewFailures > 0 && renewFailures < 6 ? 5 : Math.max(1, GRANT_TTL / 2)
  renewTimer = setTimeout(renew, seconds * 1000)
}
scheduleRenew()

async function main() {
  const h: any = await call(health, 'Check', {}, 5)
  console.log(`Health: status=${h.status} version=${h.node_version}`)

  // CreateSession connects the broker account. Never retry it automatically: a failure is
  // often a wrong password, and brokers count repeated failed logins.
  const t0 = Date.now()
  const created: any = await call(
    sessions,
    'CreateSession',
    { account: LOGIN, password: PASSWORD, server: SERVER, ...(HOST ? { host: HOST, port: PORT } : {}) },
    60,
  )
  const session = { session_id: created.session_id }
  console.log(`CreateSession: warm=${created.warm} in ${((Date.now() - t0) / 1000).toFixed(1)}s`)

  try {
    const a: any = await call(accounts, 'GetAccount', session)
    console.log(`GetAccount: type=${a.account_type} balance=${a.balance} equity=${a.equity} leverage=${a.leverage}`)
    const p: any = await call(accounts, 'ListPositions', session)
    console.log(`ListPositions: ${p.positions.length} open`)
    for (const pos of p.positions.slice(0, 5)) {
      console.log(`  ${pos.ticket} ${pos.symbol} ${pos.side} ${pos.volume} @ ${pos.open_price}`)
    }

    // Stream ticks. The stream id arrives in the initial metadata; the renewal timer hands
    // each fresh grant to it, so the stream outlives the grant it was opened with.
    await new Promise<void>((resolve) => {
      const stream = quotes.StreamTicks({ session_id: created.session_id, symbols: [SYMBOL] }, auth())
      let count = 0
      let streamId: string | undefined
      stream.on('metadata', (md: grpc.Metadata) => {
        streamId = md.get('x-tickerall-stream-id')[0]?.toString()
        if (streamId) openStreams.add(streamId)
      })
      stream.on('data', (t: any) => {
        count++
        if (count <= PRINT_LIMIT) console.log(`  tick #${t.seq} ${t.symbol} bid=${t.bid} ask=${t.ask}`)
      })
      const done = () => {
        if (streamId) openStreams.delete(streamId)
        console.log(`StreamTicks ${SYMBOL}: ${count} ticks in ${STREAM_SECONDS}s`)
        resolve()
      }
      stream.on('error', (e: grpc.ServiceError) => {
        if (e.code !== grpc.status.CANCELLED) console.log(`  tick stream ended: ${e.code} ${e.details}`)
        done()
      })
      setTimeout(() => stream.cancel(), STREAM_SECONDS * 1000)
    })

    if (process.env.DEMO_TRADE === '1') await demoTrade(session)
  } finally {
    const c: any = await call(sessions, 'CloseSession', session)
    console.log(`CloseSession: closed=${c.closed}`)
  }
}

// DEMO ACCOUNTS ONLY: open 0.01 lot and close it again.
async function demoTrade(session: { session_id: string }) {
  const a: any = await call(accounts, 'GetAccount', session)
  if (a.account_type !== 'Demo') {
    console.log(`Demo trade skipped: the broker reports this account as '${a.account_type}', not 'Demo'`)
    return
  }
  const o: any = await call(trades, 'OpenMarket', { ...session, symbol: SYMBOL, buy: true, volume: 0.01 }, 30)
  console.log(
    `OpenMarket: ok=${o.ok} accepted=${o.accepted} ticket=${o.position_ticket} retcode=${o.retcode} detail='${o.detail}'`,
  )
  if (!o.accepted || o.position_ticket == null) return
  const c: any = await call(trades, 'ClosePosition', { ...session, ticket: o.position_ticket }, 30)
  console.log(`ClosePosition: ok=${c.ok} accepted=${c.accepted} detail='${c.detail}'`)
}

try {
  await main()
} catch (e) {
  const err = e as grpc.ServiceError
  console.error(`error: ${err.code ?? ''} ${err.details ?? err.message}`)
  process.exitCode = 1
} finally {
  renewStopped = true
  clearTimeout(renewTimer)
  for (const c of [health, sessions, accounts, quotes, trades, renewals]) c.close()
}
