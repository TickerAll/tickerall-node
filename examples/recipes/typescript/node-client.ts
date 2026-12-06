// Shared helper for the TypeScript recipes: settings, node grants, clients and sessions.
//
// Each recipe builds a `Node` for the accounts it uses. The Node holds the current grant,
// replaces it at half its lifetime, and hands every fresh grant to the open streams through
// RenewStreamGrant on a connection of its own.

import { readFileSync } from 'node:fs'
import { dirname, join } from 'node:path'
import { fileURLToPath } from 'node:url'
import * as grpc from '@grpc/grpc-js'
import * as protoLoader from '@grpc/proto-loader'

export function env(name: string, fallback?: string): string {
  const v = process.env[name]
  if (v) return v
  if (fallback === undefined) throw new Error(`${name} is required`)
  return fallback
}

const API_URL = env('TICKERALL_API_URL', 'https://api.tickerall.com').replace(/\/+$/, '')
const API_KEY = env('TICKERALL_API_KEY')
const NODE = env('NODE_GRPC_ADDR', '127.0.0.1:8081')
const GRANT_TTL = Number(env('GRANT_TTL_SECONDS', '300'))

export interface Account {
  login: string
  password: string
  server: string
  host?: string
  port?: number
}

export const accountRef = (a: Account) => `${a.server.toLowerCase()}/${a.login}`

// The account in MT5_LOGIN / MT5_PASSWORD / MT5_SERVER (MT5_HOST / MT5_PORT optional).
export function accountFromEnv(): Account {
  return {
    login: env('MT5_LOGIN'),
    password: env('MT5_PASSWORD'),
    server: env('MT5_SERVER'),
    host: process.env.MT5_HOST || undefined,
    port: Number(env('MT5_PORT', '443')),
  }
}

// ---- load the API from proto/ (no code generation step) ---------------------------------

const here = dirname(fileURLToPath(import.meta.url))
const definition = protoLoader.loadSync(join(here, '../../../proto/tickerall/node/v1/node.proto'), {
  includeDirs: [join(here, '../../../proto')],
  keepCase: true, // field names as in the .proto (session_id, account_type, ...)
  longs: String, // uint64 tickets and logins as strings, so no precision is lost
  enums: String, // enum values by name (POSITION_EVENT_KIND_OPENED, ...)
  defaults: true, // optional fields stay undefined until the node has them
  oneofs: true, // AccountEvent.event names the field that is set
})
const api = (grpc.loadPackageDefinition(definition) as any).tickerall.node.v1

// ---- node grants ------------------------------------------------------------------------

export interface GrantScope {
  accountRefs: string[]
  readOnly?: boolean
  maxLots?: number
}

async function requestGrant(scope: GrantScope): Promise<string> {
  const res = await fetch(`${API_URL}/v1/node/grant`, {
    method: 'POST',
    headers: { Authorization: `Bearer ${API_KEY}`, 'Content-Type': 'application/json' },
    body: JSON.stringify({ ...scope, ttlSeconds: GRANT_TTL }),
  })
  if (!res.ok) throw new Error(`node grant: HTTP ${res.status} ${await res.text()}`)
  return ((await res.json()) as { token: string }).token
}

function credentials(): grpc.ChannelCredentials {
  const ca = process.env.NODE_GRPC_CA
  // TLS when the node is reachable beyond localhost; plaintext on loopback only.
  return ca ? grpc.credentials.createSsl(readFileSync(ca)) : grpc.credentials.createInsecure()
}

export function errorCode(e: grpc.ServiceError): string {
  return e.metadata?.get('x-tickerall-error-code')[0]?.toString() ?? ''
}

export class Node {
  // Clients for the same address share one connection; renewals get a connection of their
  // own (a connection whose stream slots are all taken by streams cannot carry the renewal).
  readonly health = new api.HealthService(NODE, credentials())
  readonly sessions = new api.SessionService(NODE, credentials())
  readonly accounts = new api.AccountService(NODE, credentials())
  readonly quotes = new api.QuoteService(NODE, credentials())
  readonly history = new api.HistoryService(NODE, credentials())
  readonly candles = new api.CandleService(NODE, credentials())
  readonly trades = new api.TradeService(NODE, credentials())
  private readonly renewals = new api.SessionService(NODE, credentials(), { 'grpc.use_local_subchannel_pool': 1 })
  private readonly streams = new Set<string>()
  private readonly owned: string[] = []
  private timer?: NodeJS.Timeout
  private failures = 0
  private closing?: Promise<void>

  private constructor(private readonly scope: GrantScope, private grant: string) {}

  static async connect(scope: GrantScope): Promise<Node> {
    const node = new Node(scope, await requestGrant(scope))
    node.schedule()
    return node
  }

  // Call metadata carrying the current grant.
  auth(): grpc.Metadata {
    const md = new grpc.Metadata()
    md.set('authorization', `Bearer ${this.grant}`)
    return md
  }

  // Promise wrapper for a unary call.
  call<T = any>(client: any, method: string, request: object, seconds = 10): Promise<T> {
    return new Promise((resolve, reject) => {
      client[method](request, this.auth(), { deadline: new Date(Date.now() + seconds * 1000) },
        (err: grpc.ServiceError | null, res: T) => (err ? reject(err) : resolve(res)))
    })
  }

  // Next renewal: at half the grant lifetime, or in 5 s after a failure (up to 6 retries).
  private schedule() {
    const seconds = this.failures > 0 && this.failures < 6 ? 5 : Math.max(1, GRANT_TTL / 2)
    this.timer = setTimeout(() => this.renew(), seconds * 1000)
  }

  // Get a fresh grant and hand it to every open stream.
  private async renew() {
    let ok = true
    try {
      this.grant = await requestGrant(this.scope)
      for (const id of this.streams) {
        try {
          const r: any = await this.call(this.renewals, 'RenewStreamGrant', { stream_id: id })
          console.error(`  renewed stream ${id.slice(0, 8)}..., valid until ${r.valid_until_unix}`)
        } catch (e) {
          const err = e as grpc.ServiceError
          console.error(`  renew stream ${id.slice(0, 8)}... failed: ${err.code} ${err.details}`)
          ok = false
        }
      }
    } catch (e) {
      console.error(`  renew: could not get a grant: ${(e as Error).message}`)
      ok = false
    }
    this.failures = ok ? 0 : this.failures + 1
    if (!this.closing) this.schedule()
  }

  // Register a stream for renewal once its id arrives; it is dropped again when it ends.
  track(stream: grpc.ClientReadableStream<any>) {
    let id: string | undefined
    stream.on('metadata', (md: grpc.Metadata) => {
      id = md.get('x-tickerall-stream-id')[0]?.toString()
      if (id) this.streams.add(id)
    })
    stream.on('close', () => id && this.streams.delete(id))
  }

  // Session id for this account: reuses one the node already holds, else connects it.
  // CreateSession is never retried automatically: a failure is often a wrong password, and
  // brokers count repeated failed logins.
  async openSession(account: Account): Promise<string> {
    if (this.scope.accountRefs.length === 1 && this.scope.accountRefs[0] === accountRef(account)) {
      // A one-account grant lists only that account's sessions (server and login).
      const listed: any = await this.call(this.sessions, 'ListSessions', {})
      const open = listed.sessions.find((s: any) => s.alive && s.account === account.login)
      if (open) {
        console.log(`Using the node's open session for ${account.login} (${open.session_id})`)
        return open.session_id
      }
    }
    const created: any = await this.call(
      this.sessions,
      'CreateSession',
      {
        account: account.login,
        password: account.password,
        server: account.server,
        ...(account.host ? { host: account.host, port: account.port } : {}),
      },
      60,
    )
    console.log(`Opened session for ${account.login} (warm=${created.warm})`)
    this.owned.push(created.session_id)
    return created.session_id
  }

  // On Ctrl-C or SIGTERM: close the sessions this process opened, then exit.
  closeOnSignal() {
    for (const signal of ['SIGINT', 'SIGTERM'] as const) {
      process.once(signal, async () => {
        console.log('\nstopping')
        await this.close()
        process.exit(130)
      })
    }
  }

  // Close the sessions this process opened (not reused ones) and the clients. Safe to call twice.
  close(): Promise<void> {
    this.closing ??= this.closeOnce()
    return this.closing
  }

  private async closeOnce() {
    clearTimeout(this.timer)
    for (const id of this.owned) {
      try {
        await this.call(this.sessions, 'CloseSession', { session_id: id })
        console.log(`Closed session ${id}`)
      } catch (e) {
        const err = e as grpc.ServiceError
        console.log(`CloseSession ${id}: ${err.code} ${err.details}`)
      }
    }
    for (const c of [this.health, this.sessions, this.accounts, this.quotes, this.history, this.candles, this.trades, this.renewals]) {
      c.close()
    }
  }
}

export { grpc }
