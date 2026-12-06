// Several accounts under one grant: one session each, balance and a tick from each.
//
// Accounts come from a file (ACCOUNTS_FILE, one "login,server,password" per line) or from
// ACCOUNTS="login@server,login@server" with each password in MT5_PASSWORD_<login>:
//
//     ACCOUNTS_FILE=accounts.txt SYMBOL=EURUSD npm run multi-account
//
// The tick is for the first symbol whose name starts with SYMBOL, so EURUSD also finds a
// broker's EURUSD.pro or EURUSDm.

import { readFileSync } from 'node:fs'
import { Account, Node, accountRef, env, grpc } from './node-client.js'

function loadAccounts(): Account[] {
  const path = process.env.ACCOUNTS_FILE
  if (path) {
    return readFileSync(path, 'utf8')
      .split('\n')
      .map((l) => l.trim())
      .filter((l) => l && !l.startsWith('#'))
      .map((l) => {
        const [login, server, ...rest] = l.split(',')
        return { login: login.trim(), server: server.trim(), password: rest.join(',') } // the password may contain commas
      })
  }
  return env('ACCOUNTS')
    .split(',')
    .map((item) => {
      const [login, server] = item.trim().split('@')
      return { login, server, password: env(`MT5_PASSWORD_${login}`) }
    })
}

async function firstTick(node: Node, sessionId: string, prefix: string): Promise<string> {
  const { symbols }: any = await node.call(node.quotes, 'ListSymbols', { session_id: sessionId, q: prefix })
  const symbol = symbols.find((s: string) => s.toUpperCase().startsWith(prefix.toUpperCase()))
  if (!symbol) return `no symbol starting with ${prefix}`
  // The stream sends the current quote first; take that one and stop.
  return new Promise((resolve) => {
    const stream = node.quotes.StreamTicks({ session_id: sessionId, symbols: [symbol] }, node.auth(), {
      deadline: new Date(Date.now() + 15_000),
    })
    stream.once('data', (t: any) => {
      resolve(`${t.symbol} bid=${t.bid} ask=${t.ask}`)
      stream.cancel()
    })
    stream.on('error', (e: grpc.ServiceError) => resolve(`${symbol}: no tick (${grpc.status[e.code]})`))
  })
}

const accounts = loadAccounts()
const prefix = env('SYMBOL', 'EURUSD')
// One grant covers every account in the list.
const node = await Node.connect({ accountRefs: accounts.map(accountRef), readOnly: true })
node.closeOnSignal()
try {
  for (const account of accounts) {
    let sessionId: string
    try {
      sessionId = await node.openSession(account)
    } catch (e) {
      // Skip this account; never retry a failed login.
      const err = e as grpc.ServiceError
      console.log(`${accountRef(account)}: could not connect: ${err.code} ${err.details}`)
      continue
    }
    const a: any = await node.call(node.accounts, 'GetAccount', { session_id: sessionId })
    console.log(`${accountRef(account)}: type=${a.account_type} balance=${a.balance} equity=${a.equity}`)
    console.log(`  ${await firstTick(node, sessionId, prefix)}`)
  }
} finally {
  await node.close()
}
