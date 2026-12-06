// DEMO ACCOUNTS ONLY: market order with SL/TP, move the SL/TP, close.
//
//     SYMBOL=EURUSD npm run demo-trade
//
// Buys the smallest volume (0.01 lot) with a stop loss and take profit 1% away, moves them to
// 0.5% and 2%, then closes the position. Before every trade it asks the node for the account
// type and refuses unless the broker reports "Demo". On Ctrl-C, SIGTERM or a lost reply it
// still closes what it opened.

import { Node, accountFromEnv, accountRef, env, grpc } from './node-client.js'

const VOLUME = 0.01 // the smallest volume; most brokers' minimum

const account = accountFromEnv()
const symbol = env('SYMBOL', 'EURUSD')
const node = await Node.connect({ accountRefs: [accountRef(account)], maxLots: VOLUME })

async function requireDemo(ref: object) {
  const a: any = await node.call(node.accounts, 'GetAccount', ref)
  console.log(`  account_type='${a.account_type}'`)
  if (a.account_type !== 'Demo') {
    throw new Error(`refusing to trade: the broker reports this account as '${a.account_type}', not 'Demo'`)
  }
}

// Subscribe the symbol and wait for its first bid/ask.
async function currentQuote(sessionId: string): Promise<{ bid: number; ask: number }> {
  const sub: any = await node.call(node.quotes, 'Subscribe', { session_id: sessionId, symbol })
  if (!sub.ok) throw new Error(`Subscribe ${symbol}: ${sub.detail}`)
  for (let i = 0; i < 20; i++) {
    const t: any = await node.call(node.quotes, 'GetTicks', { session_id: sessionId })
    const q = t.quotes.find((q: any) => q.symbol === symbol && q.bid != null && q.ask != null)
    if (q) return q
    await new Promise((r) => setTimeout(r, 500))
  }
  throw new Error(`no quote for ${symbol} (is the market open?)`)
}

// Round prices to as many decimals as the quote shows.
function priceRound(reference: number) {
  const decimals = String(reference).split('.')[1]?.length ?? 0
  return (x: number) => Number(x.toFixed(decimals))
}

function show(r: any, what: string): boolean {
  console.log(`${what}: ok=${r.ok} accepted=${r.accepted} ticket=${r.position_ticket} retcode=${r.retcode} detail='${r.detail}'`)
  return r.ok && r.accepted
}

async function showPosition(ref: object, ticket: string) {
  const { positions }: any = await node.call(node.accounts, 'ListPositions', ref)
  const p = positions.find((p: any) => p.ticket === ticket)
  if (p) console.log(`  position ${p.ticket} ${p.symbol} ${p.side} ${p.volume} @ ${p.open_price} sl=${p.sl} tp=${p.tp}`)
  else console.log(`  position ${ticket} is not in ListPositions`)
}

async function positionTickets(ref: object): Promise<Set<string>> {
  const { positions }: any = await node.call(node.accounts, 'ListPositions', ref)
  return new Set(positions.map((p: any) => p.ticket as string))
}

// The ticket of the position this run opened, when the OpenMarket reply did not carry one (timed
// out or interrupted), or undefined. Only positions that were not there before the order count,
// with the same symbol, side, volume, SL and TP; if several match, the newest. Nothing after 5 s
// means the order was not filled.
async function findOpened(ref: object, before: Set<string>, sl: number, tp: number): Promise<string | undefined> {
  const same = (a: number, b: number) => Math.abs(a - b) <= 1e-9 * Math.max(1, Math.abs(b))
  const newer = (a: any, b: any) => BigInt(a.open_time_ms) > BigInt(b.open_time_ms) ||
    (a.open_time_ms === b.open_time_ms && BigInt(a.ticket) > BigInt(b.ticket))
  for (let i = 0; i < 10; i++) {
    const { positions }: any = await node.call(node.accounts, 'ListPositions', ref)
    const found = positions.filter((p: any) => !before.has(p.ticket) && p.symbol === symbol && p.side === 'Buy' &&
      same(p.volume, VOLUME) && same(p.sl, sl) && same(p.tp, tp))
    if (found.length) return found.reduce((a: any, b: any) => (newer(b, a) ? b : a)).ticket
    await new Promise((r) => setTimeout(r, 500))
  }
  return undefined
}

const tickets: string[] = [] // positions to close
let sent: { sl: number; tp: number } | undefined // an order sent but not confirmed yet
let before = new Set<string>() // the account's positions just before the order
let opening: Promise<any> | undefined
let ref = { session_id: '' }
let stopping = false

// Close what this run opened, then the session. Runs once: at the end, or on Ctrl-C / SIGTERM.
let cleaning: Promise<void> | undefined
function cleanup(): Promise<void> {
  cleaning ??= (async () => {
    try {
      if (opening) {
        // An order is still in flight: wait for its reply before deciding what to close.
        const o: any = await opening.catch(() => undefined)
        if (o && !o.accepted) sent = undefined
        if (o?.accepted && o.position_ticket != null) {
          if (!tickets.includes(o.position_ticket)) tickets.push(o.position_ticket)
          sent = undefined
        }
      }
      if (sent) {
        // The order went out without a confirmed ticket: look for the one new position it made.
        const found = await findOpened(ref, before, sent.sl, sent.tp)
        if (found === undefined) console.log('  unconfirmed order: no new position, nothing was filled')
        else {
          console.log(`  unconfirmed order: found ${found}`)
          tickets.push(found)
        }
      }
      for (const ticket of tickets) {
        await requireDemo(ref)
        show(await node.call(node.trades, 'ClosePosition', { ...ref, ticket }, 30), 'ClosePosition')
      }
    } catch (e) {
      console.error(`could not close ${tickets.join(', ')}: ${(e as Error).message}`)
    }
    await node.close()
  })()
  return cleaning
}

for (const signal of ['SIGINT', 'SIGTERM'] as const) {
  process.once(signal, async () => {
    console.log('\nstopping')
    stopping = true
    await cleanup()
    process.exit(130)
  })
}

// After Ctrl-C, stop the main flow at its next step; cleanup() takes over.
const live = () => {
  if (stopping) throw new Error('stopped')
}

try {
  const sessionId = await node.openSession(account)
  ref = { session_id: sessionId }
  const { bid, ask } = await currentQuote(sessionId)
  const r = priceRound(ask)
  console.log(`${symbol} bid=${bid} ask=${ask}`)

  await requireDemo(ref)
  before = await positionTickets(ref)
  live()
  sent = { sl: r(ask * 0.99), tp: r(ask * 1.01) }
  opening = node.call(
    node.trades,
    'OpenMarket',
    { ...ref, symbol, buy: true, volume: VOLUME, ...sent, comment: 'tickerall demo' },
    30,
  )
  const opened: any = await opening
  opening = undefined
  live()
  if (!show(opened, 'OpenMarket')) {
    sent = undefined // refused: nothing was opened
  } else if (opened.position_ticket != null) {
    // (accepted without a ticket: cleanup() looks the position up)
    const ticket = opened.position_ticket as string
    tickets.push(ticket)
    sent = undefined
    await showPosition(ref, ticket)

    await requireDemo(ref)
    live()
    const modified = await node.call(node.trades, 'ModifyPosition', { ...ref, ticket, sl: r(ask * 0.995), tp: r(ask * 1.02) }, 30)
    show(modified, 'ModifyPosition')
    await showPosition(ref, ticket)
  }
} catch (e) {
  if (!stopping) {
    const err = e as grpc.ServiceError
    console.error(`error: ${err.code ?? ''} ${err.details ?? err.message}`)
    process.exitCode = 1
  }
} finally {
  if (!stopping) await cleanup()
}
