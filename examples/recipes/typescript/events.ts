// Print live position, account and pending-order events until Ctrl-C.
//
//     npm run events
//
// The stream starts with the current state (every open position as "opened", the account,
// the order book), then sends one event per change.

import { Node, accountFromEnv, accountRef, grpc } from './node-client.js'

const KINDS: Record<string, string> = {
  POSITION_EVENT_KIND_OPENED: 'opened',
  POSITION_EVENT_KIND_UPDATED: 'changed',
  POSITION_EVENT_KIND_CLOSED: 'closed',
}

function show(e: any): string {
  if (e.event === 'position') {
    const p = e.position.position
    const what = KINDS[e.position.kind] ?? '?'
    if (e.position.kind === 'POSITION_EVENT_KIND_CLOSED') return `position ${what}: ${p.ticket}` // only the ticket
    return `position ${what}: ${p.ticket} ${p.symbol} ${p.side} ${p.volume} @ ${p.open_price} sl=${p.sl} tp=${p.tp}`
  }
  if (e.event === 'account') {
    const a = e.account
    return `account: balance=${a.balance} equity=${a.equity} margin=${a.margin_used} free=${a.free_margin}`
  }
  if (e.event === 'orders') {
    const lines = [`orders: ${e.orders.orders.length} pending`]
    for (const o of e.orders.orders) {
      lines.push(`  ${o.ticket} ${o.symbol} type=${o.order_type} ${o.volume} @ ${o.price} sl=${o.sl} tp=${o.tp}`)
    }
    return lines.join('\n')
  }
  return `unknown event ${e.event}`
}

const account = accountFromEnv()
const node = await Node.connect({ accountRefs: [accountRef(account)] })

try {
  const sessionId = await node.openSession(account)
  await new Promise<void>((resolve) => {
    // All three kinds (positions, account, orders); set the flags to pick fewer.
    const stream = node.accounts.StreamEvents({ session_id: sessionId }, node.auth())
    node.track(stream)
    for (const signal of ['SIGINT', 'SIGTERM'] as const) {
      process.once(signal, () => {
        console.log('\nstopping')
        stream.cancel()
      })
    }
    console.log('Streaming account events (Ctrl-C to stop)')
    stream.on('data', (e: any) => console.log(`#${e.seq} ${show(e)}`))
    stream.on('error', (e: grpc.ServiceError) => {
      if (e.code !== grpc.status.CANCELLED) console.log(`stream ended: ${e.code} ${e.details}`)
    })
    stream.on('close', resolve)
  })
} catch (e) {
  const err = e as grpc.ServiceError
  console.error(`error: ${err.code ?? ''} ${err.details ?? err.message}`)
  process.exitCode = 1
} finally {
  await node.close()
}
