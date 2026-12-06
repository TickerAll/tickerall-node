// Stream every tick of one or more symbols to stdout until Ctrl-C.
//
//     SYMBOLS=EURUSD,GBPUSD npm run ticks
//
// The grant is renewed in place, so the stream runs for as long as you leave it.

import { Node, accountFromEnv, accountRef, env, grpc } from './node-client.js'

const account = accountFromEnv()
const symbols = env('SYMBOLS', env('SYMBOL', 'EURUSD'))
  .split(',')
  .map((s) => s.trim())
  .filter(Boolean)
const node = await Node.connect({ accountRefs: [accountRef(account)] })

try {
  const sessionId = await node.openSession(account)
  await new Promise<void>((resolve) => {
    const stream = node.quotes.StreamTicks({ session_id: sessionId, symbols }, node.auth())
    node.track(stream)
    for (const signal of ['SIGINT', 'SIGTERM'] as const) {
      process.once(signal, () => {
        console.log('\nstopping')
        stream.cancel()
      })
    }
    console.log(`Streaming ${symbols.join(', ')} (Ctrl-C to stop)`)
    stream.on('data', (t: any) => {
      const at = new Date(Number(t.node_time_ms)).toISOString().slice(11, 23)
      console.log(`${at} #${t.seq} ${t.symbol} bid=${t.bid} ask=${t.ask}`)
    })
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
