// Write candles, closed positions and deals to CSV files.
//
//     SYMBOL=EURUSD TIMEFRAME=H1 HOURS=72 npm run export
//
// Writes candles_<SYMBOL>_<TIMEFRAME>.csv, closed_positions.csv and deals.csv into OUT_DIR
// (default: the current folder). Times ending in _ms are broker time, epoch milliseconds.

import { mkdirSync, writeFileSync } from 'node:fs'
import { join } from 'node:path'
import { Node, accountFromEnv, accountRef, env, errorCode, grpc } from './node-client.js'

function writeCsv(path: string, rows: any[], fields: string[]) {
  const cell = (v: unknown) => (/[",\n]/.test(String(v)) ? `"${String(v).replace(/"/g, '""')}"` : String(v))
  const lines = [fields.join(','), ...rows.map((r) => fields.map((f) => cell(r[f])).join(','))]
  writeFileSync(path, lines.join('\n') + '\n')
  console.log(`${path}: ${rows.length} rows`)
}

// The symbol list can still be loading right after the session opens: retry a few times.
async function getCandles(node: Node, request: object): Promise<any[]> {
  for (let attempt = 0; ; attempt++) {
    try {
      return (await node.call(node.candles, 'GetCandles', request, 60)).candles
    } catch (e) {
      if (errorCode(e as grpc.ServiceError) !== 'HISTORY_UNAVAILABLE' || attempt === 4) throw e
      await new Promise((r) => setTimeout(r, 3000))
    }
  }
}

const account = accountFromEnv()
const symbol = env('SYMBOL', 'EURUSD')
const timeframe = env('TIMEFRAME', 'H1')
const hours = Number(env('HOURS', '24'))
const outDir = env('OUT_DIR', '.')
mkdirSync(outDir, { recursive: true })

const node = await Node.connect({ accountRefs: [accountRef(account)], readOnly: true })
node.closeOnSignal()
try {
  const sessionId = await node.openSession(account)
  const ref = { session_id: sessionId }

  const candles = await getCandles(node, { session_id: sessionId, symbol, timeframe, hours })
  writeCsv(join(outDir, `candles_${symbol}_${timeframe}.csv`), candles, ['timestamp', 'open', 'high', 'low', 'close', 'volume'])

  const closed = (await node.call(node.history, 'ListHistoryPositions', ref, 30)).positions
  writeCsv(join(outDir, 'closed_positions.csv'), closed, [
    'position_id', 'symbol', 'side', 'volume', 'open_price', 'close_price', 'open_time_ms',
    'close_time_ms', 'profit', 'swap', 'commission', 'deal_count',
  ])

  const deals = (await node.call(node.history, 'ListHistoryDeals', ref, 30)).deals
  writeCsv(join(outDir, 'deals.csv'), deals, [
    'ticket', 'symbol', 'entry', 'action', 'volume', 'price', 'stop_loss', 'take_profit',
    'time_ms', 'related_ticket',
  ])
} catch (e) {
  const err = e as grpc.ServiceError
  console.error(`error: ${err.code ?? ''} ${err.details ?? err.message}`)
  process.exitCode = 1
} finally {
  await node.close()
}
