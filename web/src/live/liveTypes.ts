import type { ChartBar } from '../api.ts'

export type Health = 'waiting' | 'live' | 'paused'
export type Upstream = 'connecting' | 'live' | 'reconnecting' | 'authfailed' | 'unknown'
export type Session = 'closed' | 'pre' | 'regular' | 'after' | 'unknown'

export type Row = {
  symbol: string
  subscription: 'pending' | 'active' | 'rejected' | 'unknown'
  trading_status: string
  reason: string
  bid: number | null
  ask: number | null
  bid_size: number
  ask_size: number
  top_ts_ms: number
  last: number | null
  last_size: number
  trade_ts_ms: number
  day_volume: number
  updated_ms: number
}

export type Snapshot = {
  feed: string
  upstream: Upstream
  session: Session
  ts_ms: number
  rows: Row[]
}

export type Top = {
  symbol: string
  ts_ms: number
  bid: number
  ask: number
  bid_size: number
  ask_size: number
}

/** The trades of one symbol in one minute, merged by the server over ~100 ms. */
export type Trades = {
  symbol: string
  time: number
  ts_ms: number
  first: number
  high: number
  low: number
  last: number
  size: number
  volume: number
}

export type LiveBar = ChartBar & { kind: 'minute' | 'updated' | 'backfill' | 'unknown' }

export type LiveMessage =
  | { type: 'health'; health: Health }
  | ({ type: 'snapshot' } & Snapshot)
  | { type: 'ticks'; tops: Top[]; trades: Trades[] }
  | { type: 'bar'; symbol: string; bar: LiveBar }
  | { type: 'gap'; stream: 'top_of_book' | 'trades' | 'bars' }
