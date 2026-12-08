import { useCallback, useEffect, useRef, useState } from 'react'
import type { Health, LiveMessage, Row, Snapshot, Top, Trades } from './liveTypes.ts'

export type Listener = (message: LiveMessage) => void

export type LiveState = {
  connected: boolean
  health: Health
  snapshot: Snapshot | null
  rows: Row[]
  /** Grows whenever data may have been missed (reconnected to viz, or the gateway came back). */
  epoch: number
}

const RECONNECT_MS = 1000

const INITIAL: LiveState = { connected: false, health: 'waiting', snapshot: null, rows: [], epoch: 0 }

function withTop(row: Row, top: Top): Row {
  return {
    ...row,
    bid: top.bid,
    ask: top.ask,
    bid_size: top.bid_size,
    ask_size: top.ask_size,
    top_ts_ms: top.ts_ms,
    updated_ms: Math.max(row.updated_ms, top.ts_ms),
  }
}

function withTrade(row: Row, trade: Pick<Row, 'last' | 'last_size' | 'trade_ts_ms'>): Row {
  return {
    ...row,
    last: trade.last,
    last_size: trade.last_size,
    trade_ts_ms: trade.trade_ts_ms,
    updated_ms: Math.max(row.updated_ms, trade.trade_ts_ms),
  }
}

/** A snapshot is up to a second old; keep any newer top of book or trade we already have. */
function mergeSnapshot(previous: Row[], snapshot: Snapshot): Row[] {
  const known = new Map(previous.map((row) => [row.symbol, row]))
  return snapshot.rows.map((row) => {
    const old = known.get(row.symbol)
    if (!old) return row
    let next = row
    if (old.top_ts_ms > row.top_ts_ms && old.bid !== null && old.ask !== null) {
      next = withTop(next, { symbol: row.symbol, ts_ms: old.top_ts_ms, bid: old.bid, ask: old.ask, bid_size: old.bid_size, ask_size: old.ask_size })
    }
    if (old.trade_ts_ms > row.trade_ts_ms) {
      next = withTrade(next, old)
    }
    return next
  })
}

function mergeTicks(rows: Row[], tops: Top[], trades: Trades[]): Row[] {
  const topBySymbol = new Map(tops.map((top) => [top.symbol, top]))
  const tradeBySymbol = new Map(trades.map((trade) => [trade.symbol, trade]))
  return rows.map((row) => {
    let next = row
    const top = topBySymbol.get(row.symbol)
    if (top && top.ts_ms >= row.top_ts_ms) next = withTop(next, top)
    const trade = tradeBySymbol.get(row.symbol)
    if (trade && trade.ts_ms >= row.trade_ts_ms) {
      next = withTrade(next, { last: trade.last, last_size: trade.size, trade_ts_ms: trade.ts_ms })
    }
    return next
  })
}

function reduce(state: LiveState, message: LiveMessage): LiveState {
  switch (message.type) {
    case 'health': {
      const cameBack = message.health === 'live' && state.health !== 'live'
      return { ...state, health: message.health, epoch: cameBack ? state.epoch + 1 : state.epoch }
    }
    case 'snapshot': {
      const snapshot: Snapshot = {
        feed: message.feed,
        upstream: message.upstream,
        session: message.session,
        ts_ms: message.ts_ms,
        rows: message.rows,
      }
      return { ...state, snapshot, rows: mergeSnapshot(state.rows, snapshot) }
    }
    case 'ticks':
      return { ...state, rows: mergeTicks(state.rows, message.tops, message.trades) }
    default:
      return state
  }
}

/** One WebSocket to viz's /api/live, reconnecting every second while it is down. */
export function useLiveSocket() {
  const [state, setState] = useState<LiveState>(INITIAL)
  const listeners = useRef(new Set<Listener>())

  useEffect(() => {
    let stopped = false
    let socket: WebSocket | null = null
    let retry: number | undefined

    const connect = () => {
      const protocol = window.location.protocol === 'https:' ? 'wss' : 'ws'
      const ws = new WebSocket(`${protocol}://${window.location.host}/api/live`)
      socket = ws
      ws.onopen = () => {
        if (!stopped) setState((s) => ({ ...s, connected: true, epoch: s.epoch + 1 }))
      }
      ws.onmessage = (event: MessageEvent<string>) => {
        if (stopped) return
        const message = JSON.parse(event.data) as LiveMessage
        setState((s) => reduce(s, message))
        listeners.current.forEach((listener) => listener(message))
      }
      ws.onclose = () => {
        if (stopped) return
        setState((s) => ({ ...s, connected: false }))
        retry = window.setTimeout(connect, RECONNECT_MS)
      }
    }

    connect()
    return () => {
      stopped = true
      window.clearTimeout(retry)
      socket?.close()
    }
  }, [])

  const listen = useCallback((listener: Listener) => {
    listeners.current.add(listener)
    return () => {
      listeners.current.delete(listener)
    }
  }, [])

  return { state, listen }
}
