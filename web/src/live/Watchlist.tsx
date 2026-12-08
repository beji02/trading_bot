import { useState } from 'react'
import type { FormEvent } from 'react'
import { COLORS } from '../chartData.ts'
import { addSymbol, removeSymbol } from './liveApi.ts'
import type { Row } from './liveTypes.ts'

type Props = {
  rows: Row[]
  now: number
  selected: string | null
  onSelect: (symbol: string) => void
}

const TRADING_STATUS: Record<string, string> = {
  T: 'trading',
  '5': 'trading',
  H: 'halted',
  '2': 'halted',
  P: 'paused (LULD)',
  Q: 'quotes only',
}

function status(row: Row): [string, string] {
  if (row.subscription === 'pending') return ['subscribing…', 'muted']
  if (row.subscription === 'rejected') return ['rejected by Alpaca', 'bad']
  if (row.subscription !== 'active') return [row.subscription, 'muted']
  if (!row.trading_status) return ['active', 'good']
  const name = TRADING_STATUS[row.trading_status] ?? `status ${row.trading_status}`
  const text = row.reason ? `${name} (${row.reason})` : name
  return [text, name === 'halted' || name.startsWith('paused') ? 'bad' : 'good']
}

const price = (value: number | null) => (value === null ? '–' : value.toFixed(value >= 1 ? 2 : 4))

const BOX_HEIGHT = 34
const BOX_WINDOW_BP = 50
const LABEL_HEIGHT = 15

const clamp = (value: number, low: number, high: number) => Math.min(Math.max(value, low), high)

function BookPrices({ row }: { row: Row }) {
  const { bid, ask } = row
  if (bid === null || ask === null) return <>–</>
  const center = BOX_HEIGHT / 2
  const halfSpreadBp = ((ask - bid) / (ask + bid)) * 10_000
  const offset = clamp((halfSpreadBp / (BOX_WINDOW_BP / 2)) * center, 1.5, center - 2)
  const label = (y: number) => clamp(y, LABEL_HEIGHT / 2, BOX_HEIGHT - LABEL_HEIGHT / 2)
  const lines = [
    { side: 'ask', value: ask, y: center - offset, labelY: label(Math.min(center - offset, center - LABEL_HEIGHT / 2)), color: COLORS.down },
    { side: 'bid', value: bid, y: center + offset, labelY: label(Math.max(center + offset, center + LABEL_HEIGHT / 2)), color: COLORS.up },
  ]
  const widest = price(ask).length >= price(bid).length ? price(ask) : price(bid)
  return (
    <div className="book" title={`spread ${spread(row)}; the box spans ${BOX_WINDOW_BP} bp around the mid price`}>
      <div className="book-box" style={{ height: BOX_HEIGHT }}>
        {lines.map((line) => (
          <div key={line.side} className="book-line" style={{ top: line.y - 1, background: line.color }} />
        ))}
      </div>
      <div className="book-labels" style={{ height: BOX_HEIGHT }}>
        <span className="sizer">{widest}</span>
        {lines.map((line) => (
          <span key={line.side} className={line.side} style={{ top: line.labelY, lineHeight: `${LABEL_HEIGHT}px` }}>
            {price(line.value)}
          </span>
        ))}
      </div>
    </div>
  )
}

function SizeBars({ row }: { row: Row }) {
  if (row.bid === null) return <>–</>
  const largest = Math.max(row.bid_size, row.ask_size, 1)
  const height = (size: number) => (size > 0 ? `${Math.max(8, (size / largest) * 100)}%` : '0')
  const sides = [
    { name: 'bid', size: row.bid_size, color: COLORS.up },
    { name: 'ask', size: row.ask_size, color: COLORS.down },
  ]
  return (
    <div className="size-bars" title={`bid size ${row.bid_size} × ask size ${row.ask_size}`}>
      {sides.map((side) => (
        <div key={side.name} className="track">
          <div className="bar" style={{ height: height(side.size), background: side.color }} />
        </div>
      ))}
      {sides.map((side) => (
        <span key={side.name}>{side.size.toLocaleString('en-US')}</span>
      ))}
    </div>
  )
}

function spread(row: Row): string {
  if (row.bid === null || row.ask === null) return '–'
  const width = row.ask - row.bid
  const bps = (width / ((row.ask + row.bid) / 2)) * 10_000
  return `${width.toFixed(2)} · ${bps.toFixed(1)} bp`
}

function age(now: number, updatedMs: number): string {
  if (!updatedMs) return '–'
  const seconds = Math.max(0, (now - updatedMs) / 1000)
  if (seconds < 1) return 'now'
  if (seconds < 60) return `${Math.floor(seconds)} s ago`
  if (seconds < 3600) return `${Math.floor(seconds / 60)} min ago`
  return `${Math.floor(seconds / 3600)} h ago`
}

export function Watchlist({ rows, now, selected, onSelect }: Props) {
  const [input, setInput] = useState('')
  const [message, setMessage] = useState({ text: '', isError: false })

  async function run(action: () => Promise<string>): Promise<boolean> {
    setMessage({ text: '…', isError: false })
    try {
      setMessage({ text: await action(), isError: false })
      return true
    } catch (error) {
      setMessage({ text: error instanceof Error ? error.message : String(error), isError: true })
      return false
    }
  }

  const submit = async (event: FormEvent) => {
    event.preventDefault()
    const symbol = input.trim().toUpperCase()
    if (symbol && (await run(() => addSymbol(symbol)))) setInput('')
  }

  return (
    <>
      <form className="controls" onSubmit={(event) => void submit(event)}>
        <label>
          Add symbol{' '}
          <input value={input} onChange={(e) => setInput(e.target.value)} placeholder="e.g. NVDA" size={10} />
        </label>
        <button type="submit">Add</button>
        <span className={message.isError ? 'status error' : 'status'}>{message.text}</span>
      </form>
      <table className="watchlist">
        <thead>
          <tr>
            <th>Symbol</th>
            <th>Status</th>
            <th className="num">Last</th>
            <th className="num">Ask / Bid</th>
            <th className="center">Bid · Ask size</th>
            <th className="num">Spread</th>
            <th className="num">Day volume</th>
            <th>Updated</th>
            <th />
          </tr>
        </thead>
        <tbody>
          {rows.map((row) => {
            const [statusText, statusTone] = status(row)
            return (
              <tr key={row.symbol} className={row.symbol === selected ? 'selected' : ''} onClick={() => onSelect(row.symbol)}>
                <td className="symbol">{row.symbol}</td>
                <td className={statusTone}>{statusText}</td>
                <td className="num">{price(row.last)}</td>
                <td className="num">
                  <BookPrices row={row} />
                </td>
                <td className="center">
                  <SizeBars row={row} />
                </td>
                <td className="num">{spread(row)}</td>
                <td className="num">{row.day_volume.toLocaleString('en-US')}</td>
                <td className="muted">{age(now, row.updated_ms)}</td>
                <td>
                  <button
                    type="button"
                    className="remove"
                    title={`Remove ${row.symbol}`}
                    onClick={(event) => {
                      event.stopPropagation()
                      void run(() => removeSymbol(row.symbol))
                    }}
                  >
                    ✕
                  </button>
                </td>
              </tr>
            )
          })}
        </tbody>
      </table>
      {rows.length === 0 && <p className="note">The watchlist is empty: add a symbol above.</p>}
    </>
  )
}
