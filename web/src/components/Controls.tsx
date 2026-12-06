import type { FormEvent } from 'react'
import type { Feed, Session, Timeframe } from '../api.ts'

export type Selection = {
  symbol: string
  feed: Feed
  start: string
  end: string
  timeframe: Timeframe
  session: Session
}

type Props = {
  symbols: string[]
  dates: string[]
  selection: Selection
  status: { text: string; isError: boolean }
  onChange: (selection: Selection) => void
  onSymbolChange: (symbol: string) => void
  onLoad: () => void
}

const TIMEFRAMES: [Timeframe, string][] = [
  ['1Min', '1 min'],
  ['5Min', '5 min'],
  ['15Min', '15 min'],
  ['1Hour', '1 hour'],
  ['1Day', '1 day'],
]

export function Controls({ symbols, dates, selection, status, onChange, onSymbolChange, onLoad }: Props) {
  const set = <K extends keyof Selection>(key: K, value: Selection[K]) => onChange({ ...selection, [key]: value })
  const firstDate = dates[0]
  const lastDate = dates[dates.length - 1]

  const submit = (event: FormEvent) => {
    event.preventDefault()
    onLoad()
  }

  return (
    <form className="controls" onSubmit={submit}>
      <label>
        Symbol{' '}
        <select value={selection.symbol} onChange={(e) => onSymbolChange(e.target.value)}>
          {symbols.map((symbol) => (
            <option key={symbol}>{symbol}</option>
          ))}
        </select>
      </label>
      <label>
        Feed{' '}
        <select value={selection.feed} onChange={(e) => set('feed', e.target.value as Feed)}>
          <option value="sip">SIP (whole market)</option>
          <option value="iex">IEX (free live feed)</option>
        </select>
      </label>
      <label>
        From{' '}
        <input
          type="date"
          required
          min={firstDate}
          max={lastDate}
          value={selection.start}
          onChange={(e) => set('start', e.target.value)}
        />
      </label>
      <label>
        To{' '}
        <input
          type="date"
          required
          min={firstDate}
          max={lastDate}
          value={selection.end}
          onChange={(e) => set('end', e.target.value)}
        />
      </label>
      <label>
        Bar{' '}
        <select value={selection.timeframe} onChange={(e) => set('timeframe', e.target.value as Timeframe)}>
          {TIMEFRAMES.map(([value, label]) => (
            <option key={value} value={value}>
              {label}
            </option>
          ))}
        </select>
      </label>
      <label>
        Session{' '}
        <select value={selection.session} onChange={(e) => set('session', e.target.value as Session)}>
          <option value="all">All hours</option>
          <option value="regular">Regular 09:30–16:00</option>
        </select>
      </label>
      <button type="submit">Load</button>
      <span className={status.isError ? 'status error' : 'status'}>{status.text}</span>
    </form>
  )
}
