import { useEffect, useRef, useState } from 'react'
import { datesFor, fetchBars, fetchCatalog, fetchQuality, symbolsIn } from './api.ts'
import type { Catalog, ChartBar, DayQuality } from './api.ts'
import { CompareChart } from './components/CompareChart.tsx'
import { Controls } from './components/Controls.tsx'
import type { Selection } from './components/Controls.tsx'
import { PriceChart } from './components/PriceChart.tsx'
import { QualityChart } from './components/QualityChart.tsx'

type Loaded = {
  selection: Selection
  iex: ChartBar[]
  sip: ChartBar[]
  quality: DayQuality[]
}

const DEFAULT_DAYS_SHOWN = 5

function selectionFor(catalog: Catalog, symbol: string, previous?: Selection): Selection {
  const dates = datesFor(catalog, symbol)
  return {
    feed: 'sip',
    timeframe: '5Min',
    session: 'all',
    ...previous,
    symbol,
    start: dates[Math.max(0, dates.length - DEFAULT_DAYS_SHOWN)] ?? '',
    end: dates[dates.length - 1] ?? '',
  }
}

export function HistoryView() {
  const [catalog, setCatalog] = useState<Catalog>({})
  const [selection, setSelection] = useState<Selection | null>(null)
  const [loaded, setLoaded] = useState<Loaded | null>(null)
  const [status, setStatus] = useState({ text: 'Loading catalog…', isError: false })
  const latestRequest = useRef(0)

  async function load(next: Selection) {
    const request = ++latestRequest.current
    setStatus({ text: 'Loading…', isError: false })
    try {
      const range = { symbol: next.symbol, start: next.start, end: next.end }
      const barQuery = { ...range, timeframe: next.timeframe, session: next.session }
      const [iex, sip, quality] = await Promise.all([
        fetchBars({ ...barQuery, feed: 'iex' }),
        fetchBars({ ...barQuery, feed: 'sip' }),
        fetchQuality(range),
      ])
      if (request !== latestRequest.current) return
      setLoaded({ selection: next, iex, sip, quality })
      const shown = next.feed === 'iex' ? iex : sip
      setStatus({ text: `${shown.length} bars (IEX ${iex.length}, SIP ${sip.length})`, isError: false })
    } catch (error) {
      if (request !== latestRequest.current) return
      setStatus({ text: String(error instanceof Error ? error.message : error), isError: true })
    }
  }

  useEffect(() => {
    fetchCatalog()
      .then((result) => {
        setCatalog(result)
        const symbols = symbolsIn(result)
        if (symbols.length === 0) {
          setStatus({ text: 'No data found. Run the downloader first.', isError: true })
          return
        }
        const initial = selectionFor(result, symbols[0])
        setSelection(initial)
        void load(initial)
      })
      .catch((error: Error) => setStatus({ text: `Could not load the data catalog: ${error.message}`, isError: true }))
  }, [])

  const symbols = symbolsIn(catalog)
  const shown = loaded ? (loaded.selection.feed === 'iex' ? loaded.iex : loaded.sip) : []

  return (
    <>
      <header>
        {selection && (
          <Controls
            symbols={symbols}
            dates={datesFor(catalog, selection.symbol)}
            selection={selection}
            status={status}
            onChange={setSelection}
            onSymbolChange={(symbol) => setSelection(selectionFor(catalog, symbol, selection))}
            onLoad={() => void load(selection)}
          />
        )}
        {!selection && <p className={status.isError ? 'status error' : 'status'}>{status.text}</p>}
        <p className="note">Times are New York time. Faded candles are pre-market or after-hours.</p>
      </header>

      <main>
        <section>
          <h2>
            {loaded
              ? `${loaded.selection.symbol} · ${loaded.selection.feed.toUpperCase()} · ${loaded.selection.timeframe} bars`
              : 'Price and volume'}
          </h2>
          <PriceChart bars={shown} />
        </section>

        <section>
          <h2>IEX vs SIP close</h2>
          <p className="note">Top: closing price on each feed. Bottom: IEX minus SIP, for minutes where both have a bar.</p>
          <CompareChart iex={loaded?.iex ?? []} sip={loaded?.sip ?? []} />
        </section>

        <section>
          <h2>Data quality: regular-hours bars per day</h2>
          <p className="note">
            390 means every minute from 09:30 to 16:00 has a bar. On half days (market closes at 13:00, e.g. the day
            after Thanksgiving) the count also includes after-hours bars from 13:00 to 16:00, because the trading
            calendar isn't loaded yet.
          </p>
          <QualityChart rows={loaded?.quality ?? []} />
        </section>
      </main>
    </>
  )
}
