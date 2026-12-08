import { useEffect, useState } from 'react'
import { LiveChart } from './LiveChart.tsx'
import { StatusBanner } from './StatusBanner.tsx'
import { Watchlist } from './Watchlist.tsx'
import { useLiveSocket } from './useLiveSocket.ts'

export function LiveView() {
  const { state, listen } = useLiveSocket()
  const [selected, setSelected] = useState<string | null>(null)
  const [now, setNow] = useState(() => Date.now())

  useEffect(() => {
    const timer = window.setInterval(() => setNow(Date.now()), 1000)
    return () => window.clearInterval(timer)
  }, [])

  const symbol = state.rows.some((row) => row.symbol === selected) ? selected : (state.rows[0]?.symbol ?? null)

  return (
    <>
      <header>
        <StatusBanner connected={state.connected} health={state.health} snapshot={state.snapshot} />
        <p className="note">
          Times are New York time. Prices from Alpaca’s {state.snapshot?.feed.toUpperCase() ?? 'IEX'} feed. Click a row
          to chart it.
        </p>
      </header>

      <main>
        <section>
          <h2>Watchlist</h2>
          <Watchlist rows={state.rows} now={now} selected={symbol} onSelect={setSelected} />
        </section>

        <section>
          <h2>{symbol ? `${symbol} · today · 1-minute bars` : 'Chart'}</h2>
          {symbol ? (
            <LiveChart key={symbol} symbol={symbol} epoch={state.epoch} listen={listen} />
          ) : (
            <p className="note">No symbol to chart yet.</p>
          )}
        </section>
      </main>
    </>
  )
}
