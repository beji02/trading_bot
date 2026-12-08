import { useEffect, useRef, useState } from 'react'
import { CandlestickSeries, HistogramSeries, createChart } from 'lightweight-charts'
import type { IChartApi, ISeriesApi } from 'lightweight-charts'
import type { ChartBar } from '../api.ts'
import { COLORS, baseChartOptions, candleData, volumeData } from '../chartData.ts'
import { fetchTodayBars } from './liveApi.ts'
import type { Trades } from './liveTypes.ts'
import type { Listener } from './useLiveSocket.ts'

type Props = {
  symbol: string
  /** Reload today's bars when this changes (reconnects, gateway restarts). */
  epoch: number
  listen: (listener: Listener) => () => void
}

type Handles = {
  chart: IChartApi
  candles: ISeriesApi<'Candlestick'>
  volume: ISeriesApi<'Histogram'>
}

/** A 1-minute candle; `forming` ones are built in the browser from trades until the real bar arrives. */
type Candle = ChartBar & { forming: boolean }

const REGULAR_OPEN_MIN = 9 * 60 + 30
const REGULAR_CLOSE_MIN = 16 * 60

/** Chart times are New York wall-clock seconds, so the time of day is the remainder of a day. */
function isExtended(time: number): boolean {
  const minute = Math.floor((time % 86_400) / 60)
  return minute < REGULAR_OPEN_MIN || minute >= REGULAR_CLOSE_MIN
}

function addTrades(existing: Candle | undefined, trades: Trades): Candle | null {
  if (existing && !existing.forming) return null
  if (!existing) {
    return {
      time: trades.time,
      open: trades.first,
      high: trades.high,
      low: trades.low,
      close: trades.last,
      volume: trades.volume,
      trade_count: 0,
      vwap: trades.last,
      extended: isExtended(trades.time),
      forming: true,
    }
  }
  return {
    ...existing,
    high: Math.max(existing.high, trades.high),
    low: Math.min(existing.low, trades.low),
    close: trades.last,
    volume: existing.volume + trades.volume,
  }
}

export function LiveChart({ symbol, epoch, listen }: Props) {
  const containerRef = useRef<HTMLDivElement>(null)
  const handlesRef = useRef<Handles | null>(null)
  const [reloads, setReloads] = useState(0)
  const [note, setNote] = useState('Loading today’s bars…')

  useEffect(() => {
    if (!containerRef.current) return
    const chart = createChart(containerRef.current, baseChartOptions)
    const candles = chart.addSeries(CandlestickSeries, {
      upColor: COLORS.up,
      downColor: COLORS.down,
      wickUpColor: COLORS.up,
      wickDownColor: COLORS.down,
      borderVisible: false,
    })
    const volume = chart.addSeries(HistogramSeries, { priceFormat: { type: 'volume' } }, 1)
    chart.panes()[1].setStretchFactor(0.3)
    handlesRef.current = { chart, candles, volume }
    return () => {
      chart.remove()
      handlesRef.current = null
    }
  }, [])

  useEffect(() => {
    const candles = new Map<number, Candle>()
    let lastTime = -Infinity
    let cancelled = false

    const redraw = () => {
      const handles = handlesRef.current
      if (!handles) return
      const rows = [...candles.values()].sort((a, b) => a.time - b.time)
      handles.candles.setData(candleData(rows))
      handles.volume.setData(volumeData(rows))
    }

    const upsert = (candle: Candle) => {
      candles.set(candle.time, candle)
      const handles = handlesRef.current
      if (!handles) return
      if (candle.time >= lastTime) {
        lastTime = candle.time
        handles.candles.update(candleData([candle])[0])
        handles.volume.update(volumeData([candle])[0])
      } else {
        redraw()
      }
    }

    redraw()
    const stopListening = listen((message) => {
      if (message.type === 'bar' && message.symbol === symbol) {
        upsert({ ...message.bar, forming: false })
      } else if (message.type === 'ticks') {
        for (const trades of message.trades) {
          if (trades.symbol !== symbol) continue
          const candle = addTrades(candles.get(trades.time), trades)
          if (candle) upsert(candle)
        }
      } else if (message.type === 'gap' && message.stream === 'bars') {
        setReloads((count) => count + 1)
      }
    })

    fetchTodayBars(symbol)
      .then((bars) => {
        if (cancelled) return
        for (const bar of bars) {
          const current = candles.get(bar.time)
          if (!current || current.forming) candles.set(bar.time, { ...bar, forming: false })
        }
        lastTime = Math.max(lastTime, ...candles.keys())
        redraw()
        handlesRef.current?.chart.timeScale().fitContent()
        setNote(`${bars.length} bars so far today; the last candle moves with each trade`)
      })
      .catch((error: Error) => {
        if (!cancelled) setNote(`Could not load today’s bars: ${error.message}`)
      })

    return () => {
      cancelled = true
      stopListening()
    }
  }, [symbol, epoch, reloads, listen])

  return (
    <>
      <p className="note">{note}</p>
      <div ref={containerRef} className="chart tall" />
    </>
  )
}
