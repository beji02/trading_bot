import { useEffect, useRef } from 'react'
import { CandlestickSeries, HistogramSeries, createChart } from 'lightweight-charts'
import type { IChartApi, ISeriesApi } from 'lightweight-charts'
import type { ChartBar } from '../api.ts'
import { COLORS, baseChartOptions, candleData, volumeData } from '../chartData.ts'

type Handles = {
  chart: IChartApi
  candles: ISeriesApi<'Candlestick'>
  volume: ISeriesApi<'Histogram'>
}

export function PriceChart({ bars }: { bars: ChartBar[] }) {
  const containerRef = useRef<HTMLDivElement>(null)
  const handlesRef = useRef<Handles | null>(null)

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
    const handles = handlesRef.current
    if (!handles) return
    handles.candles.setData(candleData(bars))
    handles.volume.setData(volumeData(bars))
    handles.chart.timeScale().fitContent()
  }, [bars])

  return <div ref={containerRef} className="chart tall" />
}
