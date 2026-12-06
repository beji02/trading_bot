import { useEffect, useRef } from 'react'
import { LineSeries, createChart } from 'lightweight-charts'
import type { IChartApi, ISeriesApi } from 'lightweight-charts'
import type { DayQuality } from '../api.ts'
import { COLORS, DASHED_LINE, baseChartOptions, qualityData } from '../chartData.ts'

const FULL_DAY_MINUTES = 390

type Handles = {
  chart: IChartApi
  iex: ISeriesApi<'Line'>
  sip: ISeriesApi<'Line'>
}

export function QualityChart({ rows }: { rows: DayQuality[] }) {
  const containerRef = useRef<HTMLDivElement>(null)
  const handlesRef = useRef<Handles | null>(null)

  useEffect(() => {
    if (!containerRef.current) return
    const chart = createChart(containerRef.current, { ...baseChartOptions, timeScale: { timeVisible: false } })
    const countFormat = { type: 'price', precision: 0, minMove: 1 } as const
    const iex = chart.addSeries(LineSeries, {
      color: COLORS.iex,
      title: 'IEX',
      pointMarkersVisible: true,
      priceFormat: countFormat,
    })
    const sip = chart.addSeries(LineSeries, {
      color: COLORS.sip,
      title: 'SIP',
      pointMarkersVisible: true,
      priceFormat: countFormat,
    })
    sip.createPriceLine({
      price: FULL_DAY_MINUTES,
      color: COLORS.reference,
      lineStyle: DASHED_LINE,
      title: 'full day',
    })
    handlesRef.current = { chart, iex, sip }
    return () => {
      chart.remove()
      handlesRef.current = null
    }
  }, [])

  useEffect(() => {
    const handles = handlesRef.current
    if (!handles) return
    handles.iex.setData(qualityData(rows, 'iex'))
    handles.sip.setData(qualityData(rows, 'sip'))
    handles.chart.timeScale().fitContent()
  }, [rows])

  return <div ref={containerRef} className="chart short" />
}
