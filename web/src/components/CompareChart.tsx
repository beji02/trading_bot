import { useEffect, useRef } from 'react'
import { HistogramSeries, LineSeries, createChart } from 'lightweight-charts'
import type { IChartApi, ISeriesApi } from 'lightweight-charts'
import type { ChartBar } from '../api.ts'
import { COLORS, baseChartOptions, closeData, gapData } from '../chartData.ts'

type Handles = {
  chart: IChartApi
  iexClose: ISeriesApi<'Line'>
  sipClose: ISeriesApi<'Line'>
  gap: ISeriesApi<'Histogram'>
}

export function CompareChart({ iex, sip }: { iex: ChartBar[]; sip: ChartBar[] }) {
  const containerRef = useRef<HTMLDivElement>(null)
  const handlesRef = useRef<Handles | null>(null)

  useEffect(() => {
    if (!containerRef.current) return
    const chart = createChart(containerRef.current, baseChartOptions)
    const iexClose = chart.addSeries(LineSeries, { color: COLORS.iex, lineWidth: 1, title: 'IEX' })
    const sipClose = chart.addSeries(LineSeries, { color: COLORS.sip, lineWidth: 1, title: 'SIP' })
    const gap = chart.addSeries(
      HistogramSeries,
      { title: 'IEX − SIP', priceFormat: { type: 'price', precision: 3, minMove: 0.001 } },
      1,
    )
    chart.panes()[1].setStretchFactor(0.4)
    handlesRef.current = { chart, iexClose, sipClose, gap }
    return () => {
      chart.remove()
      handlesRef.current = null
    }
  }, [])

  useEffect(() => {
    const handles = handlesRef.current
    if (!handles) return
    handles.iexClose.setData(closeData(iex))
    handles.sipClose.setData(closeData(sip))
    handles.gap.setData(gapData(iex, sip))
    handles.chart.timeScale().fitContent()
  }, [iex, sip])

  return <div ref={containerRef} className="chart" />
}
