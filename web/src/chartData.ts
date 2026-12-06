import type {
  CandlestickData,
  ChartOptions,
  DeepPartial,
  HistogramData,
  LineData,
  Time,
  UTCTimestamp,
} from 'lightweight-charts'
import type { ChartBar, DayQuality, Feed } from './api.ts'

export const COLORS = {
  up: '#26a69a',
  down: '#ef5350',
  upFaded: '#a8dcd6',
  downFaded: '#f6b9b8',
  volumeUp: 'rgba(38, 166, 154, 0.5)',
  volumeDown: 'rgba(239, 83, 80, 0.5)',
  iex: '#2962ff',
  sip: '#ff6d00',
  reference: '#999',
}

export const DASHED_LINE = 2

export const baseChartOptions: DeepPartial<ChartOptions> = {
  autoSize: true,
  layout: { background: { color: '#ffffff' }, textColor: '#333' },
  grid: { vertLines: { color: '#f0f0f0' }, horzLines: { color: '#f0f0f0' } },
  timeScale: { timeVisible: true, secondsVisible: false },
}

const asTime = (seconds: number) => seconds as UTCTimestamp

export function candleData(bars: ChartBar[]): CandlestickData<Time>[] {
  return bars.map((bar) => {
    const point: CandlestickData<Time> = {
      time: asTime(bar.time),
      open: bar.open,
      high: bar.high,
      low: bar.low,
      close: bar.close,
    }
    if (bar.extended) {
      const color = bar.close >= bar.open ? COLORS.upFaded : COLORS.downFaded
      point.color = color
      point.wickColor = color
    }
    return point
  })
}

export function volumeData(bars: ChartBar[]): HistogramData<Time>[] {
  return bars.map((bar) => ({
    time: asTime(bar.time),
    value: bar.volume,
    color: bar.close >= bar.open ? COLORS.volumeUp : COLORS.volumeDown,
  }))
}

export function closeData(bars: ChartBar[]): LineData<Time>[] {
  return bars.map((bar) => ({ time: asTime(bar.time), value: bar.close }))
}

export function gapData(iexBars: ChartBar[], sipBars: ChartBar[]): HistogramData<Time>[] {
  const sipCloseByTime = new Map(sipBars.map((bar) => [bar.time, bar.close]))
  return iexBars.flatMap((bar) => {
    const sipClose = sipCloseByTime.get(bar.time)
    if (sipClose === undefined) return []
    const gap = bar.close - sipClose
    return [{ time: asTime(bar.time), value: Number(gap.toFixed(4)), color: gap >= 0 ? COLORS.up : COLORS.down }]
  })
}

export function qualityData(rows: DayQuality[], feed: Feed): LineData<Time>[] {
  return rows
    .filter((row) => row.feed === feed)
    .map((row) => ({ time: row.date, value: row.regular_bars }))
}
