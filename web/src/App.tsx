import { useEffect, useState } from 'react'
import { HistoryView } from './HistoryView.tsx'
import { LiveView } from './live/LiveView.tsx'

type Tab = 'history' | 'live'

const tabFromHash = (): Tab => (window.location.hash === '#live' ? 'live' : 'history')

export default function App() {
  const [tab, setTab] = useState<Tab>(tabFromHash)

  useEffect(() => {
    const onHashChange = () => setTab(tabFromHash())
    window.addEventListener('hashchange', onHashChange)
    return () => window.removeEventListener('hashchange', onHashChange)
  }, [])

  return (
    <>
      <nav className="tabs">
        <a href="#history" className={tab === 'history' ? 'active' : ''}>
          History
        </a>
        <a href="#live" className={tab === 'live' ? 'active' : ''}>
          Live
        </a>
      </nav>
      {tab === 'history' ? <HistoryView /> : <LiveView />}
    </>
  )
}
