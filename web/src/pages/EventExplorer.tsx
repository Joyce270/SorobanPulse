import { useState, useMemo, useEffect, useCallback } from 'react'
import { useSearchParams } from 'react-router-dom'

interface Event {
  id: string
  contract_id: string
  event_type: string
  ledger: number
  timestamp: string
  topics: string[]
  data: string
}

type SortKey = keyof Event
type SortOrder = 'asc' | 'desc'

function EventExplorer() {
  const [searchParams, setSearchParams] = useSearchParams()
  const [events, setEvents] = useState<Event[]>([])
  const [loading, setLoading] = useState(false)
  const [error, setError] = useState<string | null>(null)
  const [sortKey, setSortKey] = useState<SortKey>('ledger')
  const [sortOrder, setSortOrder] = useState<SortOrder>('desc')
  const [selectedRow, setSelectedRow] = useState(0)

  const contractId = searchParams.get('contract_id') || ''
  const eventType = searchParams.get('event_type') || ''
  const fromLedger = searchParams.get('from_ledger') || ''
  const toLedger = searchParams.get('to_ledger') || ''
  const topic0 = searchParams.get('topic_0') || ''
  const topic1 = searchParams.get('topic_1') || ''
  const topic2 = searchParams.get('topic_2') || ''
  const topic3 = searchParams.get('topic_3') || ''

  const setFilter = (key: string, value: string) => {
    const params = new URLSearchParams(searchParams)
    if (value) {
      params.set(key, value)
    } else {
      params.delete(key)
    }
    setSearchParams(params)
  }

  useEffect(() => {
    const fetchEvents = async () => {
      setLoading(true)
      setError(null)

      try {
        const params = new URLSearchParams()
        if (contractId) params.set('contract_id', contractId)
        if (eventType) params.set('event_type', eventType)
        if (fromLedger) params.set('from_ledger', fromLedger)
        if (toLedger) params.set('to_ledger', toLedger)
        if (topic0) params.set('topic_0', topic0)
        if (topic1) params.set('topic_1', topic1)
        if (topic2) params.set('topic_2', topic2)
        if (topic3) params.set('topic_3', topic3)

        const url = `/v1/events?${params.toString()}`
        const response = await fetch(url)

        if (!response.ok) {
          throw new Error(`HTTP ${response.status}: ${response.statusText}`)
        }

        const data = await response.json()
        setEvents(data.events || [])
      } catch (err) {
        setError(err instanceof Error ? err.message : 'Failed to fetch events')
      } finally {
        setLoading(false)
      }
    }

    fetchEvents()
  }, [contractId, eventType, fromLedger, toLedger, topic0, topic1, topic2, topic3])

  const sortedEvents = useMemo(() => {
    const sorted = [...events]
    sorted.sort((a, b) => {
      const aVal = a[sortKey]
      const bVal = b[sortKey]

      if (typeof aVal === 'number' && typeof bVal === 'number') {
        return sortOrder === 'asc' ? aVal - bVal : bVal - aVal
      }

      const aStr = String(aVal)
      const bStr = String(bVal)
      return sortOrder === 'asc' ? aStr.localeCompare(bStr) : bStr.localeCompare(aStr)
    })
    return sorted
  }, [events, sortKey, sortOrder])

  const handleSort = (key: SortKey) => {
    if (sortKey === key) {
      setSortOrder(sortOrder === 'asc' ? 'desc' : 'asc')
    } else {
      setSortKey(key)
      setSortOrder('asc')
    }
  }

  const copyToClipboard = (text: string) => {
    navigator.clipboard.writeText(text)
  }

  const handleKeyDown = useCallback(
    (e: React.KeyboardEvent) => {
      if (e.key === 'ArrowDown') {
        e.preventDefault()
        setSelectedRow((prev) => Math.min(prev + 1, sortedEvents.length - 1))
      } else if (e.key === 'ArrowUp') {
        e.preventDefault()
        setSelectedRow((prev) => Math.max(prev - 1, 0))
      } else if (e.key === 'Enter' && sortedEvents[selectedRow]) {
        console.log('Selected event:', sortedEvents[selectedRow])
      }
    },
    [sortedEvents, selectedRow]
  )

  return (
    <div className="ds-page">
      <h1>Event Explorer</h1>

      <div className="filters ds-my-4">
        <input
          type="text"
          placeholder="Contract ID"
          value={contractId}
          onChange={(e) => setFilter('contract_id', e.target.value)}
        />
        <input
          type="text"
          placeholder="Event Type"
          value={eventType}
          onChange={(e) => setFilter('event_type', e.target.value)}
        />
        <input
          type="number"
          placeholder="From Ledger"
          value={fromLedger}
          onChange={(e) => setFilter('from_ledger', e.target.value)}
        />
        <input
          type="number"
          placeholder="To Ledger"
          value={toLedger}
          onChange={(e) => setFilter('to_ledger', e.target.value)}
        />
        <input
          type="text"
          placeholder="Topic 0 (e.g. transfer)"
          aria-label="Filter by topic 0"
          value={topic0}
          onChange={(e) => setFilter('topic_0', e.target.value)}
        />
        <input
          type="text"
          placeholder="Topic 1"
          aria-label="Filter by topic 1"
          value={topic1}
          onChange={(e) => setFilter('topic_1', e.target.value)}
        />
        <input
          type="text"
          placeholder="Topic 2"
          aria-label="Filter by topic 2"
          value={topic2}
          onChange={(e) => setFilter('topic_2', e.target.value)}
        />
        <input
          type="text"
          placeholder="Topic 3"
          aria-label="Filter by topic 3"
          value={topic3}
          onChange={(e) => setFilter('topic_3', e.target.value)}
        />
      </div>

      {loading && <p>Loading...</p>}
      {error && <p className="ds-text-danger">Error: {error}</p>}
      {!loading && !error && events.length === 0 && <p>No events found</p>}

      {sortedEvents.length > 0 && (
        <div onKeyDown={handleKeyDown} tabIndex={0} className="table-wrapper">
          <table>
            <thead>
              <tr>
                <th onClick={() => handleSort('id')}>
                  ID {sortKey === 'id' && (sortOrder === 'asc' ? '↑' : '↓')}
                </th>
                <th onClick={() => handleSort('contract_id')}>
                  Contract ID {sortKey === 'contract_id' && (sortOrder === 'asc' ? '↑' : '↓')}
                </th>
                <th onClick={() => handleSort('event_type')}>
                  Type {sortKey === 'event_type' && (sortOrder === 'asc' ? '↑' : '↓')}
                </th>
                <th onClick={() => handleSort('ledger')}>
                  Ledger {sortKey === 'ledger' && (sortOrder === 'asc' ? '↑' : '↓')}
                </th>
                <th onClick={() => handleSort('timestamp')}>
                  Timestamp {sortKey === 'timestamp' && (sortOrder === 'asc' ? '↑' : '↓')}
                </th>
                <th>Actions</th>
              </tr>
            </thead>
            <tbody>
              {sortedEvents.map((event, idx) => (
                <tr
                  key={event.id}
                  className={idx === selectedRow ? 'ds-row-selected' : undefined}
                >
                  <td>{event.id.substring(0, 8)}...</td>
                  <td>{event.contract_id.substring(0, 12)}...</td>
                  <td>{event.event_type}</td>
                  <td>{event.ledger}</td>
                  <td>{new Date(event.timestamp).toLocaleString()}</td>
                  <td>
                    <button className="copy-btn" onClick={() => copyToClipboard(event.id)}>
                      Copy ID
                    </button>
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}
    </div>
  )
}

export default EventExplorer
