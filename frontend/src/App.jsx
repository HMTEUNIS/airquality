import { useState, useEffect } from 'react'
import { supabase } from './lib/supabase'
import Dashboard from './components/Dashboard'
import PropertyList from './components/PropertyList'
import './App.css'

function App() {
  const [zipCodes, setZipCodes] = useState([])
  const [properties, setProperties] = useState([])
  const [loading, setLoading] = useState(true)
  const [activeTab, setActiveTab] = useState('dashboard')

  useEffect(() => {
    fetchData()
  }, [])

  async function fetchData() {
    setLoading(true)
    try {
      // Fetch zip codes with AQI scores
      const { data: zipData, error: zipError } = await supabase
        .from('zip_codes')
        .select('*')
        .not('aqi_score', 'is', null)
        .order('aqi_score', { ascending: false })

      if (zipError) throw zipError
      setZipCodes(zipData || [])

      // Fetch properties with their zip code AQI
      const { data: propData, error: propError } = await supabase
        .from('properties')
        .select(`
          *,
          zip_codes (
            aqi_score,
            aqi_10day_avg,
            score_label
          )
        `)
        .limit(100)

      if (propError) throw propError
      setProperties(propData || [])
    } catch (error) {
      console.error('Error fetching data:', error.message)
    } finally {
      setLoading(false)
    }
  }

  if (loading) {
    return (
      <div className="loading-container">
        <div className="spinner"></div>
        <p>Loading LA Air Quality & Property Data...</p>
      </div>
    )
  }

  return (
    <div className="app">
      <header className="app-header">
        <h1>🌤️ Los Angeles Air Quality & Real Estate</h1>
        <p>Real-time air quality data for Greater LA properties</p>
      </header>

      <nav className="tab-nav">
        <button 
          className={activeTab === 'dashboard' ? 'active' : ''}
          onClick={() => setActiveTab('dashboard')}
        >
          📊 Dashboard
        </button>
        <button 
          className={activeTab === 'properties' ? 'active' : ''}
          onClick={() => setActiveTab('properties')}
        >
          🏠 Properties
        </button>
      </nav>

      <main className="app-main">
        {activeTab === 'dashboard' && (
          <Dashboard zipCodes={zipCodes} properties={properties} />
        )}
        {activeTab === 'properties' && (
          <PropertyList properties={properties} />
        )}
      </main>

      <footer className="app-footer">
        <p>Data refreshed daily | Powered by AirNow API & RentCast API</p>
      </footer>
    </div>
  )
}

export default App
