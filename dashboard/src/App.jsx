import React, { useEffect, useState } from 'react';
import axios from 'axios';
import {
  Chart as ChartJS,
  CategoryScale,
  LinearScale,
  PointElement,
  LineElement,
  Title,
  Tooltip,
  Legend,
  Filler
} from 'chart.js';
import { Line } from 'react-chartjs-2';

ChartJS.register(
  CategoryScale,
  LinearScale,
  PointElement,
  LineElement,
  Title,
  Tooltip,
  Legend,
  Filler
);

function App() {
  const [logs, setLogs] = useState([]);
  const [health, setHealth] = useState({});

  useEffect(() => {
    const fetchData = async () => {
      try {
        const hRes = await axios.get('http://localhost:8000/health');
        setHealth(hRes.data);
        const lRes = await axios.get('http://localhost:8000/logs?limit=30');
        setLogs(lRes.data.reverse());
      } catch (err) {
        setHealth({ status: 'offline' });
        console.error("Error fetching data:", err);
      }
    };
    fetchData();
    const interval = setInterval(fetchData, 5000);
    return () => clearInterval(interval);
  }, []);

  const chartOptions = {
    responsive: true,
    maintainAspectRatio: false,
    animation: { duration: 800, easing: 'easeOutQuart' },
    scales: {
      x: { 
        grid: { color: 'rgba(255, 255, 255, 0.05)', drawBorder: false },
        ticks: { color: 'rgba(255, 255, 255, 0.5)', maxRotation: 0, autoSkip: true, maxTicksLimit: 8 }
      },
      y: { 
        grid: { color: 'rgba(255, 255, 255, 0.05)', drawBorder: false },
        ticks: { color: 'rgba(255, 255, 255, 0.5)', padding: 10 }
      }
    },
    plugins: {
      legend: { display: true, position: 'top', labels: { color: '#fff', usePointStyle: true, boxWidth: 8 } },
      tooltip: {
        backgroundColor: 'rgba(10, 10, 15, 0.9)',
        titleColor: '#fff',
        bodyColor: '#a0a0b0',
        borderColor: 'rgba(255, 255, 255, 0.1)',
        borderWidth: 1,
        padding: 12,
        cornerRadius: 8,
        displayColors: false,
        callbacks: { label: (ctx) => `Latency: ${ctx.raw}ms` }
      }
    },
    interaction: { mode: 'index', intersect: false }
  };

  // Dynamically extract unique APIs from logs
  const uniqueApis = [...new Set(logs.map(l => l.api))];
  const colorPalette = ['#00d2ff', '#ff1744', '#00e676', '#ffb300', '#d500f9', '#ff9100', '#00e5ff', '#f50057'];

  const createGradient = (ctx, colorStart, colorEnd) => {
    if (!ctx) return colorStart;
    const gradient = ctx.createLinearGradient(0, 0, 0, 400);
    gradient.addColorStop(0, colorStart);
    gradient.addColorStop(1, colorEnd);
    return gradient;
  };

  const dynamicDatasets = uniqueApis.map((apiName, idx) => {
    const isFirst = idx === 0;
    const color = colorPalette[idx % colorPalette.length];
    
    return {
      label: `${apiName.toUpperCase()} Latency`,
      data: logs.map(l => l.api === apiName ? l.response_time : null),
      borderColor: color,
      backgroundColor: isFirst ? (context) => {
        const ctx = context.chart.ctx;
        return createGradient(ctx, 'rgba(0, 210, 255, 0.4)', 'rgba(0, 210, 255, 0.0)');
      } : 'transparent',
      borderWidth: isFirst ? 3 : 2,
      borderDash: (idx % 2 !== 0) ? [5, 5] : [], // Every other line is dashed for visibility
      pointBackgroundColor: color,
      pointBorderColor: '#fff',
      pointHoverRadius: 8,
      pointRadius: isFirst ? 4 : 3,
      fill: isFirst,
      spanGaps: true,
      tension: 0.4
    };
  });

  const chartData = {
    labels: logs.map(l => new Date(l.timestamp).toLocaleTimeString([], { hour12: false, hour: '2-digit', minute:'2-digit', second:'2-digit' })),
    datasets: dynamicDatasets
  };

  const anomalies = logs.filter(l => l.anomaly === -1).sort((a,b)=>b.timestamp - a.timestamp).slice(0, 10);

  const [newApiUrl, setNewApiUrl] = useState('');
  const [newApiName, setNewApiName] = useState('');
  const [addStatus, setAddStatus] = useState(null);

  const handleAddApi = async (e) => {
    e.preventDefault();
    setAddStatus('Loading...');
    try {
      const res = await axios.post('http://localhost:8000/targets', { url: newApiUrl, name: newApiName });
      if (res.data.status === 'success') {
        setAddStatus('Success! Monitoring will begin on the next cycle.');
        setNewApiUrl('');
        setNewApiName('');
        setTimeout(() => setAddStatus(null), 3000);
      } else {
        setAddStatus(res.data.message);
      }
    } catch(err) {
      setAddStatus('Failed to add API');
    }
  };

  return (
    <div className="container">
      <header className="header">
        <h1>API MONITOR</h1>
        <div className="status-badge">
          <div className="status-item">
             <span className="status-dot" style={{ color: health.status === 'up' ? 'var(--success)' : 'var(--danger)', backgroundColor: health.status === 'up' ? 'var(--success)' : 'var(--danger)' }}></span>
             {health.status === 'up' ? 'Monitoring' : health.status === 'degraded' ? 'Waiting for telemetry' : 'Disconnected'}
          </div>
          <div className="status-item">
             <span className="status-dot" style={{ color: health.model_trained ? 'var(--success)' : 'var(--warning)', backgroundColor: health.model_trained ? 'var(--success)' : 'var(--warning)' }}></span>
             Model: {health.model_trained ? `${health.trained_targets}/${health.tracked_targets} targets trained` : 'Waiting for samples'}
          </div>
        </div>
      </header>

      <div className="api-config-panel card" style={{ marginBottom: '2rem' }}>
        <h2><svg width="24" height="24" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2" strokeLinecap="round" strokeLinejoin="round"><path d="M12 5v14M5 12h14"/></svg> Add Custom API Target</h2>
        <form onSubmit={handleAddApi} className="api-form">
          <input type="url" placeholder="https://api.example.com/data" value={newApiUrl} onChange={e => setNewApiUrl(e.target.value)} required className="api-input" />
          <input type="text" placeholder="Short Name (e.g. example)" value={newApiName} onChange={e => setNewApiName(e.target.value)} required className="api-input" />
          <button type="submit" className="api-btn">Start Monitoring</button>
        </form>
        {addStatus && <p className={`status-msg ${addStatus.includes('Error') || addStatus.includes('Failed') ? 'error' : 'success'}`}>{addStatus}</p>}
      </div>

      <div className="dashboard-grid">
        <div className="card chart-card">
          <h2>
            <svg width="24" height="24" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2" strokeLinecap="round" strokeLinejoin="round"><path d="M3 3v18h18"/><path d="M18 17V9"/><path d="M13 17V5"/><path d="M8 17v-3"/></svg>
            Latency Telemetry
          </h2>
          <Line data={chartData} options={chartOptions} />
        </div>

        <div className="card alerts-card">
          <h2>
            <svg width="24" height="24" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2" strokeLinecap="round" strokeLinejoin="round"><path d="M10.29 3.86L1.82 18a2 2 0 0 0 1.71 3h16.94a2 2 0 0 0 1.71-3L13.71 3.86a2 2 0 0 0-3.42 0z"/><line x1="12" y1="9" x2="12" y2="13"/><line x1="12" y1="17" x2="12.01" y2="17"/></svg>
            API alerts {anomalies.length > 0 && <span className="alert-count">{anomalies.length}</span>}
          </h2>
          {anomalies.length === 0 ? (
            <p style={{ color: 'var(--text-secondary)' }}>{health.status === 'up' ? 'No alerts in the latest samples.' : 'Waiting for fresh measurements.'}</p>
          ) : (
            <ul className="anomaly-list">
              {anomalies.map((a, i) => (
                <li key={i} className="anomaly-item">
                  <span className="anomaly-api">{a.api.toUpperCase()}</span>
                  <div className="anomaly-details">
                    <span>Latency: {a.response_time}ms</span> | <span>{a.status === -1 ? 'Timeout' : a.status === 0 ? 'Transport error' : 'HTTP ' + a.status}{a.reason === 'latency' ? ' · Unusual latency' : ''}</span>
                  </div>
                  <span className="anomaly-time">{new Date(a.timestamp).toLocaleTimeString()}</span>
                </li>
              ))}
            </ul>
          )}
        </div>
      </div>
    </div>
  );
}

export default App;
