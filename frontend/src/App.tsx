import React, { useEffect, useRef, useState } from 'react';
import { AreaChart, Area, XAxis, YAxis, Tooltip, ResponsiveContainer, BarChart, Bar } from 'recharts';
import { Activity, AlertTriangle, Zap, Radio } from 'lucide-react';

const API = import.meta.env.VITE_API_URL || 'http://localhost:4001';

interface LiveEvent { type: string; category: string; userId: string; ts: number; }
interface AnomalyAlert { user_id: string; event_type: string; count: number; severity: string; detected_at: string; }
interface EventCount { event_type: string; count: string; }

const CATEGORY_COLORS: Record<string, string> = {
  navigation: '#6366f1', interaction: '#22d3ee', conversion: '#4ade80',
  error: '#f87171', search: '#fbbf24', other: '#94a3b8',
};

export default function App() {
  const [events, setEvents]     = useState<LiveEvent[]>([]);
  const [anomalies, setAnomalies] = useState<AnomalyAlert[]>([]);
  const [stats, setStats]       = useState<EventCount[]>([]);
  const [connected, setConnected] = useState(false);
  const [totalCount, setTotalCount] = useState(0);
  const eventSource = useRef<EventSource | null>(null);

  // SSE connection for live events
  useEffect(() => {
    const es = new EventSource(`${API}/stream`);
    eventSource.current = es;

    es.addEventListener('event', (e) => {
      const ev: LiveEvent = JSON.parse(e.data);
      setTotalCount((n) => n + 1);
      setEvents((prev) => [ev, ...prev].slice(0, 50));
    });

    es.addEventListener('anomaly', (e) => {
      const alert: AnomalyAlert = JSON.parse(e.data);
      setAnomalies((prev) => [alert, ...prev].slice(0, 20));
    });

    es.onopen  = () => setConnected(true);
    es.onerror = () => setConnected(false);

    return () => es.close();
  }, []);

  // Poll live stats every 10s
  useEffect(() => {
    const fetchStats = async () => {
      try {
        const r = await fetch(`${API}/analytics/live-stats`);
        if (r.ok) setStats(await r.json());
      } catch {}
    };
    fetchStats();
    const interval = setInterval(fetchStats, 10_000);
    return () => clearInterval(interval);
  }, []);

  // Build sparkline data from recent events
  const sparklineData = React.useMemo(() => {
    const buckets: Record<string, number> = {};
    events.forEach((e) => {
      const bucket = new Date(e.ts).toISOString().slice(11, 16);
      buckets[bucket] = (buckets[bucket] || 0) + 1;
    });
    return Object.entries(buckets).map(([time, count]) => ({ time, count })).slice(-20);
  }, [events]);

  return (
    <div className="min-h-screen bg-[#080c14] text-slate-300 font-mono">
      {/* Header */}
      <header className="border-b border-white/5 px-8 py-4 flex items-center justify-between">
        <div className="flex items-center gap-3">
          <Zap size={18} className="text-cyan-400" />
          <span className="text-white font-semibold tracking-tight">StreamSight</span>
          <span className="text-xs text-slate-600 font-sans">Kafka · Scala · Node.js</span>
        </div>
        <div className="flex items-center gap-2 text-xs">
          <Radio size={12} className={connected ? 'text-green-400' : 'text-red-500'} />
          <span className={connected ? 'text-green-400' : 'text-red-500'}>
            {connected ? 'SSE Connected' : 'Disconnected'}
          </span>
        </div>
      </header>

      <div className="p-8 grid grid-cols-12 gap-6">
        {/* Total counter */}
        <div className="col-span-3 bg-[#0f1520] border border-white/5 rounded-xl p-5">
          <p className="text-xs text-slate-500 uppercase tracking-widest mb-2">Total Events</p>
          <p className="text-4xl font-bold text-cyan-400">{totalCount.toLocaleString()}</p>
          <p className="text-xs text-slate-600 mt-1">this session</p>
        </div>

        {/* Live sparkline */}
        <div className="col-span-9 bg-[#0f1520] border border-white/5 rounded-xl p-5">
          <p className="text-xs text-slate-500 uppercase tracking-widest mb-4">
            <Activity size={12} className="inline mr-1" />Events / minute
          </p>
          <ResponsiveContainer width="100%" height={60}>
            <AreaChart data={sparklineData}>
              <defs>
                <linearGradient id="evtGrad" x1="0" y1="0" x2="0" y2="1">
                  <stop offset="5%" stopColor="#22d3ee" stopOpacity={0.3} />
                  <stop offset="95%" stopColor="#22d3ee" stopOpacity={0} />
                </linearGradient>
              </defs>
              <Area type="monotone" dataKey="count" stroke="#22d3ee" strokeWidth={2} fill="url(#evtGrad)" dot={false} />
              <XAxis dataKey="time" hide />
              <YAxis hide />
            </AreaChart>
          </ResponsiveContainer>
        </div>

        {/* Event type bar chart */}
        <div className="col-span-5 bg-[#0f1520] border border-white/5 rounded-xl p-5">
          <p className="text-xs text-slate-500 uppercase tracking-widest mb-4">Events by Type (5 min)</p>
          {stats.length === 0 ? (
            <div className="h-32 flex items-center justify-center text-slate-600 text-sm">Waiting for data…</div>
          ) : (
            <ResponsiveContainer width="100%" height={140}>
              <BarChart data={stats}>
                <Bar dataKey="count" fill="#6366f1" radius={[4, 4, 0, 0]} />
                <XAxis dataKey="event_type" tick={{ fontSize: 10, fill: '#64748b' }} />
                <YAxis tick={{ fontSize: 10, fill: '#64748b' }} />
                <Tooltip
                  contentStyle={{ background: '#0f1520', border: '1px solid rgba(255,255,255,0.1)', borderRadius: 8 }}
                  labelStyle={{ color: '#e2e8f0' }}
                />
              </BarChart>
            </ResponsiveContainer>
          )}
        </div>

        {/* Anomaly alerts */}
        <div className="col-span-7 bg-[#0f1520] border border-white/5 rounded-xl p-5">
          <p className="text-xs text-slate-500 uppercase tracking-widest mb-4">
            <AlertTriangle size={12} className="inline mr-1 text-yellow-500" />Anomaly Alerts
          </p>
          <div className="space-y-2 max-h-40 overflow-y-auto">
            {anomalies.length === 0 ? (
              <p className="text-slate-600 text-sm py-4 text-center">No anomalies detected</p>
            ) : anomalies.map((a, i) => (
              <div key={i} className={`flex items-center justify-between rounded-lg px-3 py-2 text-xs ${
                a.severity === 'critical' ? 'bg-red-500/10 border border-red-500/30' : 'bg-yellow-500/10 border border-yellow-500/20'
              }`}>
                <span className={a.severity === 'critical' ? 'text-red-400' : 'text-yellow-400'}>
                  {a.severity.toUpperCase()}
                </span>
                <span className="text-slate-300">{a.event_type}</span>
                <span className="text-slate-500">{a.count} events</span>
                <span className="text-slate-600">{a.user_id.slice(0, 8)}…</span>
              </div>
            ))}
          </div>
        </div>

        {/* Live event feed */}
        <div className="col-span-12 bg-[#0f1520] border border-white/5 rounded-xl p-5">
          <p className="text-xs text-slate-500 uppercase tracking-widest mb-4">Live Event Feed</p>
          <div className="space-y-1 max-h-48 overflow-y-auto">
            {events.length === 0 ? (
              <p className="text-slate-600 text-sm py-4 text-center">Waiting for events… Send a POST /events to see them here.</p>
            ) : events.map((e, i) => (
              <div key={i} className="flex items-center gap-4 text-xs py-1 border-b border-white/3">
                <span
                  className="w-2 h-2 rounded-full shrink-0"
                  style={{ background: CATEGORY_COLORS[e.category] ?? '#94a3b8' }}
                />
                <span className="text-slate-400 w-24 shrink-0">{e.type}</span>
                <span className="text-slate-600 w-20 shrink-0">{e.category}</span>
                <span className="text-slate-700">{e.userId.slice(0, 12)}</span>
                <span className="text-slate-700 ml-auto">{new Date(e.ts).toLocaleTimeString()}</span>
              </div>
            ))}
          </div>
        </div>
      </div>
    </div>
  );
}
