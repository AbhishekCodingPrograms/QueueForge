import React, { useEffect, useState } from 'react';
import { Activity, Server, Layers, AlertTriangle, CheckCircle2, Plus, RefreshCw } from 'lucide-react';

const API_BASE = 'http://localhost:8080';

export default function App() {
  const [overview, setOverview] = useState({
    nodeId: 'broker-1',
    role: 'LEADER',
    term: 1,
    totalProduced: 0,
    totalConsumed: 0,
    totalAcked: 0,
    totalNacked: 0,
    totalDlq: 0,
    activeConnections: 0,
    topicCount: 0,
    topics: {},
    consumerLag: {},
  });
  const [topics, setTopics] = useState([]);
  const [newTopic, setNewTopic] = useState('');
  const [partitions, setPartitions] = useState(3);
  const [connected, setConnected] = useState(false);

  const fetchMetrics = async () => {
    try {
      const [ovRes, tpRes] = await Promise.all([
        fetch(`${API_BASE}/api/overview`),
        fetch(`${API_BASE}/api/topics`),
      ]);
      if (ovRes.ok && tpRes.ok) {
        setOverview(await ovRes.json());
        setTopics(await tpRes.json());
        setConnected(true);
      }
    } catch {
      setConnected(false);
    }
  };

  useEffect(() => {
    fetchMetrics();
    const timer = setInterval(fetchMetrics, 2000);
    return () => clearInterval(timer);
  }, []);

  const handleCreateTopic = async (e) => {
    e.preventDefault();
    if (!newTopic.trim()) return;
    await fetch(`${API_BASE}/api/topics?name=${encodeURIComponent(newTopic)}&partitions=${partitions}`, {
      method: 'POST',
    });
    setNewTopic('');
    fetchMetrics();
  };

  const cards = [
    { label: 'Total Produced', value: overview.totalProduced, icon: Activity, color: 'text-cyan-400' },
    { label: 'Total Consumed', value: overview.totalConsumed, icon: Layers, color: 'text-indigo-400' },
    { label: 'ACKed Messages', value: overview.totalAcked, icon: CheckCircle2, color: 'text-emerald-400' },
    { label: 'DLQ / Failed', value: overview.totalDlq, icon: AlertTriangle, color: 'text-rose-400' },
  ];

  return (
    <div className="min-h-screen bg-slate-950 text-slate-100 p-6">
      <div className="max-w-7xl mx-auto space-y-6">
        <header className="flex flex-wrap items-center justify-between gap-4 border-b border-slate-800 pb-4">
          <div>
            <h1 className="text-2xl font-bold tracking-tight text-white">
              QueueForge <span className="text-cyan-400">Control Center</span>
            </h1>
            <p className="text-sm text-slate-400">
              C++20 Distributed Message Broker &amp; Event Streaming Platform
            </p>
          </div>
          <div className="flex items-center gap-3">
            <span className={`inline-flex items-center gap-2 px-3 py-1 rounded-full text-xs font-medium ${
              connected ? 'bg-emerald-950 text-emerald-300 border border-emerald-700' : 'bg-amber-950 text-amber-300 border border-amber-700'
            }`}>
              <Server className="w-3.5 h-3.5" />
              {connected ? `${overview.nodeId} (${overview.role} · Term ${overview.term})` : 'Broker Offline (Start queueforge_broker)'}
            </span>
            <button onClick={fetchMetrics} className="p-2 rounded-lg bg-slate-800 hover:bg-slate-700">
              <RefreshCw className="w-4 h-4" />
            </button>
          </div>
        </header>

        <section className="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-4 gap-4">
          {cards.map((c) => (
            <div key={c.label} className="bg-slate-900 border border-slate-800 rounded-xl p-5">
              <div className="flex items-center justify-between">
                <span className="text-xs uppercase tracking-wider text-slate-400">{c.label}</span>
                <c.icon className={`w-5 h-5 ${c.color}`} />
              </div>
              <div className="mt-3 text-3xl font-bold text-white">{c.value}</div>
            </div>
          ))}
        </section>

        <section className="grid grid-cols-1 lg:grid-cols-3 gap-6">
          <div className="lg:col-span-2 bg-slate-900 border border-slate-800 rounded-xl p-5">
            <h2 className="text-lg font-semibold mb-4">Topics &amp; Partitions ({topics.length})</h2>
            <div className="overflow-x-auto">
              <table className="w-full text-sm text-left">
                <thead className="text-xs uppercase text-slate-400 border-b border-slate-800">
                  <tr>
                    <th className="py-2">Topic</th>
                    <th className="py-2">Partitions</th>
                    <th className="py-2">WAL Messages</th>
                    <th className="py-2">Type</th>
                  </tr>
                </thead>
                <tbody className="divide-y divide-slate-800">
                  {topics.length === 0 ? (
                    <tr><td colSpan="4" className="py-6 text-center text-slate-500">No topics created yet</td></tr>
                  ) : topics.map((t) => (
                    <tr key={t.name}>
                      <td className="py-2.5 font-mono text-cyan-300">{t.name}</td>
                      <td className="py-2.5">{t.partitions}</td>
                      <td className="py-2.5">{t.messages}</td>
                      <td className="py-2.5">
                        <span className={`px-2 py-0.5 rounded text-xs ${
                          t.name.endsWith('.dlq') ? 'bg-rose-950 text-rose-300' : 'bg-slate-800 text-slate-300'
                        }`}>
                          {t.name.endsWith('.dlq') ? 'DLQ' : 'Stream'}
                        </span>
                      </td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          </div>

          <div className="bg-slate-900 border border-slate-800 rounded-xl p-5 space-y-5">
            <div>
              <h2 className="text-lg font-semibold mb-3">Create Topic</h2>
              <form onSubmit={handleCreateTopic} className="space-y-3">
                <input
                  type="text"
                  placeholder="e.g. order.created"
                  value={newTopic}
                  onChange={(e) => setNewTopic(e.target.value)}
                  className="w-full px-3 py-2 rounded-lg bg-slate-950 border border-slate-700 text-sm focus:outline-none focus:border-cyan-500"
                />
                <input
                  type="number"
                  min="1"
                  max="32"
                  value={partitions}
                  onChange={(e) => setPartitions(Number(e.target.value))}
                  className="w-full px-3 py-2 rounded-lg bg-slate-950 border border-slate-700 text-sm"
                />
                <button
                  type="submit"
                  className="w-full inline-flex items-center justify-center gap-2 px-4 py-2 rounded-lg bg-cyan-600 hover:bg-cyan-500 text-sm font-medium text-white"
                >
                  <Plus className="w-4 h-4" /> Create Topic
                </button>
              </form>
            </div>

            <div className="border-t border-slate-800 pt-4">
              <h3 className="text-sm font-semibold text-slate-300 mb-2">Consumer Group Lag</h3>
              {Object.keys(overview.consumerLag || {}).length === 0 ? (
                <p className="text-xs text-slate-500">No active consumer groups</p>
              ) : (
                <ul className="space-y-1.5 text-xs">
                  {Object.entries(overview.consumerLag).map(([group, lag]) => (
                    <li key={group} className="flex justify-between bg-slate-950 px-3 py-1.5 rounded">
                      <span className="font-mono text-slate-300">{group}</span>
                      <span className="text-amber-400 font-semibold">{lag}</span>
                    </li>
                  ))}
                </ul>
              )}
            </div>
          </div>
        </section>
      </div>
    </div>
  );
}
