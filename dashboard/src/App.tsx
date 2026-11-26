import { useState, useEffect } from 'react';
import {
  Database,
  Activity,
  Zap,
  FileText,
  LayoutDashboard,
  Settings,
  Clock,
  CheckCircle,
  Server,
  Crown,
  AlertTriangle,
  ShieldCheck,
  BarChart2,
  RefreshCw,
} from 'lucide-react';
import {
  LineChart,
  Line,
  XAxis,
  YAxis,
  CartesianGrid,
  Tooltip,
  ResponsiveContainer,
  Legend,
} from 'recharts';

interface EventLogItem {
  time: string;
  type: string;
  node: string;
  detail: string;
  status: string;
}

interface AdaptationItem {
  time: string;
  batch_size: number;
  pipeline_depth: number;
  trigger: string;
}

interface NodeStatus {
  node_id: string;
  state: string;
  term: number;
  log_index: number;
  commit_index: number;
  follower_lag: number;
  uptime_sec: number;
  throughput: number;
  avg_latency: number;
  p95_latency: number;
  total_ops: number;
  cpu_usage: number;
  memory_usage: number;
  batch_size: number;
  pipeline_depth: number;
  ml_active: boolean;
  partitioned: boolean;
  injected_delay: number;
  packet_loss: number;
  events?: EventLogItem[];
  adaptations?: AdaptationItem[];
  isOnline: boolean;
}

type NavTab =
  | 'Dashboard'
  | 'Key-Value Operations'
  | 'Cluster Status'
  | 'ML Adaptation'
  | 'Fault Injection'
  | 'Performance Metrics'
  | 'Logs';

const DEFAULT_NODES: NodeStatus[] = [
  {
    node_id: 'node1',
    state: 'Unknown',
    term: 0,
    log_index: 0,
    commit_index: 0,
    follower_lag: 0,
    uptime_sec: 0,
    throughput: 0,
    avg_latency: 0,
    p95_latency: 0,
    total_ops: 0,
    cpu_usage: 0,
    memory_usage: 0,
    batch_size: 64,
    pipeline_depth: 4,
    ml_active: true,
    partitioned: false,
    injected_delay: 0,
    packet_loss: 0,
    events: [],
    adaptations: [],
    isOnline: false,
  },
  {
    node_id: 'node2',
    state: 'Unknown',
    term: 0,
    log_index: 0,
    commit_index: 0,
    follower_lag: 0,
    uptime_sec: 0,
    throughput: 0,
    avg_latency: 0,
    p95_latency: 0,
    total_ops: 0,
    cpu_usage: 0,
    memory_usage: 0,
    batch_size: 64,
    pipeline_depth: 4,
    ml_active: true,
    partitioned: false,
    injected_delay: 0,
    packet_loss: 0,
    events: [],
    adaptations: [],
    isOnline: false,
  },
  {
    node_id: 'node3',
    state: 'Unknown',
    term: 0,
    log_index: 0,
    commit_index: 0,
    follower_lag: 0,
    uptime_sec: 0,
    throughput: 0,
    avg_latency: 0,
    p95_latency: 0,
    total_ops: 0,
    cpu_usage: 0,
    memory_usage: 0,
    batch_size: 64,
    pipeline_depth: 4,
    ml_active: true,
    partitioned: false,
    injected_delay: 0,
    packet_loss: 0,
    events: [],
    adaptations: [],
    isOnline: false,
  },
];

const NAV_ITEMS: { name: NavTab; icon: any }[] = [
  { name: 'Dashboard', icon: LayoutDashboard },
  { name: 'Key-Value Operations', icon: Database },
  { name: 'Cluster Status', icon: Activity },
  { name: 'ML Adaptation', icon: Settings },
  { name: 'Fault Injection', icon: Zap },
  { name: 'Performance Metrics', icon: BarChart2 },
  { name: 'Logs', icon: FileText },
];

function App() {
  const [activeTab, setActiveTab] = useState<NavTab>('Dashboard');
  const [time, setTime] = useState(new Date().toLocaleTimeString());
  const [nodes, setNodes] = useState<NodeStatus[]>(DEFAULT_NODES);
  const [chartData, setChartData] = useState<any[]>([]);

  // KV Operations State
  const [kvOp, setKvOp] = useState<'PUT' | 'GET' | 'DELETE'>('PUT');
  const [kvKey, setKvKey] = useState('');
  const [kvValue, setKvValue] = useState('');
  const [kvResult, setKvResult] = useState<any>(null);
  const [isExecuting, setIsExecuting] = useState(false);
const [isBursting, setIsBursting] = useState(false);

  const handleBurstTraffic = async (totalOps = 300) => {
    const target = leaderNode || nodes.find((n) => n.isOnline);
    if (!target || isBursting) return;

    setIsBursting(true);
    const portMatch = target.node_id.match(/\d+/);
    const port = portMatch ? 6000 + parseInt(portMatch[0], 10) : 6001;

    // Send 300 requests in 5 parallel waves of 20 so the 5s throughput window spikes noticeably
    const batchCount = 5;
    const perBatch = Math.ceil(totalOps / batchCount);

    try {
      for (let b = 0; b < batchCount; b++) {
        const wave = Array.from({ length: perBatch }, (_, i) => {
          const idx = b * perBatch + i + 1;
          return fetch(`http://localhost:${port}/api/kv`, {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({
              op: 'PUT',
              key: `burst:key:${idx}`,
              value: JSON.stringify({ seq: idx, ts: Date.now() }),
            }),
          });
        });
        await Promise.allSettled(wave);
        if (b < batchCount - 1) {
          await new Promise((r) => setTimeout(r, 150));
        }
      }
      setKvResult({
        success: true,
        op: 'PUT',
        key: `burst:key:1..${totalOps}`,
        value: `${totalOps} burst writes completed`,
        node: target.node_id,
        log_index: (target.log_index || 0) + totalOps,
        latency_ms: 'burst',
      });
    } catch {
      setKvResult({ success: false, error: 'Burst traffic interrupted or node unreachable.' });
    }

    setIsBursting(false);
  };

  // Fault Injection State
  const [faultEvents, setFaultEvents] = useState<EventLogItem[]>([]);
  const [isInjecting, setIsInjecting] = useState(false);

  useEffect(() => {
    const timer = setInterval(() => setTime(new Date().toLocaleTimeString()), 1000);
    return () => clearInterval(timer);
  }, []);

  useEffect(() => {
    const fetchClusterStatus = async () => {
      const endpoints = [
        'http://localhost:6001/api/status',
        'http://localhost:6002/api/status',
        'http://localhost:6003/api/status',
      ];

      const results = await Promise.allSettled(
        endpoints.map((url) => fetch(url).then((res) => res.json()))
      );

      const updatedNodes: NodeStatus[] = results.map((result, index) => {
        if (result.status === 'fulfilled' && result.value && result.value.node_id) {
          return { ...DEFAULT_NODES[index], ...result.value, isOnline: true };
        }
        return { ...DEFAULT_NODES[index], isOnline: false };
      });

      setNodes(updatedNodes);

      const mergedEvents: EventLogItem[] = [];
      updatedNodes.forEach((n) => {
        if (n.isOnline && Array.isArray(n.events)) {
          mergedEvents.push(...n.events);
        }
      });
      if (mergedEvents.length > 0) {
        setFaultEvents((prev) => {
          const combined = [...mergedEvents, ...prev];
          const seen = new Set<string>();
          const unique: EventLogItem[] = [];
          for (const item of combined) {
            const key = `${item.time}-${item.node}-${item.type}-${item.detail}`;
            if (!seen.has(key)) {
              seen.add(key);
              unique.push(item);
            }
          }
          return unique.slice(0, 20);
        });
      }

      const activeLeader = updatedNodes.find((n) => n.state === 'Leader' && n.isOnline);
      const refNode = activeLeader || updatedNodes.find((n) => n.isOnline);

      const realThroughput = refNode ? Number(refNode.throughput || 0) : 0;
      const realP95Latency = refNode ? Number(refNode.p95_latency || 0) : 0;
      const realAvgLatency = refNode ? Number(refNode.avg_latency || 0) : 0;

      setChartData((prev) => {
        const now = new Date();
        const timeStr = `${now.getMinutes()}:${now.getSeconds().toString().padStart(2, '0')}`;
        const point = {
          time: timeStr,
          N1: updatedNodes[0]?.isOnline ? updatedNodes[0].log_index : 0,
          N2: updatedNodes[1]?.isOnline ? updatedNodes[1].log_index : 0,
          N3: updatedNodes[2]?.isOnline ? updatedNodes[2].log_index : 0,
          throughput: Number(realThroughput.toFixed(1)),
          latency: Number((realP95Latency || realAvgLatency).toFixed(1)),
        };
        return [...prev.slice(-29), point];
      });
    };

    fetchClusterStatus();
    const interval = setInterval(fetchClusterStatus, 1000);
    return () => clearInterval(interval);
  }, []);

  const onlineNodes = nodes.filter((n) => n.isOnline).length;
  const leaderNode = nodes.find((n) => n.state === 'Leader' && n.isOnline);
  const activeTelemetryNode = leaderNode || nodes.find((n) => n.isOnline);
  const maxLogIndex = Math.max(...nodes.map((n) => (n.isOnline ? n.log_index : 0)));
  const maxUptime = Math.max(...nodes.map((n) => (n.isOnline ? n.uptime_sec : 0)));

  const formatUptime = (seconds: number) => {
    const h = Math.floor(seconds / 3600)
      .toString()
      .padStart(2, '0');
    const m = Math.floor((seconds % 3600) / 60)
      .toString()
      .padStart(2, '0');
    const s = (seconds % 60).toString().padStart(2, '0');
    return `${h}:${m}:${s}`;
  };

  const handleExecuteKV = async () => {
    const target = leaderNode || nodes.find((n) => n.isOnline);
    if (!target) {
      setKvResult({ success: false, error: 'No online node available.' });
      return;
    }

    setIsExecuting(true);
    const portMatch = target.node_id.match(/\d+/);
    const port = portMatch ? 6000 + parseInt(portMatch[0], 10) : 6001;

    try {
      const res = await fetch(`http://localhost:${port}/api/kv`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ op: kvOp, key: kvKey, value: kvValue }),
      });
      const data = await res.json();
      setKvResult(data);
    } catch {
      setKvResult({ success: false, error: 'Network error or node unreachable.' });
    }
    setIsExecuting(false);
  };

  const handleInjectFault = async (
    action: 'crash' | 'partition' | 'heal' | 'delay' | 'loss',
    actionName: string,
    targetNode: string,
    value = 0
  ) => {
    setIsInjecting(true);

    const newEvent: EventLogItem = {
      time: new Date().toLocaleTimeString(),
      type: action === 'heal' ? 'RECOVERY' : 'FAULT',
      node: action === 'heal' ? 'ALL' : targetNode.toUpperCase(),
      detail: actionName,
      status: action === 'heal' ? 'Recovered' : 'Injected',
    };
    setFaultEvents((prev) => [newEvent, ...prev].slice(0, 20));

    if (action === 'heal') {
      await Promise.allSettled(
        [6001, 6002, 6003].map((port) =>
          fetch(`http://localhost:${port}/api/fault`, {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({ action: 'heal', value: 0 }),
          })
        )
      );
      setIsInjecting(false);
      return;
    }

    const portMatch = targetNode.match(/\d+/);
    const port = portMatch ? 6000 + parseInt(portMatch[0], 10) : 6001;

    try {
      await fetch(`http://localhost:${port}/api/fault`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ action, value }),
      });
    } catch (err) {
      console.error('Fault injection failed:', err);
    }

    setIsInjecting(false);
  };

  const showTopology = activeTab === 'Dashboard' || activeTab === 'Cluster Status';
  const showKV = activeTab === 'Dashboard' || activeTab === 'Key-Value Operations';
  const showCharts = activeTab === 'Dashboard' || activeTab === 'Performance Metrics';
  const showML = activeTab === 'Dashboard' || activeTab === 'ML Adaptation';
  const showFaults = activeTab === 'Dashboard' || activeTab === 'Fault Injection';
  const showLogs = activeTab === 'Dashboard' || activeTab === 'Logs';

  const currentThroughput = activeTelemetryNode ? Number(activeTelemetryNode.throughput || 0) : 0;
  const currentLatency = activeTelemetryNode
    ? Number(activeTelemetryNode.p95_latency || activeTelemetryNode.avg_latency || 0)
    : 0;
  const currentBatch = activeTelemetryNode ? activeTelemetryNode.batch_size : 64;
  const currentPipeline = activeTelemetryNode ? activeTelemetryNode.pipeline_depth : 4;
  const currentLag = activeTelemetryNode ? activeTelemetryNode.follower_lag : 0;
  const currentCpu = activeTelemetryNode ? activeTelemetryNode.cpu_usage : 0;
  const adaptations = activeTelemetryNode?.adaptations || [];

  return (
    <div className="min-h-screen flex flex-col font-sans bg-background text-slate-800">
      {/* Top Header */}
      <header className="bg-slate-900 text-white h-14 flex items-center justify-between px-6 shadow-md z-10">
        <div className="flex items-center space-x-3">
          <Database className="w-6 h-6 text-blue-400" />
          <h1 className="text-xl font-bold tracking-wide">RaftStore</h1>
          <span className="text-slate-400 text-sm hidden md:inline ml-4 border-l border-slate-700 pl-4">
            Adaptive and Fault-Tolerant Distributed Key-Value Storage Engine
          </span>
        </div>
        <div className="flex items-center space-x-6">
          <div
            className={`flex items-center px-3 py-1 rounded-full text-sm font-medium border ${
              onlineNodes === 3
                ? 'bg-green-900/30 text-green-400 border-green-800/50'
                : 'bg-red-900/30 text-red-400 border-red-800/50'
            }`}
          >
            {onlineNodes === 3 ? (
              <CheckCircle className="w-4 h-4 mr-2" />
            ) : (
              <AlertTriangle className="w-4 h-4 mr-2" />
            )}
            {onlineNodes === 3 ? 'Cluster Running' : 'Cluster Degraded'}
          </div>
          <div className="flex items-center text-slate-300 text-sm font-mono">
            <Clock className="w-4 h-4 mr-2" />
            {time}
          </div>
        </div>
      </header>

      {/* Main Layout */}
      <div className="flex flex-1 overflow-hidden">
        {/* Sidebar */}
        <aside className="w-56 bg-white border-r border-slate-200 flex flex-col py-4 hidden md:flex">
          <nav className="flex-1 space-y-1 px-3">
            {NAV_ITEMS.map((item) => {
              const isActive = activeTab === item.name;
              return (
                <button
                  key={item.name}
                  type="button"
                  onClick={() => setActiveTab(item.name)}
                  className={`w-full flex items-center px-3 py-2.5 text-sm font-medium rounded-lg text-left transition-colors ${
                    isActive
                      ? 'bg-blue-50 text-blue-700'
                      : 'text-slate-600 hover:bg-slate-50 hover:text-slate-900'
                  }`}
                >
                  <item.icon
                    className={`w-5 h-5 mr-3 ${isActive ? 'text-blue-600' : 'text-slate-400'}`}
                  />
                  {item.name}
                </button>
              );
            })}
          </nav>
        </aside>

        {/* Main Content Area */}
        <main className="flex-1 overflow-y-auto p-6">
          <div className="max-w-7xl mx-auto space-y-6">
            {/* KPI Strip */}
            <div className="grid grid-cols-1 md:grid-cols-5 gap-4">
              <div className="bg-white rounded-xl shadow-sm border border-slate-200 p-4 flex items-center space-x-4">
                <div className="p-3 bg-blue-50 rounded-lg">
                  <Server className="w-6 h-6 text-blue-600" />
                </div>
                <div>
                  <p className="text-sm text-slate-500 font-medium">Total Nodes</p>
                  <p className="text-2xl font-bold text-slate-800">{onlineNodes} / 3</p>
                </div>
              </div>
              <div className="bg-white rounded-xl shadow-sm border border-slate-200 p-4 flex items-center space-x-4">
                <div className="p-3 bg-green-50 rounded-lg">
                  <Crown className="w-6 h-6 text-green-600" />
                </div>
                <div>
                  <p className="text-sm text-slate-500 font-medium">Leader Node</p>
                  <p className="text-2xl font-bold text-slate-800">
                    {leaderNode ? leaderNode.node_id.toUpperCase() : 'None'}
                  </p>
                </div>
              </div>
              <div className="bg-white rounded-xl shadow-sm border border-slate-200 p-4 flex items-center space-x-4">
                <div className="p-3 bg-purple-50 rounded-lg">
                  <FileText className="w-6 h-6 text-purple-600" />
                </div>
                <div>
                  <p className="text-sm text-slate-500 font-medium">Total Log Entries</p>
                  <p className="text-2xl font-bold text-slate-800">{maxLogIndex}</p>
                </div>
              </div>
              <div className="bg-white rounded-xl shadow-sm border border-slate-200 p-4 flex items-center space-x-4">
                <div className="p-3 bg-yellow-50 rounded-lg">
                  <Zap className="w-6 h-6 text-yellow-600" />
                </div>
                <div>
                  <p className="text-sm text-slate-500 font-medium">Cluster Uptime</p>
                  <p className="text-xl font-bold text-slate-800 font-mono">
                    {formatUptime(maxUptime)}
                  </p>
                </div>
              </div>
              <div className="bg-white rounded-xl shadow-sm border border-slate-200 p-4 flex items-center space-x-4">
                <div className="p-3 bg-red-50 rounded-lg">
                  <ShieldCheck className="w-6 h-6 text-red-600" />
                </div>
                <div>
                  <p className="text-sm text-slate-500 font-medium">ML Model Status</p>
                  <p className="text-lg font-bold text-green-600">
                    {activeTelemetryNode?.ml_active ? 'Active' : 'Standby'}
                  </p>
                </div>
              </div>
            </div>

            {/* Topology Section */}
            {showTopology && (
              <div className="bg-white rounded-xl shadow-sm border border-slate-200 p-6">
                <h2 className="text-lg font-semibold text-slate-800 mb-4 flex items-center">
                  <Activity className="w-5 h-5 mr-2 text-blue-500" /> Cluster Nodes
                </h2>
                <div className="grid grid-cols-1 md:grid-cols-3 gap-6">
                  {nodes.map((node) => (
                    <div
                      key={node.node_id}
                      className={`relative flex flex-col items-center p-6 rounded-xl border-2 transition-all ${
                        node.state === 'Leader' && node.isOnline
                          ? 'bg-green-50 border-green-500 shadow-sm'
                          : node.isOnline
                          ? 'bg-white border-slate-200'
                          : 'bg-red-50 border-red-300 opacity-75'
                      }`}
                    >
                      {node.state === 'Leader' && node.isOnline && (
                        <Crown className="absolute -top-3 text-yellow-500 w-8 h-8 drop-shadow-md bg-white rounded-full p-1 border border-slate-100" />
                      )}
                      <Server
                        className={`w-12 h-12 mb-3 ${
                          node.state === 'Leader' && node.isOnline
                            ? 'text-green-600'
                            : node.isOnline
                            ? 'text-blue-500'
                            : 'text-red-400'
                        }`}
                      />
                      <h3 className="text-lg font-bold text-slate-800 uppercase tracking-wide">
                        {node.node_id}
                      </h3>
                      <span
                        className={`px-3 py-1 mt-2 rounded-full text-xs font-bold uppercase tracking-wider ${
                          node.state === 'Leader' && node.isOnline
                            ? 'bg-green-200 text-green-800'
                            : node.isOnline
                            ? 'bg-slate-100 text-slate-600'
                            : 'bg-red-200 text-red-800'
                        }`}
                      >
                        {node.isOnline ? (node.partitioned ? `${node.state} (Isolated)` : node.state) : 'Offline'}
                      </span>
                      <div className="w-full mt-5 space-y-2 border-t border-slate-200/60 pt-4">
                        <div className="flex justify-between text-sm">
                          <span className="text-slate-500">Term:</span>
                          <span className="font-mono font-semibold text-slate-700">{node.term}</span>
                        </div>
                        <div className="flex justify-between text-sm">
                          <span className="text-slate-500">Log Index:</span>
                          <span className="font-mono font-semibold text-slate-700">
                            {node.log_index}
                          </span>
                        </div>
                        <div className="flex justify-between text-sm">
                          <span className="text-slate-500">Commit Index:</span>
                          <span className="font-mono font-semibold text-slate-700">
                            {node.commit_index}
                          </span>
                        </div>
                      </div>
                    </div>
                  ))}
                </div>
              </div>
            )}

            {/* Key-Value Operations Section */}
            {showKV && (
              <div className="bg-white rounded-xl shadow-sm border border-slate-200 p-6">
                <h2 className="text-lg font-semibold text-slate-800 mb-4 flex items-center">
                  <Database className="w-5 h-5 mr-2 text-blue-500" /> Key-Value Operations
                </h2>

                <div className="grid grid-cols-1 md:grid-cols-2 gap-8">
                  <div className="space-y-4">
                    <div className="flex border border-slate-200 rounded-lg overflow-hidden font-medium text-sm">
                      {(['PUT', 'GET', 'DELETE'] as const).map((op) => (
                        <button
                          key={op}
                          type="button"
                          onClick={() => setKvOp(op)}
                          className={`flex-1 py-2 text-center transition-colors ${
                            kvOp === op
                              ? 'bg-blue-600 text-white'
                              : 'bg-slate-50 text-slate-600 hover:bg-slate-100'
                          }`}
                        >
                          {op}
                        </button>
                      ))}
                    </div>

                    <div>
                      <label className="block text-sm font-medium text-slate-700 mb-1">Key</label>
                      <input
                        type="text"
                        placeholder="Enter key (e.g., user:1)"
                        value={kvKey}
                        onChange={(e) => setKvKey(e.target.value)}
                        className="w-full border border-slate-300 rounded-lg px-3 py-2 outline-none focus:border-blue-500 focus:ring-1 focus:ring-blue-500"
                      />
                    </div>

                    {kvOp === 'PUT' && (
                      <div>
                        <label className="block text-sm font-medium text-slate-700 mb-1">
                          Value
                        </label>
                        <input
                          type="text"
                          placeholder='Enter value (e.g., {"name":"Kanishka"})'
                          value={kvValue}
                          onChange={(e) => setKvValue(e.target.value)}
                          className="w-full border border-slate-300 rounded-lg px-3 py-2 outline-none focus:border-blue-500 focus:ring-1 focus:ring-blue-500"
                        />
                      </div>
                    )}

                    <button
                      type="button"
                      onClick={handleExecuteKV}
                      disabled={isExecuting || !kvKey || (kvOp === 'PUT' && !kvValue)}
                      className="w-full bg-blue-600 hover:bg-blue-700 text-white font-medium py-2 rounded-lg transition-colors disabled:opacity-50 disabled:cursor-not-allowed"
                    >
                      {isExecuting ? 'Executing...' : 'Execute'}
                    </button>

                    <button
                      type="button"
                      onClick={() => handleBurstTraffic(300)}
                      disabled={isBursting || onlineNodes === 0}
                      className="w-full bg-slate-800 hover:bg-slate-900 text-white font-medium py-2 rounded-lg transition-colors flex items-center justify-center disabled:opacity-50 disabled:cursor-not-allowed"
                    >
                      <Zap className="w-4 h-4 mr-2 text-yellow-400" />
                      {isBursting ? 'Sending 300 Burst Ops...' : 'Burst Traffic (300 Ops)'}
                    </button>
                  </div>

                  <div className="bg-slate-50 border border-slate-200 rounded-xl p-5 flex flex-col">
                    <h3 className="text-sm font-semibold text-slate-600 mb-3 border-b border-slate-200 pb-2">
                      Operation Result
                    </h3>

                    {!kvResult ? (
                      <div className="flex-1 flex items-center justify-center text-slate-400 text-sm">
                        Execute an operation to see results
                      </div>
                    ) : kvResult.success ? (
                      <div className="space-y-3 text-sm">
                        <div className="flex items-center text-green-600 font-bold mb-2">
                          <CheckCircle className="w-5 h-5 mr-2" /> {kvResult.op} Successful
                        </div>
                        <div className="grid grid-cols-3 gap-2">
                          <span className="text-slate-500">Key:</span>
                          <span className="col-span-2 font-mono text-slate-800">{kvResult.key}</span>

                          {(kvResult.op === 'PUT' || kvResult.op === 'GET') && (
                            <>
                              <span className="text-slate-500">Value:</span>
                              <span className="col-span-2 font-mono text-slate-800 break-all">
                                {kvResult.value}
                              </span>
                            </>
                          )}

                          <span className="text-slate-500">Node:</span>
                          <span className="col-span-2 font-semibold text-blue-600">
                            {String(kvResult.node || '').toUpperCase()}
                          </span>

                          <span className="text-slate-500">Log Index:</span>
                          <span className="col-span-2 font-mono text-slate-800">
                            {kvResult.log_index}
                          </span>

                          <span className="text-slate-500">Latency:</span>
                          <span className="col-span-2 font-mono text-slate-800">
                            {kvResult.latency_ms} ms
                          </span>
                        </div>
                      </div>
                    ) : (
                      <div className="space-y-2 text-sm text-red-600">
                        <div className="flex items-center font-bold mb-2">
                          <AlertTriangle className="w-5 h-5 mr-2" /> Operation Failed
                        </div>
                        <p>{kvResult.error}</p>
                        {kvResult.leader_id && (
                          <p className="text-xs text-slate-600 font-mono">
                            Active Leader: {String(kvResult.leader_id).toUpperCase()}
                          </p>
                        )}
                      </div>
                    )}
                  </div>
                </div>
              </div>
            )}

            {/* Live Charts Section */}
            {showCharts && (
              <div className="grid grid-cols-1 xl:grid-cols-2 gap-6">
                <div className="bg-white rounded-xl shadow-sm border border-slate-200 p-6">
                  <h2 className="text-lg font-semibold text-slate-800 mb-4 flex items-center">
                    <FileText className="w-5 h-5 mr-2 text-blue-500" /> Log Replication Status
                  </h2>
                  <div className="h-64">
                    <ResponsiveContainer width="100%" height="100%">
                      <LineChart
                        data={chartData}
                        margin={{ top: 5, right: 20, bottom: 5, left: -20 }}
                      >
                        <CartesianGrid strokeDasharray="3 3" stroke="#f1f5f9" />
                        <XAxis dataKey="time" tick={{ fontSize: 12 }} stroke="#94a3b8" />
                        <YAxis
                          tick={{ fontSize: 12 }}
                          stroke="#94a3b8"
                          domain={['dataMin - 1', 'dataMax + 1']}
                          allowDecimals={false}
                        />
                        <Tooltip
                          contentStyle={{
                            borderRadius: '8px',
                            border: 'none',
                            boxShadow: '0 4px 6px -1px rgb(0 0 0 / 0.1)',
                          }}
                        />
                        <Legend wrapperStyle={{ fontSize: '12px', paddingTop: '10px' }} />
                        <Line
                          type="stepAfter"
                          dataKey="N1"
                          stroke="#3b82f6"
                          strokeWidth={2}
                          dot={false}
                          name="Node 1"
                        />
                        <Line
                          type="stepAfter"
                          dataKey="N2"
                          stroke="#22c55e"
                          strokeWidth={2}
                          dot={false}
                          name="Node 2"
                        />
                        <Line
                          type="stepAfter"
                          dataKey="N3"
                          stroke="#eab308"
                          strokeWidth={2}
                          dot={false}
                          name="Node 3"
                        />
                      </LineChart>
                    </ResponsiveContainer>
                  </div>
                </div>

                <div className="bg-white rounded-xl shadow-sm border border-slate-200 p-6">
                  <h2 className="text-lg font-semibold text-slate-800 mb-4 flex items-center">
                    <BarChart2 className="w-5 h-5 mr-2 text-blue-500" /> Performance Metrics (Live)
                  </h2>
                  <div className="h-64 flex flex-col space-y-4">
                    <div className="flex-1 bg-slate-50 border border-slate-100 rounded-lg p-3">
                      <div className="flex justify-between items-center mb-1">
                        <span className="text-xs font-semibold text-slate-500 uppercase tracking-wider">
                          Throughput
                        </span>
                        <span className="text-sm font-bold text-sky-600">
                          {currentThroughput.toFixed(1)} Ops/sec
                        </span>
                      </div>
                      <div className="h-20">
                        <ResponsiveContainer width="100%" height="100%">
                          <LineChart data={chartData}>
                            <YAxis hide domain={[0, 'dataMax + 10']} />
                            <Tooltip contentStyle={{ fontSize: '12px', borderRadius: '4px' }} />
                            <Line
                              type="monotone"
                              dataKey="throughput"
                              stroke="#0ea5e9"
                              strokeWidth={2}
                              dot={false}
                            />
                          </LineChart>
                        </ResponsiveContainer>
                      </div>
                    </div>

                    <div className="flex-1 bg-slate-50 border border-slate-100 rounded-lg p-3">
                      <div className="flex justify-between items-center mb-1">
                        <span className="text-xs font-semibold text-slate-500 uppercase tracking-wider">
                          P95 Latency
                        </span>
                        <span className="text-sm font-bold text-violet-600">
                          {currentLatency.toFixed(1)} ms
                        </span>
                      </div>
                      <div className="h-20">
                        <ResponsiveContainer width="100%" height="100%">
                          <LineChart data={chartData}>
                            <YAxis hide domain={[0, 'dataMax + 10']} />
                            <Tooltip contentStyle={{ fontSize: '12px', borderRadius: '4px' }} />
                            <Line
                              type="monotone"
                              dataKey="latency"
                              stroke="#8b5cf6"
                              strokeWidth={2}
                              dot={false}
                            />
                          </LineChart>
                        </ResponsiveContainer>
                      </div>
                    </div>
                  </div>
                </div>
              </div>
            )}

            {/* ML & Fault Injection Section */}
            {(showML || showFaults) && (
              <div className="grid grid-cols-1 xl:grid-cols-2 gap-6">
                {showML && (
                  <div className="bg-white rounded-xl shadow-sm border border-slate-200 p-6">
                    <h2 className="text-lg font-semibold text-slate-800 mb-4 flex items-center">
                      <Settings className="w-5 h-5 mr-2 text-blue-500" /> ML Adaptation (XGBoost)
                    </h2>

                    <div className="grid grid-cols-2 gap-6">
                      <div>
                        <h3 className="text-xs font-bold text-slate-500 uppercase tracking-wider mb-3 bg-slate-100 p-2 rounded">
                          Current Parameters (Predicted)
                        </h3>
                        <div className="space-y-3 text-sm">
                          <div className="flex justify-between border-b border-slate-100 pb-1">
                            <span className="text-slate-600 font-medium">Batch Size</span>
                            <span className="font-mono text-slate-800 font-bold">
                              {currentBatch}
                            </span>
                          </div>
                          <div className="flex justify-between border-b border-slate-100 pb-1">
                            <span className="text-slate-600 font-medium">Pipeline Depth</span>
                            <span className="font-mono text-slate-800 font-bold">
                              {currentPipeline}
                            </span>
                          </div>
                          <div className="flex justify-between border-b border-slate-100 pb-1">
                            <span className="text-slate-600 font-medium">Storage Mode</span>
                            <span className="font-mono text-slate-800">KV + ValueLog</span>
                          </div>
                          <div className="flex justify-between border-b border-slate-100 pb-1">
                            <span className="text-slate-600 font-medium">Active Nodes</span>
                            <span className="font-mono text-slate-800">{onlineNodes} / 3</span>
                          </div>
                        </div>
                      </div>

                      <div>
                        <h3 className="text-xs font-bold text-slate-500 uppercase tracking-wider mb-3 bg-slate-100 p-2 rounded">
                          Input Features (Live)
                        </h3>
                        <div className="space-y-3 text-sm">
                          <div className="flex justify-between border-b border-slate-100 pb-1">
                            <span className="text-slate-600 font-medium">Request Rate</span>
                            <span className="font-mono text-slate-800">
                              {currentThroughput.toFixed(1)} ops/sec
                            </span>
                          </div>
                          <div className="flex justify-between border-b border-slate-100 pb-1">
                            <span className="text-slate-600 font-medium">P95 Latency</span>
                            <span className="font-mono text-slate-800">
                              {currentLatency.toFixed(1)} ms
                            </span>
                          </div>
                          <div className="flex justify-between border-b border-slate-100 pb-1">
                            <span className="text-slate-600 font-medium">Follower Lag</span>
                            <span className="font-mono text-slate-800">{currentLag} entries</span>
                          </div>
                          <div className="flex justify-between border-b border-slate-100 pb-1">
                            <span className="text-slate-600 font-medium">CPU Usage</span>
                            <span className="font-mono text-slate-800">{currentCpu}%</span>
                          </div>
                        </div>
                      </div>
                    </div>

                    {adaptations.length > 0 && (
                      <div className="mt-5 border-t border-slate-100 pt-3">
                        <p className="text-xs font-semibold text-slate-500 uppercase mb-2">
                          Recent ML Adjustments
                        </p>
                        <div className="space-y-1 text-xs font-mono text-slate-600">
                          {adaptations.slice(0, 3).map((a, i) => (
                            <div key={i} className="flex justify-between">
                              <span>
                                [{a.time}] Batch={a.batch_size}, Pipe={a.pipeline_depth}
                              </span>
                              <span className="text-slate-400">{a.trigger}</span>
                            </div>
                          ))}
                        </div>
                      </div>
                    )}
                  </div>
                )}

                {showFaults && (
                  <div className="bg-white rounded-xl shadow-sm border border-slate-200 p-6 flex flex-col">
                    <h2 className="text-lg font-semibold text-slate-800 mb-4 flex items-center">
                      <Zap className="w-5 h-5 mr-2 text-blue-500" /> Fault Injection & Recovery
                    </h2>

                    <div className="grid grid-cols-5 gap-2 mb-6">
                      <button
                        type="button"
                        onClick={() =>
                          handleInjectFault(
                            'crash',
                            'Node Crash',
                            leaderNode ? leaderNode.node_id : 'node1'
                          )
                        }
                        disabled={isInjecting || !leaderNode}
                        className="text-xs font-bold py-2 px-1 rounded bg-red-50 text-red-600 border border-red-200 hover:bg-red-100 transition-colors disabled:opacity-50"
                      >
                        Crash Leader
                      </button>
                      <button
                        type="button"
                        onClick={() => handleInjectFault('partition', 'Network Partition', 'node3')}
                        disabled={isInjecting || onlineNodes === 0}
                        className="text-xs font-bold py-2 px-1 rounded bg-orange-50 text-orange-600 border border-orange-200 hover:bg-orange-100 transition-colors disabled:opacity-50"
                      >
                        Partition N3
                      </button>
                      <button
                        type="button"
                        onClick={() =>
                          handleInjectFault(
                            'delay',
                            'Add Latency (150ms)',
                            leaderNode ? leaderNode.node_id : 'node1',
                            150
                          )
                        }
                        disabled={isInjecting || onlineNodes === 0}
                        className="text-xs font-bold py-2 px-1 rounded bg-blue-50 text-blue-600 border border-blue-200 hover:bg-blue-100 transition-colors disabled:opacity-50"
                      >
                        Add Latency
                      </button>
                      <button
                        type="button"
                        onClick={() =>
                          handleInjectFault(
                            'loss',
                            'Packet Loss (100%)',
                            leaderNode ? leaderNode.node_id : 'node1',
                            100
                          )
                        }
                        disabled={isInjecting || onlineNodes === 0}
                        className="text-xs font-bold py-2 px-1 rounded bg-purple-50 text-purple-600 border border-purple-200 hover:bg-purple-100 transition-colors disabled:opacity-50"
                      >
                        Packet Loss
                      </button>
                      <button
                        type="button"
                        onClick={() =>
                          handleInjectFault(
                            'heal',
                            'Heal Faults',
                            leaderNode ? leaderNode.node_id : 'node1'
                          )
                        }
                        disabled={isInjecting || onlineNodes === 0}
                        className="text-xs font-bold py-2 px-1 rounded bg-green-50 text-green-700 border border-green-200 hover:bg-green-100 transition-colors flex items-center justify-center disabled:opacity-50"
                      >
                        <RefreshCw className="w-3 h-3 mr-1" /> Heal
                      </button>
                    </div>

                    {showLogs && (
                      <div className="flex-1 border border-slate-200 rounded-lg overflow-hidden">
                        <table className="w-full text-sm text-left">
                          <thead className="bg-slate-50 text-xs uppercase text-slate-500 font-semibold border-b border-slate-200">
                            <tr>
                              <th className="px-3 py-2">Time</th>
                              <th className="px-3 py-2">Event</th>
                              <th className="px-3 py-2">Node</th>
                              <th className="px-3 py-2">Status</th>
                            </tr>
                          </thead>
                          <tbody className="divide-y divide-slate-100">
                            {faultEvents.length === 0 ? (
                              <tr>
                                <td
                                  colSpan={4}
                                  className="px-3 py-6 text-center text-slate-400 italic"
                                >
                                  No recent fault events
                                </td>
                              </tr>
                            ) : (
                              faultEvents.slice(0, 6).map((event, idx) => (
                                <tr key={idx} className="bg-white">
                                  <td className="px-3 py-2 font-mono text-slate-500 whitespace-nowrap">
                                    {event.time}
                                  </td>
                                  <td className="px-3 py-2 font-medium text-slate-700">
                                    {event.detail}
                                  </td>
                                  <td className="px-3 py-2 font-mono font-bold text-slate-800">
                                    {event.node}
                                  </td>
                                  <td className="px-3 py-2">
                                    <span
                                      className={`text-xs font-bold px-2 py-1 rounded-full ${
                                        event.status === 'Recovered'
                                          ? 'text-green-700 bg-green-50'
                                          : 'text-orange-600 bg-orange-50'
                                      }`}
                                    >
                                      {event.status}
                                    </span>
                                  </td>
                                </tr>
                              ))
                            )}
                          </tbody>
                        </table>
                      </div>
                    )}
                  </div>
                )}
              </div>
            )}

            {/* Dedicated Logs View when clicking "Logs" tab */}
            {activeTab === 'Logs' && (
              <div className="bg-white rounded-xl shadow-sm border border-slate-200 p-6">
                <h2 className="text-lg font-semibold text-slate-800 mb-4 flex items-center">
                  <FileText className="w-5 h-5 mr-2 text-blue-500" /> Cluster & System Event Logs
                </h2>
                <div className="border border-slate-200 rounded-lg overflow-hidden">
                  <table className="w-full text-sm text-left">
                    <thead className="bg-slate-50 text-xs uppercase text-slate-500 font-semibold border-b border-slate-200">
                      <tr>
                        <th className="px-3 py-2">Time</th>
                        <th className="px-3 py-2">Type</th>
                        <th className="px-3 py-2">Node</th>
                        <th className="px-3 py-2">Detail</th>
                        <th className="px-3 py-2">Status</th>
                      </tr>
                    </thead>
                    <tbody className="divide-y divide-slate-100">
                      {faultEvents.length === 0 ? (
                        <tr>
                          <td colSpan={5} className="px-3 py-6 text-center text-slate-400 italic">
                            No events recorded yet
                          </td>
                        </tr>
                      ) : (
                        faultEvents.map((event, idx) => (
                          <tr key={idx} className="bg-white">
                            <td className="px-3 py-2 font-mono text-slate-500 whitespace-nowrap">
                              {event.time}
                            </td>
                            <td className="px-3 py-2 font-mono text-xs text-blue-700">
                              {event.type}
                            </td>
                            <td className="px-3 py-2 font-mono font-bold text-slate-800">
                              {event.node}
                            </td>
                            <td className="px-3 py-2 text-slate-700">{event.detail}</td>
                            <td className="px-3 py-2">
                              <span
                                className={`text-xs font-bold px-2 py-1 rounded-full ${
                                  event.status === 'Recovered'
                                    ? 'text-green-700 bg-green-50'
                                    : 'text-orange-600 bg-orange-50'
                                }`}
                              >
                                {event.status}
                              </span>
                            </td>
                          </tr>
                        ))
                      )}
                    </tbody>
                  </table>
                </div>
              </div>
            )}
          </div>
        </main>
      </div>
    </div>
  );
}

export default App;