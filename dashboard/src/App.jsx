import { useEffect, useState } from 'react';
import {
  ResponsiveContainer,
  AreaChart,
  Area,
  BarChart,
  Bar,
  XAxis,
  YAxis,
  Tooltip,
  CartesianGrid,
  Legend,
} from 'recharts';

const get = (p) => fetch(p).then((r) => r.json());
const post = (p, body) =>
  fetch(p, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: body ? JSON.stringify(body) : undefined,
  }).then((r) => r.json());

function usePoll(fn, ms, deps = []) {
  const [data, setData] = useState(null);
  useEffect(() => {
    let alive = true;
    const tick = () => fn().then((d) => alive && setData(d)).catch(() => {});
    tick();
    const t = setInterval(tick, ms);
    return () => {
      alive = false;
      clearInterval(t);
    };
  }, deps); // eslint-disable-line react-hooks/exhaustive-deps
  return data;
}

const STATUS_STYLE = {
  pending: 'bg-amber-950 text-amber-300 border-amber-800',
  confirmed: 'bg-teal-950 text-teal-300 border-teal-800',
  failed: 'bg-red-950 text-red-300 border-red-800',
};

const EVENT_COLOR = {
  'order.placed': 'text-sky-400',
  'inventory.reserved': 'text-indigo-400',
  'inventory.rejected': 'text-red-400',
  'inventory.released': 'text-amber-400',
  'payment.charged': 'text-teal-400',
  'payment.failed': 'text-red-400',
  'order.confirmed': 'text-teal-300',
  'order.failed': 'text-red-300',
  'product.updated': 'text-purple-400',
  'dlt.poison': 'text-red-500',
};

function Badge({ children, style }) {
  return (
    <span className={`inline-block rounded border px-2 py-0.5 text-xs font-medium ${style}`}>
      {children}
    </span>
  );
}

function Tile({ label, value, tone = 'text-zinc-100' }) {
  return (
    <div className="rounded-lg border border-zinc-800 bg-zinc-900 px-4 py-3">
      <div className="text-xs uppercase tracking-wide text-zinc-500">{label}</div>
      <div className={`mt-1 text-2xl font-semibold tabular-nums ${tone}`}>{value ?? '-'}</div>
    </div>
  );
}

function Card({ title, children, right }) {
  return (
    <div className="rounded-lg border border-zinc-800 bg-zinc-900">
      <div className="flex items-center justify-between border-b border-zinc-800 px-4 py-2.5">
        <h2 className="text-sm font-semibold text-zinc-300">{title}</h2>
        {right}
      </div>
      <div className="p-4">{children}</div>
    </div>
  );
}

const rupees = (n) => `Rs.${(+n || 0).toLocaleString('en-IN')}`;

function Storefront() {
  const products = usePoll(() => get('/api/catalog/products'), 5000);
  const flashStock = usePoll(
    () => get('/api/inventory/stock/flash-1').catch(() => null),
    1500
  );
  const orders = usePoll(() => get('/api/orders/orders/recent?limit=15'), 2000);
  const [toast, setToast] = useState(null);

  const buy = async (productId) => {
    const res = await post('/api/orders/orders', {
      productId,
      qty: 1,
      userId: `u_${Math.random().toString(36).slice(2, 8)}`,
    });
    setToast(res.id ? `order ${res.id} placed - watch the pipeline` : res.error || 'failed');
    setTimeout(() => setToast(null), 3000);
  };

  return (
    <div className="space-y-4">
      {toast && (
        <div className="rounded border border-sky-800 bg-sky-950 px-4 py-2 text-sm text-sky-300">{toast}</div>
      )}
      <Card title="Products">
        <div className="grid grid-cols-1 gap-3 sm:grid-cols-2 lg:grid-cols-4">
          {(products || []).map((p) => (
            <div
              key={p.id}
              className={`rounded border p-3 ${
                p.id === 'flash-1' ? 'border-amber-700 bg-amber-950/30' : 'border-zinc-700 bg-zinc-800'
              }`}
            >
              <div className="flex items-start justify-between gap-2">
                <span className="text-sm font-medium text-zinc-200">{p.name}</span>
                {p.id === 'flash-1' && (
                  <Badge style="bg-amber-950 text-amber-300 border-amber-800">FLASH SALE</Badge>
                )}
              </div>
              <div className="mt-1 text-xs text-zinc-500">{p.description}</div>
              <div className="mt-2 flex items-center justify-between">
                <span className="text-sm font-semibold tabular-nums text-zinc-100">{rupees(p.price)}</span>
                {p.id === 'flash-1' && flashStock && (
                  <span className="text-xs tabular-nums text-amber-300">{flashStock.stock} left</span>
                )}
              </div>
              <button
                onClick={() => buy(p.id)}
                className="mt-2 w-full rounded border border-teal-700 bg-teal-950 py-1.5 text-xs font-medium text-teal-300 hover:bg-teal-900"
              >
                Buy now
              </button>
            </div>
          ))}
        </div>
      </Card>
      <Card title="Recent orders">
        <table className="w-full text-left text-sm">
          <thead>
            <tr className="text-xs uppercase tracking-wide text-zinc-500">
              <th className="pb-2 pr-4">order</th>
              <th className="pb-2 pr-4">product</th>
              <th className="pb-2 pr-4">amount</th>
              <th className="pb-2 pr-4">status</th>
              <th className="pb-2">saga time</th>
            </tr>
          </thead>
          <tbody className="divide-y divide-zinc-800/60">
            {(orders || []).map((o) => (
              <tr key={o.id} className="text-zinc-300">
                <td className="py-1.5 pr-4 font-mono text-xs text-zinc-500">{o.id.slice(0, 14)}</td>
                <td className="py-1.5 pr-4">{o.product_id}</td>
                <td className="py-1.5 pr-4 tabular-nums">{rupees(o.amount)}</td>
                <td className="py-1.5 pr-4">
                  <Badge style={STATUS_STYLE[o.status]}>{o.reason ? `${o.status} (${o.reason})` : o.status}</Badge>
                </td>
                <td className="py-1.5 tabular-nums text-zinc-400">
                  {o.finished_at ? `${o.finished_at - o.placed_at}ms` : '...'}
                </td>
              </tr>
            ))}
          </tbody>
        </table>
        {!orders?.length && <p className="py-6 text-center text-sm text-zinc-600">no orders yet - hit Buy</p>}
      </Card>
    </div>
  );
}

function Pipeline({ events }) {
  return (
    <Card title="Live saga pipeline (Kafka -> SSE)">
      <div className="mb-3 flex flex-wrap gap-2 text-xs text-zinc-500">
        <span>order.placed</span>
        <span>-&gt;</span>
        <span>inventory.reserved | rejected</span>
        <span>-&gt;</span>
        <span>payment.charged | failed</span>
        <span>-&gt;</span>
        <span>order.confirmed | failed (+ inventory.released)</span>
      </div>
      <div className="max-h-[28rem] space-y-1 overflow-y-auto font-mono text-xs">
        {events.map((e, i) => (
          <div key={i} className="flex gap-3 text-zinc-400">
            <span className="shrink-0 text-zinc-600">
              {new Date(e.event.at).toLocaleTimeString()}
            </span>
            <span className="shrink-0 text-zinc-600">p{e.partition}</span>
            <span className={`shrink-0 ${EVENT_COLOR[e.event.type] || 'text-zinc-400'}`}>{e.event.type}</span>
            <span className="truncate">
              {e.event.data?.orderId || e.event.data?.productId || ''}
              {e.event.data?.reason ? ` (${e.event.data.reason})` : ''}
            </span>
          </div>
        ))}
        {!events.length && <p className="py-6 text-center text-zinc-600">waiting for events - place an order</p>}
      </div>
    </Card>
  );
}

function Analytics() {
  const summary = usePoll(() => get('/api/analytics/summary'), 2000);
  const series = usePoll(() => get('/api/analytics/timeseries?minutes=30'), 10000);
  const top = usePoll(() => get('/api/analytics/top'), 5000);
  return (
    <div className="space-y-4">
      <div className="grid grid-cols-2 gap-3 sm:grid-cols-4 lg:grid-cols-7">
        <Tile label="Placed" value={summary?.placed} />
        <Tile label="Confirmed" value={summary?.confirmed} tone="text-teal-300" />
        <Tile label="Out of stock" value={summary?.rejected} tone="text-red-300" />
        <Tile label="Declined" value={summary?.declined} tone="text-red-300" />
        <Tile label="Compensated" value={summary?.released} tone="text-amber-300" />
        <Tile label="Poison (DLT)" value={summary?.poison} tone="text-red-300" />
        <Tile label="Revenue" value={summary ? rupees(summary.revenue) : '-'} tone="text-teal-300" />
      </div>
      <div className="grid grid-cols-1 gap-4 lg:grid-cols-3">
        <div className="lg:col-span-2">
          <Card title="Orders per minute">
            <ResponsiveContainer width="100%" height={220}>
              <AreaChart data={series || []}>
                <CartesianGrid strokeDasharray="3 3" stroke="#27272a" />
                <XAxis dataKey="t" tick={{ fill: '#71717a', fontSize: 11 }} />
                <YAxis tick={{ fill: '#71717a', fontSize: 11 }} allowDecimals={false} />
                <Tooltip contentStyle={{ background: '#18181b', border: '1px solid #3f3f46', borderRadius: 8 }} labelStyle={{ color: '#a1a1aa' }} />
                <Legend wrapperStyle={{ fontSize: 12 }} />
                <Area type="monotone" dataKey="placed" stroke="#818cf8" fill="#818cf8" fillOpacity={0.1} />
                <Area type="monotone" dataKey="confirmed" stroke="#2dd4bf" fill="#2dd4bf" fillOpacity={0.15} />
                <Area type="monotone" dataKey="failed" stroke="#f87171" fill="#f87171" fillOpacity={0.15} />
              </AreaChart>
            </ResponsiveContainer>
          </Card>
        </div>
        <Card title="Top products (units sold)">
          <ResponsiveContainer width="100%" height={220}>
            <BarChart data={top || []} layout="vertical">
              <CartesianGrid strokeDasharray="3 3" stroke="#27272a" />
              <XAxis type="number" tick={{ fill: '#71717a', fontSize: 11 }} allowDecimals={false} />
              <YAxis type="category" dataKey="productId" width={70} tick={{ fill: '#71717a', fontSize: 11 }} />
              <Tooltip contentStyle={{ background: '#18181b', border: '1px solid #3f3f46', borderRadius: 8 }} labelStyle={{ color: '#a1a1aa' }} cursor={{ fill: '#27272a', opacity: 0.4 }} />
              <Bar dataKey="sold" fill="#2dd4bf" radius={[0, 4, 4, 0]} />
            </BarChart>
          </ResponsiveContainer>
        </Card>
      </div>
      <Card title="Kafka consumer group (analytics-svc) - partitions per instance">
        <div className="flex flex-wrap gap-2 font-mono text-xs text-zinc-400">
          {(summary?.consumers || []).map((c) => (
            <span key={c} className="rounded border border-zinc-700 bg-zinc-800 px-2 py-1">{c}</span>
          ))}
          {!summary?.consumers?.length && <span className="text-zinc-600">no recent consumption</span>}
        </div>
      </Card>
    </div>
  );
}

function CacheTab() {
  const metrics = usePoll(() => get('/api/catalog/metrics/cache'), 2000);
  const gw = usePoll(() => get('/api/gateway/metrics'), 5000);
  return (
    <div className="space-y-4">
      <div className="grid grid-cols-2 gap-3 sm:grid-cols-4 lg:grid-cols-7">
        <Tile label="Hit ratio" value={metrics ? `${(metrics.hit_ratio * 100).toFixed(1)}%` : '-'} tone="text-teal-300" />
        <Tile label="L1 hits" value={metrics?.l1_hits} tone="text-teal-300" />
        <Tile label="L2 hits" value={metrics?.l2_hits} tone="text-sky-300" />
        <Tile label="Stale served" value={metrics?.stale_served} tone="text-amber-300" />
        <Tile label="Misses" value={metrics?.misses} />
        <Tile label="Stampede waits" value={metrics?.stampede_waits} tone="text-amber-300" />
        <Tile label="DB loads" value={metrics?.db_loads} tone="text-red-300" />
      </div>
      <Card title="What these mean">
        <ul className="space-y-2 text-sm text-zinc-400">
          <li><span className="text-zinc-200">L1 hits</span> - served from the in-process LRU, no network hop at all. This tier absorbs the hot key.</li>
          <li><span className="text-zinc-200">L2 hits</span> - served from Redis via cache-aside.</li>
          <li><span className="text-zinc-200">Stale served</span> - logically expired value served instantly while one background caller refreshed it (stale-while-revalidate).</li>
          <li><span className="text-zinc-200">Stampede waits</span> - concurrent cold misses that waited for the single elected loader instead of hitting Postgres. Every one of these is a database query that did not happen.</li>
          <li><span className="text-zinc-200">DB loads</span> - actual Postgres queries. The ratio of this to everything above is the whole story.</li>
        </ul>
      </Card>
      <Card title="Gateway rate limiting">
        <p className="text-sm text-zinc-400">
          Sliding-window limiter in Redis: {gw?.rateLimit} requests per {gw ? gw.windowMs / 1000 : '-'}s per IP.
          Requests throttled so far: <span className="tabular-nums text-red-300">{gw?.throttled ?? '-'}</span>.
          Try the strict demo endpoint: <span className="font-mono text-zinc-300">GET /api/limited</span> (5 per 10s).
        </p>
      </Card>
    </div>
  );
}

const TABS = ['Storefront', 'Pipeline', 'Analytics', 'Cache'];

export default function App() {
  const [tab, setTab] = useState('Storefront');
  const [events, setEvents] = useState([]);
  const [live, setLive] = useState(false);

  useEffect(() => {
    const es = new EventSource('/api/events');
    es.onopen = () => setLive(true);
    es.onerror = () => setLive(false);
    es.onmessage = (m) => {
      try {
        setEvents((prev) => [JSON.parse(m.data), ...prev].slice(0, 200));
      } catch {}
    };
    return () => es.close();
  }, []);

  return (
    <div className="mx-auto max-w-7xl px-4 py-6">
      <header className="mb-6 flex items-center justify-between">
        <div>
          <h1 className="text-xl font-bold tracking-tight text-zinc-100">STAMPEDE</h1>
          <p className="text-xs text-zinc-500">flash-sale microservices on Kafka + Redis</p>
        </div>
        <span className="flex items-center gap-1.5 text-xs text-zinc-400">
          <span className={`h-2 w-2 rounded-full ${live ? 'bg-teal-400' : 'bg-red-400'}`} />
          {live ? 'event stream live' : 'disconnected'}
        </span>
      </header>

      <nav className="mb-4 flex gap-1 rounded-lg border border-zinc-800 bg-zinc-900 p-1">
        {TABS.map((t) => (
          <button
            key={t}
            onClick={() => setTab(t)}
            className={`rounded px-3 py-1.5 text-sm ${
              tab === t ? 'bg-zinc-700 text-zinc-100' : 'text-zinc-400 hover:text-zinc-200'
            }`}
          >
            {t}
          </button>
        ))}
      </nav>

      {tab === 'Storefront' && <Storefront />}
      {tab === 'Pipeline' && <Pipeline events={events} />}
      {tab === 'Analytics' && <Analytics />}
      {tab === 'Cache' && <CacheTab />}
    </div>
  );
}
