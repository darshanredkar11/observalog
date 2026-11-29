import { lazy, Suspense, useCallback, useEffect, useMemo, useRef, useState } from 'react';
import { motion, AnimatePresence } from 'motion/react';
import {
  Activity,
  AlertTriangle,
  ChevronLeft,
  ChevronRight,
  Clock3,
  Cpu,
  GitBranch,
  Plug,
  PlugZap,
  Radio,
  RefreshCw,
  Search,
  ShieldCheck,
  Table2,
  TerminalSquare,
} from 'lucide-react';
import { HaloButton } from '@/components/ui/halo-button';
import { graphqlRequest, subscribeGraphql } from './lib/graphqlClient';
import IncidentsTablePage from './components/IncidentsTablePage';
import IncidentDetailPage from './components/IncidentDetailPage';
import GatesOverview from './components/GatesOverview';
import GateDetailPage, { type TelemetrySample } from './components/GateDetailPage';
import ConnectorsPage, { DEMO_CONNECTORS } from './components/ConnectorsPage';
import type {
  CanonicalEventView,
  ConnectorView,
  FindingDetail,
  FindingSummary,
  GateDetailView,
  SystemTelemetrySnapshot,
} from './types';

const ServiceTopology = lazy(() => import('./components/ServiceTopology'));

const GATE_NAMES = ['normalize', 'quality', 'correlate', 'detect', 'reason'] as const;

const FINDINGS_QUERY = `
query Findings(
  $page: Int
  $pageSize: Int
  $filter: String
  $category: String
  $from: String
  $to: String
  $afterLastSeen: String
  $afterId: Int
  $beforeLastSeen: String
  $beforeId: Int
) {
  findings(
    page: $page
    pageSize: $pageSize
    filter: $filter
    category: $category
    from: $from
    to: $to
    afterLastSeen: $afterLastSeen
    afterId: $afterId
    beforeLastSeen: $beforeLastSeen
    beforeId: $beforeId
  ) {
    page
    pageSize
    total
    totalPages
    totalIsApproximate
    hasNext
    hasPrev
    nextCursorLastSeen
    nextCursorId
    prevCursorLastSeen
    prevCursorId
    queryMs
    findings {
      id
      incidentKey
      category
      title
      likelyCause
      confidence
      primaryEventId
      evidenceEventIds
      affectedServices
      firstSeen
      lastSeen
      occurrenceCount
    }
  }
}`;

const FINDING_DETAIL_QUERY = `
query FindingDetail($id: Int!) {
  finding(id: $id) {
    id
    incidentKey
    category
    title
    likelyCause
    confidence
    primaryEventId
    triggerEventId
    evidenceEventIds
    affectedServices
    alternatives
    cohortInterpretation
    cohortComparison { instance version tenantId total failures }
    limitations
    firstSeen
    lastSeen
    occurrenceCount
    eventLinks { eventA eventB relationType confidence }
    linkedEvents {
      id eventTs observedAt service instance version tenantId severity errorCode outcome
      traceId spanId parentSpanId requestId businessEntityId durationMs message qualityFlags canonicalJson
    }
  }
}`;

const LOGS_QUERY = `
query Logs($ids: [Int!]) {
  logs(ids: $ids) {
    id observedAt service message errorCode outcome severity
  }
}`;

const TELEMETRY_QUERY = `
query SysTelemetry {
  systemTelemetry {
    sampledAt uptimeSec processCpuPct processRssBytes hostMemoryTotalBytes
    hostLoad1m hostLoad5m dbPoolSize dbPoolIdle ingestAcceptedTotal ingestRatePerSec
    activeConnector
    connectors {
      id name kind description active configured ingestEndpoint envHint
      eventsIngested ratePerSec lastPollAt lastError
    }
    gates {
      name pending leased dead done oldestPendingAgeSec processedOk processedErr
      workerRestarts activeWorkers throughputPerSec cpuBusyPct p50Ms p95Ms
      lastError { workId rawId message occurredAt }
      correlationMem { residentEvents maxResidentEvents identityBuckets adjacencyEdges isLeader }
    }
  }
}`;

const CONNECTORS_QUERY = `
query Connectors {
  connectors {
    id name kind description active configured ingestEndpoint envHint
    eventsIngested ratePerSec lastPollAt lastError
  }
}`;

const SWITCH_CONNECTOR_MUTATION = `
mutation SwitchActiveConnector($id: String!) {
  switchActiveConnector(id: $id) {
    id name kind description active configured ingestEndpoint envHint
    eventsIngested ratePerSec lastPollAt lastError
  }
}`;

const GATE_DETAIL_QUERY = `
query GateDetail($name: String!) {
  gateDetail(name: $name) {
    gate {
      name pending leased dead done oldestPendingAgeSec processedOk processedErr
      workerRestarts activeWorkers throughputPerSec cpuBusyPct p50Ms p95Ms
      lastError { workId rawId message occurredAt }
      correlationMem { residentEvents maxResidentEvents identityBuckets adjacencyEdges isLeader }
    }
    recentFailures { id rawId state attempts lastError createdAt }
  }
}`;

const TELEMETRY_SUB = `
subscription TelemetryStream {
  telemetryStream {
    sampledAt uptimeSec processCpuPct processRssBytes hostMemoryTotalBytes
    hostLoad1m hostLoad5m dbPoolSize dbPoolIdle ingestAcceptedTotal ingestRatePerSec
    activeConnector
    connectors {
      id name kind description active configured ingestEndpoint envHint
      eventsIngested ratePerSec lastPollAt lastError
    }
    gates {
      name pending leased dead done oldestPendingAgeSec processedOk processedErr
      workerRestarts activeWorkers throughputPerSec cpuBusyPct p50Ms p95Ms
      lastError { workId rawId message occurredAt }
      correlationMem { residentEvents maxResidentEvents identityBuckets adjacencyEdges isLeader }
    }
  }
}`;

const FINDING_SUB = `
subscription FindingUpdates {
  findingUpdates {
    id category title likelyCause confidence affectedServices occurrenceCount firstSeen lastSeen
  }
}`;

const params = typeof window !== 'undefined' ? new URLSearchParams(window.location.search) : null;
const isLocalHost =
  typeof window !== 'undefined' &&
  (window.location.hostname === 'localhost' || window.location.hostname === '127.0.0.1');
const API_DEFAULT =
  params?.get('brain') ||
  (isLocalHost && window.location.port !== '4000'
    ? `${window.location.protocol}//${window.location.hostname}:4000`
    : '');
const TOKEN_DEFAULT = params?.get('token') || '';
const AUTO_CONNECT =
  Boolean(API_DEFAULT && TOKEN_DEFAULT && params?.get('autoconnect') === '1');

const demo: FindingSummary[] = [
  {
    id: 'demo-01',
    title: 'Checkout latency cascade',
    category: 'Latency / dependency',
    likelyCause:
      'Demo data only — connect your ObservaLog Brain to replace this with real findings. Evidence and relationships are not fabricated.',
    confidence: 0.87,
    affectedServices: ['checkout-api', 'payment-worker', 'inventory-client'],
    evidenceEventIds: [],
    firstSeen: new Date(Date.now() - 7 * 60 * 1000).toISOString(),
    lastSeen: new Date().toISOString(),
    occurrenceCount: 48,
  },
  {
    id: 'demo-02',
    title: 'Queue consumer lag rising',
    category: 'Queue saturation',
    likelyCause: 'Illustrative demo record. Not a live diagnosis.',
    confidence: 0.63,
    affectedServices: ['order-consumer', 'queue-broker'],
    evidenceEventIds: [],
    firstSeen: new Date(Date.now() - 18 * 60 * 1000).toISOString(),
    lastSeen: new Date(Date.now() - 2 * 60 * 1000).toISOString(),
    occurrenceCount: 14,
  },
  {
    id: 'demo-03',
    title: 'Identity service intermittent failures',
    category: 'Error spike',
    likelyCause: 'Illustrative demo record. Not a live diagnosis.',
    confidence: 0.54,
    affectedServices: ['identity-api', 'session-store'],
    evidenceEventIds: [],
    firstSeen: new Date(Date.now() - 42 * 60 * 1000).toISOString(),
    lastSeen: new Date(Date.now() - 8 * 60 * 1000).toISOString(),
    occurrenceCount: 7,
  },
];

type Route =
  | { view: 'overview' }
  | { view: 'incidents' }
  | { view: 'incident'; id: string }
  | { view: 'gates' }
  | { view: 'gate'; name: string }
  | { view: 'connectors' };

function parseHash(): Route {
  const raw = (typeof window !== 'undefined' ? window.location.hash : '').replace(/^#/, '');
  if (raw.startsWith('/incidents/')) {
    const id = decodeURIComponent(raw.slice('/incidents/'.length));
    if (id) return { view: 'incident', id };
  }
  if (raw === '/incidents') return { view: 'incidents' };
  if (raw.startsWith('/gates/')) {
    const name = decodeURIComponent(raw.slice('/gates/'.length));
    if (name) return { view: 'gate', name };
  }
  if (raw === '/gates') return { view: 'gates' };
  if (raw === '/connectors') return { view: 'connectors' };
  return { view: 'overview' };
}

const fmtTime = (v?: string | null) =>
  v ? new Date(v).toLocaleTimeString([], { hour: '2-digit', minute: '2-digit', second: '2-digit' }) : '—';
const pct = (n?: number) => Math.round((n || 0) * 100);

export default function App() {
  const [route, setRoute] = useState<Route>(parseHash);
  const [base, setBase] = useState(API_DEFAULT);
  const [token, setToken] = useState(TOKEN_DEFAULT);
  const [connected, setConnected] = useState(AUTO_CONNECT);
  const [demoMode, setDemoMode] = useState(!AUTO_CONNECT);
  const [wsStatus, setWsStatus] = useState<'connecting' | 'live' | 'reconnecting' | 'error'>('connecting');

  const [page, setPage] = useState(1);
  const [pageSize, setPageSize] = useState(10);
  const [total, setTotal] = useState(demo.length);
  const [totalPages, setTotalPages] = useState(1);
  const [timeRange, setTimeRange] = useState<'all' | '24h' | '7d' | '30d' | '120d' | '4m_ago'>('all');
  const [cursor, setCursor] = useState<
    | { mode: 'page' }
    | { mode: 'after'; lastSeen: string; id: number }
    | { mode: 'before'; lastSeen: string; id: number }
  >({ mode: 'page' });
  const [pageMeta, setPageMeta] = useState<{
    totalIsApproximate: boolean;
    hasNext: boolean;
    hasPrev: boolean;
    nextCursorLastSeen?: string | null;
    nextCursorId?: number | null;
    prevCursorLastSeen?: string | null;
    prevCursorId?: number | null;
    queryMs?: number;
  }>({ totalIsApproximate: false, hasNext: false, hasPrev: false });
  const [findings, setFindings] = useState<FindingSummary[]>(demo);
  const [active, setActive] = useState<FindingSummary | null>(demo[0]);
  const [events, setEvents] = useState<CanonicalEventView[]>([]);
  const [filter, setFilter] = useState('');
  const [categoryFilter, setCategoryFilter] = useState('');
  const [last, setLast] = useState<Date | null>(null);
  const [error, setError] = useState('');

  const [incidentDetail, setIncidentDetail] = useState<FindingDetail | null>(null);
  const [detailLoading, setDetailLoading] = useState(false);
  const [telemetry, setTelemetry] = useState<SystemTelemetrySnapshot | null>(null);
  const [connectors, setConnectors] = useState<ConnectorView[]>(DEMO_CONNECTORS);
  const [switchingConnectorId, setSwitchingConnectorId] = useState<string | null>(null);
  const [latestLiveFinding, setLatestLiveFinding] = useState<FindingSummary | null>(null);
  const [gateDetail, setGateDetail] = useState<GateDetailView | null>(null);
  const historyRef = useRef<Record<string, TelemetrySample[]>>({});
  const [, setHistoryTick] = useState(0);

  useEffect(() => {
    const onHash = () => setRoute(parseHash());
    window.addEventListener('hashchange', onHash);
    return () => window.removeEventListener('hashchange', onHash);
  }, []);

  const navigate = useCallback((hash: string) => {
    window.location.hash = hash;
    setRoute(parseHash());
  }, []);

  const refreshFindings = useCallback(async () => {
    if (!connected || demoMode) return;
    const nowMs = Date.now();
    const dayMs = 86_400_000;
    let from: string | null = null;
    let to: string | null = null;
    if (timeRange === '24h') from = new Date(nowMs - dayMs).toISOString();
    else if (timeRange === '7d') from = new Date(nowMs - 7 * dayMs).toISOString();
    else if (timeRange === '30d') from = new Date(nowMs - 30 * dayMs).toISOString();
    else if (timeRange === '120d') from = new Date(nowMs - 120 * dayMs).toISOString();
    else if (timeRange === '4m_ago') {
      from = new Date(nowMs - 130 * dayMs).toISOString();
      to = new Date(nowMs - 110 * dayMs).toISOString();
    }
    try {
      const data = await graphqlRequest<{
        findings: {
          findings: FindingSummary[];
          page: number;
          pageSize: number;
          total: number;
          totalPages: number;
          totalIsApproximate?: boolean;
          hasNext?: boolean;
          hasPrev?: boolean;
          nextCursorLastSeen?: string | null;
          nextCursorId?: number | null;
          prevCursorLastSeen?: string | null;
          prevCursorId?: number | null;
          queryMs?: number;
        };
      }>(base, token, FINDINGS_QUERY, {
        page,
        pageSize,
        filter: filter.trim() || null,
        category: categoryFilter || null,
        from,
        to,
        afterLastSeen: cursor.mode === 'after' ? cursor.lastSeen : null,
        afterId: cursor.mode === 'after' ? cursor.id : null,
        beforeLastSeen: cursor.mode === 'before' ? cursor.lastSeen : null,
        beforeId: cursor.mode === 'before' ? cursor.id : null,
      });
      const res = data.findings;
      setFindings(res.findings);
      setTotal(res.total);
      setTotalPages(Math.max(1, res.totalPages));
      setPageMeta({
        totalIsApproximate: Boolean(res.totalIsApproximate),
        hasNext: Boolean(res.hasNext),
        hasPrev: Boolean(res.hasPrev),
        nextCursorLastSeen: res.nextCursorLastSeen,
        nextCursorId: res.nextCursorId,
        prevCursorLastSeen: res.prevCursorLastSeen,
        prevCursorId: res.prevCursorId,
        queryMs: res.queryMs,
      });
      setError('');
      setLast(new Date());
      setActive((prev) => {
        if (!res.findings.length) return null;
        if (prev) {
          const updated = res.findings.find((x) => String(x.id) === String(prev.id));
          if (updated) return updated;
        }
        return res.findings[0];
      });
    } catch (e) {
      setError(String(e));
    }
  }, [base, token, connected, demoMode, page, pageSize, filter, categoryFilter, timeRange, cursor]);

  const refreshTelemetry = useCallback(async () => {
    if (!connected || demoMode) return;
    try {
      const data = await graphqlRequest<{ systemTelemetry: SystemTelemetrySnapshot }>(
        base,
        token,
        TELEMETRY_QUERY,
      );
      setTelemetry(data.systemTelemetry);
      if (data.systemTelemetry.connectors?.length) {
        setConnectors(data.systemTelemetry.connectors);
      }
    } catch (e) {
      setError(String(e));
    }
  }, [base, token, connected, demoMode]);

  const refreshConnectors = useCallback(async () => {
    if (!connected || demoMode) return;
    try {
      const data = await graphqlRequest<{ connectors: ConnectorView[] }>(
        base,
        token,
        CONNECTORS_QUERY,
      );
      if (data.connectors?.length) {
        setConnectors(data.connectors);
      }
    } catch (e) {
      setError(String(e));
    }
  }, [base, token, connected, demoMode]);

  const switchConnector = useCallback(
    async (id: string) => {
      if (!connected || demoMode) return;
      setSwitchingConnectorId(id);
      try {
        const data = await graphqlRequest<{ switchActiveConnector: ConnectorView[] }>(
          base,
          token,
          SWITCH_CONNECTOR_MUTATION,
          { id },
        );
        if (data.switchActiveConnector?.length) {
          setConnectors(data.switchActiveConnector);
        }
        setError('');
      } catch (e) {
        setError(String(e));
      } finally {
        setSwitchingConnectorId(null);
      }
    },
    [base, token, connected, demoMode],
  );

  const refreshGateDetail = useCallback(
    async (name: string) => {
      if (!connected || demoMode) return;
      try {
        const data = await graphqlRequest<{ gateDetail: GateDetailView | null }>(
          base,
          token,
          GATE_DETAIL_QUERY,
          { name },
        );
        setGateDetail(data.gateDetail);
      } catch (e) {
        setError(String(e));
      }
    },
    [base, token, connected, demoMode],
  );

  // Initial query on connection or filter/page changes.
  useEffect(() => {
    if (!connected || demoMode) return;
    refreshFindings();
    refreshTelemetry();
    refreshConnectors();
  }, [connected, demoMode, refreshFindings, refreshTelemetry, refreshConnectors]);

  // Real-time WebSocket subscriptions replacing REST 5s polling.
  useEffect(() => {
    if (!connected || demoMode) return;
    const stop = subscribeGraphql<{
      telemetryStream?: SystemTelemetrySnapshot;
      findingUpdates?: FindingSummary;
    }>(
      base,
      token,
      [
        { id: 'tel', query: TELEMETRY_SUB },
        { id: 'fnd', query: FINDING_SUB },
      ],
      {
        onStatus: (st, detail) => {
          setWsStatus(st);
          if (st === 'error' && detail) setError(detail);
          if (st === 'live') setError('');
        },
        onData: ({ id, data }) => {
          if (id === 'tel' && data.telemetryStream) {
            const snap = data.telemetryStream;
            setTelemetry(snap);
            if (snap.connectors?.length) {
              setConnectors(snap.connectors);
            }
            setLast(new Date());
            const rssMb = snap.processRssBytes / (1024 * 1024);
            for (const g of snap.gates) {
              const arr = historyRef.current[g.name] || [];
              arr.push({
                ts: snap.sampledAt,
                rssMb,
                procCpuPct: snap.processCpuPct,
                throughput: g.throughputPerSec,
                cpuBusyPct: g.cpuBusyPct,
                pending: g.pending,
              });
              if (arr.length > 60) arr.shift();
              historyRef.current[g.name] = arr;
            }
            setHistoryTick((t) => (t + 1) % 100000);
          } else if (id === 'fnd' && data.findingUpdates) {
            const upd = data.findingUpdates;
            setLatestLiveFinding(upd);
            setLast(new Date());
            refreshFindings();
            if (route.view === 'incident' && String(route.id) === String(upd.id)) {
              graphqlRequest<{ finding: FindingDetail | null }>(base, token, FINDING_DETAIL_QUERY, {
                id: Number(upd.id),
              })
                .then((res) => setIncidentDetail(res.finding))
                .catch(() => {});
            }
          }
        },
      },
    );
    return stop;
  }, [connected, demoMode, base, token, refreshFindings, route]);

  // Hydrate logs for overview active card.
  useEffect(() => {
    if (!active || demoMode || !connected || !active.evidenceEventIds?.length) {
      setEvents([]);
      return;
    }
    graphqlRequest<{ logs: CanonicalEventView[] }>(base, token, LOGS_QUERY, {
      ids: active.evidenceEventIds,
    })
      .then((d) => setEvents(d.logs || []))
      .catch(() => setEvents([]));
  }, [active, base, token, connected, demoMode]);

  // Load fine-grained incident detail when viewing #/incidents/:id.
  useEffect(() => {
    if (route.view !== 'incident') return;
    if (demoMode || !connected) {
      const match = demo.find((d) => String(d.id) === route.id);
      setIncidentDetail(
        match
          ? {
              ...match,
              alternatives: [],
              cohortComparison: [],
              limitations: ['Connect Brain to inspect correlated events and cohort statistics.'],
              linkedEvents: [],
              eventLinks: [],
            }
          : null,
      );
      return;
    }
    const numId = Number(route.id);
    if (!Number.isFinite(numId)) {
      setIncidentDetail(null);
      return;
    }
    setDetailLoading(true);
    graphqlRequest<{ finding: FindingDetail | null }>(base, token, FINDING_DETAIL_QUERY, {
      id: numId,
    })
      .then((res) => setIncidentDetail(res.finding))
      .catch((e) => setError(String(e)))
      .finally(() => setDetailLoading(false));
  }, [route, base, token, connected, demoMode]);

  // Load gate failure rows when viewing #/gates/:name.
  useEffect(() => {
    if (route.view !== 'gate' || !connected || demoMode) return;
    refreshGateDetail(route.name);
  }, [route, connected, demoMode, refreshGateDetail]);

  const filteredOverview = useMemo(
    () =>
      demoMode
        ? demo.filter((f) =>
            (f.title || f.category || '').toLowerCase().includes(filter.toLowerCase()),
          )
        : findings,
    [demoMode, findings, filter],
  );

  const connect = async () => {
    const cleanBase = base.trim();
    if (!cleanBase) {
      setConnected(false);
      setError('Enter the Brain API URL (e.g. http://127.0.0.1:4000) before connecting.');
      return;
    }
    if (!/^https?:\/\//i.test(cleanBase)) {
      setConnected(false);
      setError('Brain API URL must start with http:// or https://.');
      return;
    }
    if (!token.trim()) {
      setConnected(false);
      setError('Enter the Brain read/ingest token before connecting.');
      return;
    }
    setBase(cleanBase);
    setError('');
    setConnected(true);
    setDemoMode(false);
    setPage(1);
  };

  return (
    <div className="appShell">
      <header className="topbar">
        <div className="brand">
          <span className="brandMark">◉</span>
          <span>ObservaLog</span>
          <span className="brandSub">LITE / GRAPHQL+WS</span>
        </div>

        <nav className="navTabs" aria-label="Primary workspace navigation">
          <button
            className={`navTab ${route.view === 'overview' ? 'active' : ''}`}
            onClick={() => navigate('#/')}
          >
            Overview
          </button>
          <button
            className={`navTab ${route.view === 'incidents' || route.view === 'incident' ? 'active' : ''}`}
            onClick={() => navigate('#/incidents')}
          >
            <Table2 size={13} /> Incidents ({total})
          </button>
          <button
            className={`navTab ${route.view === 'gates' || route.view === 'gate' ? 'active' : ''}`}
            onClick={() => navigate('#/gates')}
          >
            <Cpu size={13} /> Pipeline Gates
          </button>
          <button
            className={`navTab ${route.view === 'connectors' ? 'active' : ''}`}
            onClick={() => navigate('#/connectors')}
          >
            <Plug size={13} /> Connectors ({connectors.find((c) => c.active)?.id || 'k8s'})
          </button>
          <div className="gatePills">
            {GATE_NAMES.map((gName) => {
              const gs = telemetry?.gates.find((g) => g.name === gName);
              const bad = (gs?.dead || 0) > 0 || (gs?.workerRestarts || 0) > 0;
              const warn = !bad && ((gs?.pending || 0) > 25 || (gs?.oldestPendingAgeSec || 0) > 10);
              return (
                <button
                  key={gName}
                  className={`gateChip ${route.view === 'gate' && route.name === gName ? 'active' : ''}`}
                  onClick={() => navigate(`#/gates/${gName}`)}
                  title={`${gName}: pending ${gs?.pending ?? 0}, dead ${gs?.dead ?? 0}`}
                >
                  <span
                    className={`miniDot ${
                      !telemetry ? '' : bad ? 'critical' : warn ? 'warn' : 'on'
                    }`}
                  />
                  {gName}
                </button>
              );
            })}
          </div>
        </nav>

        <div className="topActions">
          <div className="streamStatus">
            <span className={`liveDot ${connected ? (wsStatus === 'live' ? 'on' : 'warn') : ''}`} />
            {connected ? `WS ${wsStatus.toUpperCase()}` : 'DEMO MODE'}
            <span className="dividerDot" />
            <span className="mono">{last ? fmtTime(last.toISOString()) : '—'}</span>
          </div>
          <button
            className="iconButton"
            onClick={() => {
              refreshFindings();
              refreshTelemetry();
              if (route.view === 'gate') refreshGateDetail(route.name);
            }}
            title="Refresh"
          >
            <RefreshCw size={15} />
          </button>
        </div>
      </header>

      <div className="appMain">
        <section className="welcomeLine">
          <div>
            <div className="overline">INCIDENT INTELLIGENCE / REALTIME GRAPHQL</div>
            <h1>Find what broke.</h1>
            <p className="sub">Follow the evidence from signal to probable cause.</p>
          </div>
          <div className="connectionForm">
            <input
              value={base}
              onChange={(e) => setBase(e.target.value)}
              placeholder="Brain API · http://localhost:4000"
            />
            <input
              value={token}
              onChange={(e) => setToken(e.target.value)}
              type="password"
              placeholder="Ingest / read token"
            />
            <HaloButton onClick={connect}>
              Connect Brain <Radio size={14} />
            </HaloButton>
          </div>
        </section>

        <div className="statusStrip">
          <span className="stripIcon">
            <Activity size={14} />
          </span>
          <span>
            {demoMode
              ? 'Preview data · not connected to a Brain'
              : 'Live GraphQL + WebSocket stream'}
          </span>
          <span className="stripDivider" />
          <span className="mono">{total} DIAGNOSES</span>
          {telemetry && (
            <>
              <span className="stripDivider" />
              <span className="mono">
                CPU {telemetry.processCpuPct.toFixed(1)}% · RSS{' '}
                {(telemetry.processRssBytes / (1024 * 1024)).toFixed(1)} MB ·{' '}
                {telemetry.ingestRatePerSec.toFixed(1)} rec/s
              </span>
            </>
          )}
          <span className="stripSpacer" />
          <span className="stripRight">
            {error && <span className="errorText">{error}</span>}
            {connected && !error && (
              <span className="healthy">
                <ShieldCheck size={13} /> streaming via /graphql/ws
              </span>
            )}
          </span>
        </div>

        {route.view === 'incidents' ? (
          <IncidentsTablePage
            findings={filteredOverview}
            page={page}
            pageSize={pageSize}
            total={total}
            totalPages={totalPages}
            totalIsApproximate={pageMeta.totalIsApproximate}
            hasNext={demoMode ? page < totalPages : pageMeta.hasNext}
            hasPrev={demoMode ? page > 1 : pageMeta.hasPrev}
            queryMs={pageMeta.queryMs}
            filter={filter}
            categoryFilter={categoryFilter}
            timeRange={timeRange}
            onFilterChange={(v) => {
              setFilter(v);
              setCursor({ mode: 'page' });
              setPage(1);
            }}
            onCategoryChange={(v) => {
              setCategoryFilter(v);
              setCursor({ mode: 'page' });
              setPage(1);
            }}
            onTimeRangeChange={(v) => {
              setTimeRange(v);
              setCursor({ mode: 'page' });
              setPage(1);
            }}
            onPrevPage={() => {
              const nextP = Math.max(1, page - 1);
              setPage(nextP);
              if (!demoMode && nextP > 1 && pageMeta.prevCursorLastSeen && pageMeta.prevCursorId != null) {
                setCursor({ mode: 'before', lastSeen: pageMeta.prevCursorLastSeen, id: pageMeta.prevCursorId });
              } else {
                setCursor({ mode: 'page' });
              }
            }}
            onNextPage={() => {
              setPage((p) => p + 1);
              if (!demoMode && pageMeta.nextCursorLastSeen && pageMeta.nextCursorId != null) {
                setCursor({ mode: 'after', lastSeen: pageMeta.nextCursorLastSeen, id: pageMeta.nextCursorId });
              }
            }}
            onPageSizeChange={(sz) => {
              setPageSize(sz);
              setCursor({ mode: 'page' });
              setPage(1);
            }}
            onSelectIncident={(id) => navigate(`#/incidents/${id}`)}
            fmtTime={fmtTime}
            pct={pct}
          />
        ) : route.view === 'incident' ? (
          <IncidentDetailPage
            detail={incidentDetail}
            loading={detailLoading}
            onBack={() => navigate('#/incidents')}
            fmtTime={fmtTime}
            pct={pct}
          />
        ) : route.view === 'gates' ? (
          <GatesOverview
            telemetry={telemetry}
            findingsCount={total}
            latestFinding={latestLiveFinding || active}
            onSelectGate={(g) => navigate(`#/gates/${g}`)}
            onSelectIncident={(id) => navigate(`#/incidents/${id}`)}
            onOpenIncidents={() => navigate('#/incidents')}
          />
        ) : route.view === 'gate' ? (
          <GateDetailPage
            gateName={route.name}
            telemetry={telemetry}
            detail={gateDetail}
            history={historyRef.current[route.name] || []}
            onBack={() => navigate('#/gates')}
            onSelectGate={(g) => navigate(`#/gates/${g}`)}
            onRefresh={() => refreshGateDetail(route.name)}
            fmtTime={fmtTime}
          />
        ) : route.view === 'connectors' ? (
          <ConnectorsPage
            connectors={connectors}
            connected={connected && !demoMode}
            switchingId={switchingConnectorId}
            onSwitchConnector={switchConnector}
            onRefresh={refreshConnectors}
            fmtTime={fmtTime}
          />
        ) : (
          <>
            <section className="homeConnectorStrip" aria-label="Ingest connectors">
              <div className="homeConnectorHead">
                <div className="homeConnectorTitle">
                  <PlugZap size={14} />
                  <strong>Active Connector (Single-Active Engine)</strong>
                  <span className="homeConnectorSub mono">
                    Backend env configured · {connectors.find((c) => c.active)?.name || 'Kubernetes / Fluent Bit'} active
                  </span>
                </div>
                <button className="linkInline" onClick={() => navigate('#/connectors')}>
                  Connectors page →
                </button>
              </div>
              <div className="homeConnectorGrid">
                {connectors.map((c) => (
                  <div
                    key={c.id}
                    data-testid={`home-connector-${c.id}`}
                    className={`homeConnectorPill ${c.active ? 'active' : ''}`}
                  >
                    <div className="homeConnectorPillTop">
                      <strong>{c.name}</strong>
                      <span className={`connectorStateBadge ${c.active ? 'active' : 'standby'}`}>
                        {c.active ? 'ACTIVE' : 'STANDBY'}
                      </span>
                    </div>
                    <div className="homeConnectorMeta mono">
                      <span>{c.ingestEndpoint}</span>
                      <span>{c.eventsIngested.toLocaleString()} ev</span>
                    </div>
                    {!c.active && (
                      <button
                        className="connectorMiniBtn"
                        disabled={!connected || demoMode || switchingConnectorId !== null}
                        onClick={() => switchConnector(c.id)}
                      >
                        {!connected || demoMode
                          ? 'Connect to switch'
                          : switchingConnectorId === c.id
                            ? 'Switching…'
                            : 'Switch Active'}
                      </button>
                    )}
                  </div>
                ))}
              </div>
            </section>

            <div className="workspace">
            <div className="focusColumn">
              <div className="sectionHeader">
                <span className="sectionNumber">A</span>
                <h2>Current diagnosis</h2>
                {active && !demoMode && (
                  <button
                    className="linkInline"
                    onClick={() => navigate(`#/incidents/${active.id}`)}
                  >
                    Open fine-grained details →
                  </button>
                )}
                <span className="sectionNote">HIGHEST PRIORITY</span>
              </div>
              <AnimatePresence mode="wait">
                {active ? (
                  <motion.article
                    key={String(active.id)}
                    initial={{ opacity: 0, y: 8 }}
                    animate={{ opacity: 1, y: 0 }}
                    exit={{ opacity: 0 }}
                    transition={{ duration: 0.22 }}
                    className="incidentCard"
                  >
                    <div className="incidentTop">
                      <span className="severity">
                        <AlertTriangle size={13} /> SUSPECTED INCIDENT
                      </span>
                      <span className="incidentId">#{active.id}</span>
                    </div>
                    <h2 className="incidentTitle">
                      {active.title || active.category || 'Untitled diagnosis'}
                    </h2>
                    <p className="causeText">
                      {active.likelyCause ||
                        'Cause not established yet. Evidence is still being evaluated.'}
                    </p>
                    <div className="metricRow">
                      <div className="metric">
                        <span className="metricLabel">CONFIDENCE</span>
                        <div className="confidenceVal">
                          {pct(active.confidence)}
                          <small>%</small>
                        </div>
                        <div className="confidenceBar">
                          <span style={{ width: `${pct(active.confidence)}%` }} />
                        </div>
                      </div>
                      <div className="metric">
                        <span className="metricLabel">AFFECTED SERVICES</span>
                        <div className="metricVal">
                          {active.affectedServices?.length || 0}
                          <small> services</small>
                        </div>
                      </div>
                      <div className="metric">
                        <span className="metricLabel">OCCURRENCES</span>
                        <div className="metricVal">{active.occurrenceCount || '—'}</div>
                      </div>
                    </div>
                    <div className="cardBottom">
                      <div className="timeInfo">
                        <Clock3 size={13} /> First seen {fmtTime(active.firstSeen)}
                      </div>
                      <span className="stateChip">{active.category || 'OPEN'}</span>
                    </div>
                  </motion.article>
                ) : (
                  <div className="emptyState">
                    <AlertTriangle />
                    <h3>No diagnosis available</h3>
                    <p>Connect to a Brain to see findings.</p>
                  </div>
                )}
              </AnimatePresence>

              <div className="sectionHeader topologyHead">
                <span className="sectionNumber">B</span>
                <h2>Service topology</h2>
                <span className="sectionNote">IMPACT MAP / LAZY CHUNK</span>
              </div>
              <div className="topologyPanel">
                <div className="topologyTop">
                  <span className="topologyLabel">
                    <GitBranch size={14} /> Affected-service cluster
                  </span>
                  <span className="topologyHint">Nodes reflect finding metadata</span>
                </div>
                <Suspense fallback={<div className="emptyTopology">Loading service topology…</div>}>
                  <ServiceTopology services={active?.affectedServices} />
                </Suspense>
                <div className="topologyFooter">
                  <span>
                    <i className="nodeLegend primary" />
                    Primary service (listed first)
                  </span>
                  <span>
                    <i className="nodeLegend affected" />
                    Affected services
                  </span>
                  <span className="topologyDisclaimer">
                    No dependency inference is drawn from this list.
                  </span>
                </div>
              </div>

              <div className="sectionHeader evidenceHead">
                <span className="sectionNumber">C</span>
                <h2>Evidence trail</h2>
                <span className="sectionNote">LINKED EVENT RECORDS</span>
              </div>
              <div className="evidencePanel">
                <div className="evidenceSummary">
                  <div>
                    <span className="metricLabel">PRIMARY EVENT</span>
                    <strong>{active?.primaryEventId ?? '—'}</strong>
                  </div>
                  <div>
                    <span className="metricLabel">LINKED EVENTS</span>
                    <strong>{active?.evidenceEventIds?.length || 0}</strong>
                  </div>
                  <div>
                    <span className="metricLabel">LAST OBSERVED</span>
                    <strong>{fmtTime(active?.lastSeen)}</strong>
                  </div>
                </div>
                {events.length ? (
                  <div className="logList">
                    {events.map((ev) => (
                      <div className="logRow" key={ev.id}>
                        <span className="logTime">{fmtTime(ev.observedAt)}</span>
                        <span className="logService">{ev.service || 'unknown'}</span>
                        <span className="logMessage">
                          {ev.message || ev.errorCode || ev.outcome || '(event)'}
                        </span>
                      </div>
                    ))}
                  </div>
                ) : (
                  <div className="noEvidence">
                    <TerminalSquare size={15} />
                    {demoMode
                      ? 'Demo issue has no event references.'
                      : 'No event records returned for this diagnosis.'}
                  </div>
                )}
              </div>
            </div>

            <aside className="historyColumn">
              <div className="historyHeader">
                <div className="sectionHeader">
                  <span className="sectionNumber">E</span>
                  <h2>Diagnosis history</h2>
                </div>
                <button className="linkInline" onClick={() => navigate('#/incidents')}>
                  Table view →
                </button>
              </div>
              <div className="historySearch">
                <Search size={14} />
                <input
                  value={filter}
                  onChange={(e) => {
                    setFilter(e.target.value);
                    setPage(1);
                  }}
                  placeholder="Filter diagnoses…"
                />
              </div>
              <div className="diagnosisList">
                <AnimatePresence>
                  {filteredOverview.map((f, i) => (
                    <motion.button
                      key={String(f.id)}
                      className={`diagnosisItem ${String(active?.id) === String(f.id) ? 'selected' : ''}`}
                      onClick={() => setActive(f)}
                      initial={{ opacity: 0, x: 8 }}
                      animate={{ opacity: 1, x: 0 }}
                      transition={{ delay: Math.min(i * 0.025, 0.2) }}
                    >
                      <span className="itemTop">
                        <span className="itemSeverity" />
                        <span className="itemCategory">{f.category || 'INCIDENT'}</span>
                        <span className="itemConfidence">{pct(f.confidence)}%</span>
                      </span>
                      <span className="itemTitle">{f.title || 'Untitled finding'}</span>
                      <span className="itemBottom">
                        <span>{(f.affectedServices || []).length} services</span>
                        <span>{fmtTime(f.lastSeen)}</span>
                      </span>
                    </motion.button>
                  ))}
                </AnimatePresence>
                {filteredOverview.length === 0 && (
                  <div className="noHistory">No diagnoses match.</div>
                )}
              </div>
              <div className="historyPager">
                <button onClick={() => setPage((p) => Math.max(1, p - 1))} disabled={page <= 1}>
                  <ChevronLeft size={14} /> Previous
                </button>
                <span>
                  {page} <small>/</small> {totalPages}
                </span>
                <button
                  onClick={() => setPage((p) => Math.min(totalPages, p + 1))}
                  disabled={page >= totalPages}
                >
                  Next <ChevronRight size={14} />
                </button>
              </div>
              <div className="historyFoot">
                <span>Newest first</span>
                <span>·</span>
                <span>WebSocket live</span>
              </div>
            </aside>
            </div>
          </>
        )}

        <footer className="appFooter">
          <span>ObservaLog Lite · Forensic Diagnosis</span>
          <span>Evidence before assumptions.</span>
        </footer>
      </div>
    </div>
  );
}
