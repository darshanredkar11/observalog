import { AlertOctagon, ArrowLeft, Cpu, RefreshCw } from 'lucide-react';
import type { GateDetailView, GateSnapshot, SystemTelemetrySnapshot } from '../types';

export type TelemetrySample = {
  ts: string;
  rssMb: number;
  procCpuPct: number;
  throughput: number;
  cpuBusyPct: number;
  pending: number;
};

type Props = {
  gateName: string;
  telemetry: SystemTelemetrySnapshot | null;
  detail: GateDetailView | null;
  history: TelemetrySample[];
  onBack: () => void;
  onSelectGate: (name: string) => void;
  onRefresh: () => void;
  fmtTime: (v?: string) => string;
};

const GATE_ORDER = ['normalize', 'quality', 'correlate', 'detect', 'reason'];

function Sparkline({
  values,
  color,
  unit,
  label,
}: {
  values: number[];
  color: string;
  unit: string;
  label: string;
}) {
  const maxVal = Math.max(1, ...values);
  const latest = values.length ? values[values.length - 1] : 0;
  const pts = values
    .map((v, i) => {
      const x = values.length > 1 ? (i / (values.length - 1)) * 220 : 220;
      const y = 44 - (v / maxVal) * 38;
      return `${x.toFixed(1)},${y.toFixed(1)}`;
    })
    .join(' ');

  return (
    <div className="sysCard">
      <span className="metricLabel">{label}</span>
      <div className="metricVal mono">
        {latest.toFixed(1)}
        <small> {unit}</small>
      </div>
      <svg viewBox="0 0 220 48" className="sparkSvg" aria-label={label}>
        <polyline
          fill="none"
          stroke={color}
          strokeWidth="2"
          strokeLinecap="round"
          strokeLinejoin="round"
          points={pts || '0,44 220,44'}
        />
      </svg>
    </div>
  );
}

export default function GateDetailPage({
  gateName,
  telemetry,
  detail,
  history,
  onBack,
  onSelectGate,
  onRefresh,
  fmtTime,
}: Props) {
  const liveGate: GateSnapshot | undefined =
    telemetry?.gates.find((g) => g.name === gateName) || detail?.gate;

  const cpuSeries = history.map((h) => h.cpuBusyPct);
  const thrSeries = history.map((h) => h.throughput);
  const qSeries = history.map((h) => h.pending);
  const rssSeries = history.map((h) => h.rssMb);

  return (
    <section className="detailView">
      <div className="detailNav">
        <button className="backLink" onClick={onBack}>
          <ArrowLeft size={14} /> All Pipeline Gates
        </button>
        <div className="gateSwitchRow">
          {GATE_ORDER.map((g) => (
            <button
              key={g}
              className={`navPill ${g === gateName ? 'active' : ''}`}
              onClick={() => onSelectGate(g)}
            >
              {g}
            </button>
          ))}
          <button className="iconButton" onClick={onRefresh} title="Refresh gate failure log">
            <RefreshCw size={14} />
          </button>
        </div>
      </div>

      {!liveGate ? (
        <div className="emptyState">
          <Cpu />
          <h3>Gate &ldquo;{gateName}&rdquo; unavailable</h3>
          <p>Connect to Brain or pick one of the 5 pipeline stages above.</p>
        </div>
      ) : (
        <>
          <article className="incidentCard">
            <div className="incidentTop">
              <span className="severity">
                <Cpu size={13} /> GATE STAGE · {liveGate.name.toUpperCase()}
              </span>
              <span className="mono">Active workers: {liveGate.activeWorkers}</span>
            </div>
            <h2 className="incidentTitle">{liveGate.name} worker telemetry</h2>
            <div className="metricRow wrapMetrics">
              <div className="metric">
                <span className="metricLabel">PENDING / LEASED / DEAD</span>
                <div className="metricVal mono">
                  {liveGate.pending} / {liveGate.leased} /{' '}
                  <span className={liveGate.dead > 0 ? 'errorText' : ''}>{liveGate.dead}</span>
                </div>
              </div>
              <div className="metric">
                <span className="metricLabel">PROCESSED OK / ERR</span>
                <div className="metricVal mono">
                  {liveGate.processedOk.toLocaleString()} / {liveGate.processedErr}
                </div>
              </div>
              <div className="metric">
                <span className="metricLabel">LATENCY P50 / P95</span>
                <div className="metricVal mono">
                  {liveGate.p50Ms.toFixed(2)} / {liveGate.p95Ms.toFixed(2)} <small>ms</small>
                </div>
              </div>
              <div className="metric">
                <span className="metricLabel">OLDEST PENDING AGE</span>
                <div className="metricVal mono">
                  {liveGate.oldestPendingAgeSec.toFixed(1)} <small>s</small>
                </div>
              </div>
              <div className="metric">
                <span className="metricLabel">RESTARTS</span>
                <div className="metricVal mono">{liveGate.workerRestarts}</div>
              </div>
            </div>
          </article>

          <div className="sysGrid">
            <Sparkline label="GATE CPU BUSY %" values={cpuSeries} unit="%" color="#315dbe" />
            <Sparkline label="THROUGHPUT" values={thrSeries} unit="/s" color="#166534" />
            <Sparkline label="PENDING QUEUE DEPTH" values={qSeries} unit="items" color="#b45309" />
            <Sparkline label="BRAIN PROCESS RSS" values={rssSeries} unit="MB" color="#475569" />
          </div>

          {liveGate.correlationMem && (
            <div className="evidencePanel">
              <div className="topologyTop">
                <span className="topologyLabel">Correlation Bounded Memory Engine</span>
                <span className="mono">
                  Leader lock: {liveGate.correlationMem.isLeader ? 'ACQUIRED' : 'STANDBY'}
                </span>
              </div>
              <div className="evidenceSummary">
                <div>
                  <span className="metricLabel">RESIDENT EVENTS</span>
                  <strong>
                    {liveGate.correlationMem.residentEvents.toLocaleString()} /{' '}
                    {liveGate.correlationMem.maxResidentEvents.toLocaleString()}
                  </strong>
                </div>
                <div>
                  <span className="metricLabel">IDENTITY BUCKETS</span>
                  <strong>{liveGate.correlationMem.identityBuckets.toLocaleString()}</strong>
                </div>
                <div>
                  <span className="metricLabel">ADJACENCY EDGES</span>
                  <strong>{liveGate.correlationMem.adjacencyEdges.toLocaleString()}</strong>
                </div>
              </div>
            </div>
          )}

          {liveGate.lastError && (
            <div className="gateErrBanner mono">
              <AlertOctagon size={14} /> Latest in-memory error (#{liveGate.lastError.workId} ·{' '}
              {liveGate.lastError.rawId} @ {fmtTime(liveGate.lastError.occurredAt)}):{' '}
              {liveGate.lastError.message}
            </div>
          )}

          <div className="evidencePanel">
            <div className="topologyTop">
              <span className="topologyLabel">
                Failing, Dead & Active Queue Items ({detail?.recentFailures.length ?? 0})
              </span>
              <span className="topologyHint">lite_gate_work failures & pending items</span>
            </div>
            {detail?.recentFailures.length ? (
              <div className="tableWrapper">
                <table className="dataTable">
                  <thead>
                    <tr>
                      <th>Work ID</th>
                      <th>Raw Record ID</th>
                      <th>State</th>
                      <th>Attempts</th>
                      <th>Created</th>
                      <th>Last Error</th>
                    </tr>
                  </thead>
                  <tbody>
                    {detail.recentFailures.map((item) => (
                      <tr key={item.id}>
                        <th className="mono">#{item.id}</th>
                        <td className="mono">{item.rawId}</td>
                        <td>
                          <span className={`catBadge state-${item.state}`}>{item.state}</span>
                        </td>
                        <td className="mono">{item.attempts}</td>
                        <td className="mono">{fmtTime(item.createdAt)}</td>
                        <td className="mono errorText">{item.lastError || '—'}</td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            ) : (
              <div className="noEvidence">No dead or failing items recorded for {gateName}.</div>
            )}
          </div>
        </>
      )}
    </section>
  );
}
