import { lazy, Suspense } from 'react';
import { AlertTriangle, ArrowLeft, Clock3, GitBranch, Layers, TerminalSquare } from 'lucide-react';
import type { FindingDetail } from '../types';

const ServiceTopology = lazy(() => import('./ServiceTopology'));

type Props = {
  detail: FindingDetail | null;
  loading: boolean;
  onBack: () => void;
  fmtTime: (v?: string) => string;
  pct: (n?: number) => number;
};

export default function IncidentDetailPage({ detail, loading, onBack, fmtTime, pct }: Props) {
  if (loading && !detail) {
    return (
      <section className="pagePanel">
        <button className="backLink" onClick={onBack}>
          <ArrowLeft size={14} /> Back to Reported Incidents
        </button>
        <div className="emptyState">Loading fine-grained incident forensics…</div>
      </section>
    );
  }

  if (!detail) {
    return (
      <section className="pagePanel">
        <button className="backLink" onClick={onBack}>
          <ArrowLeft size={14} /> Back to Reported Incidents
        </button>
        <div className="emptyState">
          <AlertTriangle />
          <h3>Incident not found</h3>
          <p>Select a finding from the Reported Incidents table.</p>
        </div>
      </section>
    );
  }

  return (
    <section className="detailView">
      <div className="detailNav">
        <button className="backLink" onClick={onBack}>
          <ArrowLeft size={14} /> Back to Reported Incidents
        </button>
        <span className="mono">{detail.incidentKey}</span>
      </div>

      <article className="incidentCard">
        <div className="incidentTop">
          <span className="severity">
            <AlertTriangle size={13} /> {detail.category || 'INCIDENT'}
          </span>
          <span className="incidentId">#{detail.id}</span>
        </div>
        <h2 className="incidentTitle">{detail.title}</h2>
        <p className="causeText">{detail.likelyCause}</p>

        <div className="metricRow">
          <div className="metric">
            <span className="metricLabel">CONFIDENCE</span>
            <div className="confidenceVal">
              {pct(detail.confidence)}
              <small>%</small>
            </div>
            <div className="confidenceBar">
              <span style={{ width: `${pct(detail.confidence)}%` }} />
            </div>
          </div>
          <div className="metric">
            <span className="metricLabel">OCCURRENCES</span>
            <div className="metricVal">{detail.occurrenceCount ?? 1}</div>
          </div>
          <div className="metric">
            <span className="metricLabel">PRIMARY / TRIGGER EVENT</span>
            <div className="metricVal mono">
              #{detail.primaryEventId ?? '—'}
              {detail.triggerEventId ? <small> / #{detail.triggerEventId}</small> : null}
            </div>
          </div>
          <div className="metric">
            <span className="metricLabel">WINDOW</span>
            <div className="timeInfo">
              <Clock3 size={13} /> {fmtTime(detail.firstSeen)} → {fmtTime(detail.lastSeen)}
            </div>
          </div>
        </div>
      </article>

      <div className="detailGrid">
        <div className="topologyPanel">
          <div className="topologyTop">
            <span className="topologyLabel">
              <GitBranch size={14} /> Affected-Service Topology
            </span>
            <span className="topologyHint">Lazy-loaded service map</span>
          </div>
          <Suspense fallback={<div className="emptyTopology">Loading topology…</div>}>
            <ServiceTopology services={detail.affectedServices} />
          </Suspense>
        </div>

        <div className="evidencePanel">
          <div className="topologyTop">
            <span className="topologyLabel">
              <Layers size={14} /> Cohort Comparison
            </span>
            <span className="topologyHint">
              {detail.cohortInterpretation || '±5 min same-service cohort window'}
            </span>
          </div>
          {detail.cohortComparison.length ? (
            <div className="tableWrapper compact">
              <table className="dataTable">
                <thead>
                  <tr>
                    <th>Instance</th>
                    <th>Version</th>
                    <th>Tenant</th>
                    <th>Failures</th>
                    <th>Total</th>
                    <th>Fail Rate</th>
                  </tr>
                </thead>
                <tbody>
                  {detail.cohortComparison.map((c, idx) => {
                    const rate = c.total > 0 ? Math.round((c.failures / c.total) * 100) : 0;
                    return (
                      <tr key={idx}>
                        <td className="mono">{c.instance || '—'}</td>
                        <td className="mono">{c.version || '—'}</td>
                        <td className="mono">{c.tenantId || '—'}</td>
                        <td className="mono">{c.failures}</td>
                        <td className="mono">{c.total}</td>
                        <td className="mono">{rate}%</td>
                      </tr>
                    );
                  })}
                </tbody>
              </table>
            </div>
          ) : (
            <div className="noEvidence">No cohort comparison data on this finding.</div>
          )}
        </div>
      </div>

      <div className="evidencePanel">
        <div className="topologyTop">
          <span className="topologyLabel">
            <TerminalSquare size={14} /> Linked Event Forensics ({detail.linkedEvents.length})
          </span>
          <span className="topologyHint">{detail.eventLinks.length} correlation edge(s)</span>
        </div>

        {detail.eventLinks.length > 0 && (
          <div className="edgeStrip">
            {detail.eventLinks.map((lnk, idx) => (
              <span key={idx} className="edgeChip mono">
                #{lnk.eventA} ↔ #{lnk.eventB} · {lnk.relationType} ({Math.round(lnk.confidence * 100)}%)
              </span>
            ))}
          </div>
        )}

        {detail.linkedEvents.length ? (
          <div className="tableWrapper">
            <table className="dataTable">
              <thead>
                <tr>
                  <th>Event</th>
                  <th>Timestamp</th>
                  <th>Service / Instance</th>
                  <th>Severity</th>
                  <th>Error Code</th>
                  <th>Trace / Span / Tenant</th>
                  <th>Duration</th>
                  <th>Quality Flags</th>
                  <th>Message & Raw</th>
                </tr>
              </thead>
              <tbody>
                {detail.linkedEvents.map((ev) => (
                  <tr key={ev.id}>
                    <th className="mono">#{ev.id}</th>
                    <td className="mono">{fmtTime(ev.eventTs || ev.observedAt)}</td>
                    <td>
                      <strong>{ev.service || 'unknown'}</strong>
                      <span className="cellSub mono">{ev.instance || ev.version || '—'}</span>
                    </td>
                    <td className="mono">{ev.severity || '—'}</td>
                    <td className="mono">{ev.errorCode || ev.outcome || '—'}</td>
                    <td className="mono">
                      <div>{ev.traceId || 'no-trace'}</div>
                      <span className="cellSub">
                        {ev.spanId || '—'}
                        {ev.parentSpanId ? ` ← ${ev.parentSpanId}` : ''} · {ev.tenantId || '—'}
                      </span>
                    </td>
                    <td className="mono">
                      {ev.durationMs != null ? `${Math.round(ev.durationMs)} ms` : '—'}
                    </td>
                    <td>
                      <div className="pillList">
                        {(ev.qualityFlags || []).map((flag) => (
                          <span key={flag} className="svcPill">
                            {flag}
                          </span>
                        ))}
                      </div>
                    </td>
                    <td>
                      <div>{ev.message || '—'}</div>
                      {ev.canonicalJson && (
                        <details className="rawToggle">
                          <summary>Canonical JSON</summary>
                          <pre className="jsonPre">{ev.canonicalJson}</pre>
                        </details>
                      )}
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        ) : (
          <div className="noEvidence">No hydrated events linked to this finding.</div>
        )}
      </div>

      {(detail.alternatives.length > 0 || detail.limitations.length > 0) && (
        <div className="reasonPanel">
          <div className="reasonHeader">
            <h2>Alternatives & Limitations</h2>
          </div>
          {detail.alternatives.length > 0 && (
            <div className="alternatives">
              <strong>Alternatives to consider</strong>
              {detail.alternatives.map((alt, i) => (
                <p key={i}>{alt}</p>
              ))}
            </div>
          )}
          {detail.limitations.length > 0 && (
            <div className="alternatives quiet">
              <strong>Analytical boundaries</strong>
              {detail.limitations.map((lim, i) => (
                <p key={i}>{lim}</p>
              ))}
            </div>
          )}
        </div>
      )}
    </section>
  );
}
