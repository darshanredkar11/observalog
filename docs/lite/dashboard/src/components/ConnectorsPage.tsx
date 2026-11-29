import { AlertTriangle, CheckCircle2, Lock, PlugZap, Radio, RefreshCw } from 'lucide-react';
import type { ConnectorView } from '../types';

export const DEMO_CONNECTORS: ConnectorView[] = [
  {
    id: 'kubernetes_fluentbit',
    name: 'Kubernetes / Fluent Bit',
    kind: 'push',
    description:
      'Collects pod stdout, Kubernetes annotations, and multi-format JSON/text logs shipped from Fluent Bit.',
    active: true,
    configured: true,
    ingestEndpoint: 'POST /ingest/raw',
    envHint: 'LITE_INGEST_TOKEN',
    eventsIngested: 0,
    ratePerSec: 0,
    lastPollAt: null,
    lastError: null,
  },
  {
    id: 'prometheus',
    name: 'Prometheus / Alertmanager',
    kind: 'push+pull',
    description:
      'Ingests Alertmanager webhook alerts and optionally polls PromQL firing alert/rule queries via backend env.',
    active: false,
    configured: true,
    ingestEndpoint: 'POST /ingest/prometheus/alerts',
    envHint: 'LITE_PROMETHEUS_URL, LITE_PROMETHEUS_QUERY',
    eventsIngested: 0,
    ratePerSec: 0,
    lastPollAt: null,
    lastError: null,
  },
  {
    id: 'splunk',
    name: 'Splunk HEC / Search',
    kind: 'push+pull',
    description:
      'Accepts Splunk HTTP Event Collector payloads and optionally polls Splunk REST saved searches via backend env.',
    active: false,
    configured: true,
    ingestEndpoint: 'POST /ingest/splunk/hec',
    envHint: 'LITE_SPLUNK_URL, LITE_SPLUNK_TOKEN, LITE_SPLUNK_QUERY',
    eventsIngested: 0,
    ratePerSec: 0,
    lastPollAt: null,
    lastError: null,
  },
  {
    id: 'otlp_http',
    name: 'OpenTelemetry OTLP / HTTP',
    kind: 'push',
    description:
      'Normalizes OTLP ExportLogsServiceRequest JSON batches including traceId, spanId, and resource attributes.',
    active: false,
    configured: true,
    ingestEndpoint: 'POST /ingest/otlp/v1/logs',
    envHint: 'LITE_INGEST_TOKEN',
    eventsIngested: 0,
    ratePerSec: 0,
    lastPollAt: null,
    lastError: null,
  },
  {
    id: 'generic_webhook',
    name: 'Generic Webhook / Poller',
    kind: 'push+pull',
    description:
      'Ingests arbitrary vendor JSON webhooks or polls an external JSON status/log feed configured in backend env.',
    active: false,
    configured: true,
    ingestEndpoint: 'POST /ingest/webhook/{name}',
    envHint: 'LITE_WEBHOOK_POLL_URL, LITE_WEBHOOK_POLL_HEADER',
    eventsIngested: 0,
    ratePerSec: 0,
    lastPollAt: null,
    lastError: null,
  },
];

type Props = {
  connectors: ConnectorView[];
  connected: boolean;
  switchingId: string | null;
  onSwitchConnector: (id: string) => void;
  onRefresh: () => void;
  fmtTime: (v?: string | null) => string;
};

export default function ConnectorsPage({
  connectors,
  connected,
  switchingId,
  onSwitchConnector,
  onRefresh,
  fmtTime,
}: Props) {
  const active = connectors.find((c) => c.active);

  return (
    <div className="detailStack">
      <div className="tableToolbar">
        <div>
          <div className="overline">INGEST CONNECTORS · SINGLE ACTIVE ENGINE</div>
          <h2 className="pageTitle">Connectors &amp; Active Source</h2>
        </div>
        <button className="backLink" onClick={onRefresh}>
          <RefreshCw size={13} /> Refresh Connectors
        </button>
      </div>

      <div className="connectorPolicyBanner">
        <Lock size={14} />
        <span>
          <strong>Backend-configured only (no UI config or credentials).</strong> Strict
          single-active enforcement is enabled: only{' '}
          <strong className="mono">{active?.id || 'kubernetes_fluentbit'}</strong> accepts ingest
          and pull jobs right now; inactive endpoints return <code className="mono">409 Conflict</code>.
        </span>
      </div>

      <div className="connectorCardGrid">
        {connectors.map((c) => {
          const isSwitching = switchingId === c.id;
          return (
            <article
              key={c.id}
              data-testid={`connector-card-${c.id}`}
              className={`connectorCard ${c.active ? 'active' : 'standby'}`}
            >
              <div className="connectorCardTop">
                <div>
                  <span className="overline mono">{c.kind.toUpperCase()}</span>
                  <h3>{c.name}</h3>
                </div>
                <span className={`connectorStateBadge ${c.active ? 'active' : 'standby'}`}>
                  {c.active ? (
                    <>
                      <Radio size={12} /> ACTIVE
                    </>
                  ) : (
                    'STANDBY'
                  )}
                </span>
              </div>

              <p className="connectorDesc">{c.description}</p>

              <div className="connectorMetaBlock">
                <div className="connectorMetaRow">
                  <span className="metricLabel">ENDPOINT</span>
                  <code className="mono connectorCode">{c.ingestEndpoint}</code>
                </div>
                <div className="connectorMetaRow">
                  <span className="metricLabel">BACKEND ENV</span>
                  <code className="mono connectorCode">{c.envHint}</code>
                </div>
              </div>

              <div className="gateMetricsGrid">
                <div>
                  <span className="metricLabel">EVENTS INGESTED</span>
                  <div className="mono strongVal">{c.eventsIngested.toLocaleString()}</div>
                </div>
                <div>
                  <span className="metricLabel">RATE</span>
                  <div className="mono strongVal">{c.ratePerSec.toFixed(1)} ev/s</div>
                </div>
              </div>

              {c.lastError && (
                <div className="gateErrBanner">
                  <AlertTriangle size={13} />
                  <span>{c.lastError}</span>
                </div>
              )}

              <div className="connectorCardFoot">
                <span className="mono mutedFoot">
                  Last activity: {c.lastPollAt ? fmtTime(c.lastPollAt) : '—'}
                </span>
                {c.active ? (
                  <span className="connectorActivePill">
                    <CheckCircle2 size={13} /> Currently Active
                  </span>
                ) : (
                  <button
                    className="switchConnectorBtn"
                    disabled={!connected || switchingId !== null}
                    onClick={() => onSwitchConnector(c.id)}
                  >
                    <PlugZap size={13} />{' '}
                    {!connected
                      ? 'Connect Brain to Switch'
                      : isSwitching
                        ? 'Switching…'
                        : 'Switch Active Connector'}
                  </button>
                )}
              </div>
            </article>
          );
        })}
      </div>
    </div>
  );
}
