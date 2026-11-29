import { useState } from 'react';
import {
  Activity,
  AlertOctagon,
  ArrowUpRight,
  CheckCircle2,
  Cpu,
  Database,
  FileText,
  HardDrive,
  Sparkles,
} from 'lucide-react';
import type { FindingSummary, GateSnapshot, SystemTelemetrySnapshot } from '../types';

type Props = {
  telemetry: SystemTelemetrySnapshot | null;
  findingsCount: number;
  latestFinding: FindingSummary | null;
  onSelectGate: (gateName: string) => void;
  onSelectIncident: (id: string | number) => void;
  onOpenIncidents: () => void;
};

const fmtMb = (bytes?: number) => ((bytes || 0) / (1024 * 1024)).toFixed(1);
const fmtGb = (bytes?: number) => ((bytes || 0) / (1024 * 1024 * 1024)).toFixed(1);

function gateHealth(gate: GateSnapshot): 'healthy' | 'warn' | 'critical' {
  if (gate.dead > 0 || gate.workerRestarts > 0) return 'critical';
  if (gate.pending > 25 || gate.oldestPendingAgeSec > 10) return 'warn';
  return 'healthy';
}

function PipeConnector({ active, rate }: { active: boolean; rate: number }) {
  const durationSec = Math.max(0.45, Math.min(2.4, 2.0 / Math.max(0.4, rate))).toFixed(2);
  return (
    <div className={`pipeConn ${active ? 'active' : ''}`} aria-hidden="true">
      <svg viewBox="0 0 64 24" className="pipeSvg">
        <line x1="2" y1="12" x2="58" y2="12" className="pipeTrack" />
        <line
          x1="2"
          y1="12"
          x2="58"
          y2="12"
          className="pipeFlowLine"
          style={{ animationDuration: `${durationSec}s` }}
        />
        {active && (
          <circle r="3.5" cy="12" className="pipePacket" style={{ animationDuration: `${durationSec}s` }} />
        )}
        <polyline points="52,7 59,12 52,17" className="pipeArrow" />
      </svg>
    </div>
  );
}

export default function GatesOverview({
  telemetry,
  findingsCount,
  latestFinding,
  onSelectGate,
  onSelectIncident,
  onOpenIncidents,
}: Props) {
  const [simulateFlow, setSimulateFlow] = useState(false);

  if (!telemetry) {
    return (
      <section className="pagePanel">
        <div className="emptyState">
          <Activity />
          <h3>Waiting for Brain telemetry</h3>
          <p>Connect to an ObservaLog Brain to stream live CPU, memory, and per-gate load metrics.</p>
        </div>
      </section>
    );
  }

  const anyLiveFlow =
    simulateFlow ||
    telemetry.ingestRatePerSec > 0 ||
    telemetry.gates.some((g) => g.throughputPerSec > 0 || g.activeWorkers > 0 || g.pending > 0);

  return (
    <section className="detailView">
      <div className="pageHeaderBar">
        <div>
          <div className="overline">PIPELINE TELEMETRY / REALTIME</div>
          <h2 className="pageTitle">Brain Resource Utilization &amp; Pipeline Gates</h2>
        </div>
        <div className="tableToolbar">
          <button
            type="button"
            className={`navTab ${simulateFlow ? 'active' : ''}`}
            onClick={() => setSimulateFlow((v) => !v)}
          >
            <Sparkles size={13} /> {simulateFlow ? 'Previewing Flow Pulse' : 'Boost Visual Pulse'}
          </button>
          <span className="mono">Uptime {telemetry.uptimeSec}s · 1s WS telemetry</span>
        </div>
      </div>

      {/* Live Animated Pipeline Simulation: Logs Collected -> 5 Gates -> Diagnosis Done */}
      <div className="pagePanel flowSimPanel">
        <div className="topologyTop">
          <span className="topologyLabel">
            <Activity size={14} /> Live Pipeline Simulation (Logs Collected → Diagnosis Done)
          </span>
          <span className="topologyHint">
            {anyLiveFlow ? 'Streaming packets driven by live WebSocket metrics' : 'Pipeline idle'}
          </span>
        </div>

        <div className="pipelineFlowRow" role="region" aria-label="Realtime pipeline simulation">
          <div className={`stageNode stage-ingest ${telemetry.ingestRatePerSec > 0 || simulateFlow ? 'pulsing' : ''}`}>
            <div className="stageHead">
              <FileText size={13} />
              <strong>Logs Collected</strong>
            </div>
            <div className="stageMetric mono">{telemetry.ingestAcceptedTotal.toLocaleString()} raw</div>
            <div className="stageSub mono">{telemetry.ingestRatePerSec.toFixed(1)} rec/s</div>
          </div>

          {telemetry.gates.map((gate, idx) => {
            const health = gateHealth(gate);
            const active =
              simulateFlow ||
              gate.throughputPerSec > 0 ||
              gate.activeWorkers > 0 ||
              gate.pending > 0 ||
              (idx === 0 && telemetry.ingestRatePerSec > 0);
            const rate = Math.max(gate.throughputPerSec, telemetry.ingestRatePerSec, simulateFlow ? 2.5 : 0.5);
            return (
              <div key={gate.name} className="stageSegment">
                <PipeConnector active={active} rate={rate} />
                <button
                  type="button"
                  className={`stageNode stage-gate health-${health} ${active ? 'pulsing' : ''}`}
                  onClick={() => onSelectGate(gate.name)}
                >
                  <div className="stageHead">
                    <span className={`miniDot ${health === 'healthy' ? 'on' : health}`} />
                    <strong>{gate.name}</strong>
                  </div>
                  <div className="stageMetric mono">
                    {gate.done.toLocaleString()} done
                    {gate.pending > 0 ? ` · ${gate.pending} q` : ''}
                  </div>
                  <div className="stageSub mono">
                    {gate.throughputPerSec.toFixed(1)}/s · {gate.p95Ms.toFixed(1)}ms
                  </div>
                </button>
              </div>
            );
          })}

          <div className="stageSegment">
            <PipeConnector
              active={simulateFlow || (telemetry.gates[4]?.throughputPerSec || 0) > 0 || Boolean(latestFinding)}
              rate={Math.max(telemetry.gates[4]?.throughputPerSec || 0, simulateFlow ? 2 : 0.6)}
            />
            <button
              type="button"
              className={`stageNode stage-done ${findingsCount > 0 ? 'pulsing' : ''}`}
              onClick={() => (latestFinding ? onSelectIncident(latestFinding.id) : onOpenIncidents())}
            >
              <div className="stageHead">
                <CheckCircle2 size={13} />
                <strong>Diagnosis Done</strong>
              </div>
              <div className="stageMetric mono">{findingsCount.toLocaleString()} findings</div>
              <div className="stageSub mono">
                {latestFinding ? `#${latestFinding.id} · ${latestFinding.category || 'ready'}` : 'awaiting signal'}
              </div>
            </button>
          </div>
        </div>

        {latestFinding && (
          <div className="flowDiagnosisStrip">
            <span className="mono strongVal">Latest diagnosis:</span>
            <button
              type="button"
              className="linkInline mono"
              onClick={() => onSelectIncident(latestFinding.id)}
            >
              #{latestFinding.id} — {latestFinding.title || latestFinding.category} ({Math.round((latestFinding.confidence || 0) * 100)}%) →
            </button>
          </div>
        )}
      </div>

      <div className="sysGrid">
        <div className="sysCard">
          <span className="metricLabel">
            <Cpu size={12} /> PROCESS CPU
          </span>
          <div className="metricVal">
            {telemetry.processCpuPct.toFixed(1)}
            <small>%</small>
          </div>
          <span className="cellSub mono">
            Host load: {telemetry.hostLoad1m.toFixed(2)} (1m) · {telemetry.hostLoad5m.toFixed(2)} (5m)
          </span>
        </div>

        <div className="sysCard">
          <span className="metricLabel">
            <HardDrive size={12} /> PROCESS MEMORY (RSS)
          </span>
          <div className="metricVal">
            {fmtMb(telemetry.processRssBytes)}
            <small> MB</small>
          </div>
          <span className="cellSub mono">
            Host RAM: {fmtGb(telemetry.hostMemoryTotalBytes)} GB total
          </span>
        </div>

        <div className="sysCard">
          <span className="metricLabel">
            <Database size={12} /> DB CONNECTION POOL
          </span>
          <div className="metricVal">
            {telemetry.dbPoolSize - telemetry.dbPoolIdle}
            <small> / {telemetry.dbPoolSize} active</small>
          </div>
          <span className="cellSub mono">{telemetry.dbPoolIdle} idle connections</span>
        </div>

        <div className="sysCard">
          <span className="metricLabel">
            <Activity size={12} /> INGESTION THROUGHPUT
          </span>
          <div className="metricVal">
            {telemetry.ingestRatePerSec.toFixed(1)}
            <small> rec/s</small>
          </div>
          <span className="cellSub mono">
            {telemetry.ingestAcceptedTotal.toLocaleString()} total accepted
          </span>
        </div>
      </div>

      <div className="gateCardGrid">
        {telemetry.gates.map((gate) => {
          const health = gateHealth(gate);
          return (
            <button
              key={gate.name}
              type="button"
              className={`gateCard health-${health}`}
              onClick={() => onSelectGate(gate.name)}
            >
              <div className="gateCardTop">
                <span className="gateNameRow">
                  <span className={`liveDot ${health === 'healthy' ? 'on' : health}`} />
                  <strong className="gateTitle">{gate.name}</strong>
                </span>
                <span className="rowAction">
                  Inspect <ArrowUpRight size={13} />
                </span>
              </div>

              <div className="gateMetricsGrid">
                <div>
                  <span className="metricLabel">QUEUE (P / L / D)</span>
                  <div className="mono strongVal">
                    {gate.pending} / {gate.leased} /{' '}
                    <span className={gate.dead > 0 ? 'errorText' : ''}>{gate.dead}</span>
                  </div>
                </div>
                <div>
                  <span className="metricLabel">THROUGHPUT</span>
                  <div className="mono strongVal">{gate.throughputPerSec.toFixed(1)} /s</div>
                </div>
                <div>
                  <span className="metricLabel">CPU BUSY SHARE</span>
                  <div className="mono strongVal">{gate.cpuBusyPct.toFixed(1)}%</div>
                </div>
                <div>
                  <span className="metricLabel">LATENCY (P50 / P95)</span>
                  <div className="mono strongVal">
                    {gate.p50Ms.toFixed(1)} / {gate.p95Ms.toFixed(1)} ms
                  </div>
                </div>
              </div>

              {gate.lastError ? (
                <div className="gateErrBanner mono">
                  <AlertOctagon size={12} /> {gate.lastError.message}
                </div>
              ) : (
                <div className="gateFoot mono">
                  <span>{gate.processedOk.toLocaleString()} ok</span>
                  <span>{gate.processedErr} errs</span>
                  <span>{gate.workerRestarts} restarts</span>
                </div>
              )}
            </button>
          );
        })}
      </div>
    </section>
  );
}
