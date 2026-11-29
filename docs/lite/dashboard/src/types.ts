export type FindingSummary = {
  id: number | string;
  incidentKey?: string;
  title?: string;
  category?: string;
  likelyCause?: string;
  confidence?: number;
  primaryEventId?: number;
  evidenceEventIds?: number[];
  affectedServices?: string[];
  firstSeen?: string;
  lastSeen?: string;
  occurrenceCount?: number;
};

export type CanonicalEventView = {
  id: number;
  eventTs?: string;
  observedAt?: string;
  service?: string | null;
  instance?: string | null;
  version?: string | null;
  tenantId?: string | null;
  severity?: string | null;
  errorCode?: string | null;
  outcome?: string | null;
  traceId?: string | null;
  spanId?: string | null;
  parentSpanId?: string | null;
  requestId?: string | null;
  businessEntityId?: string | null;
  durationMs?: number | null;
  message?: string | null;
  qualityFlags?: string[];
  canonicalJson?: string;
};

export type EventLinkView = {
  eventA: number;
  eventB: number;
  relationType: string;
  confidence: number;
};

export type CohortStatView = {
  instance?: string | null;
  version?: string | null;
  tenantId?: string | null;
  total: number;
  failures: number;
};

export type FindingDetail = FindingSummary & {
  triggerEventId?: number | null;
  alternatives: string[];
  cohortInterpretation?: string | null;
  cohortComparison: CohortStatView[];
  limitations: string[];
  evidenceJson?: string;
  linkedEvents: CanonicalEventView[];
  eventLinks: EventLinkView[];
};

export type GateErrorRecord = {
  workId: number;
  rawId: string;
  message: string;
  occurredAt: string;
};

export type CorrelationMemStats = {
  residentEvents: number;
  maxResidentEvents: number;
  identityBuckets: number;
  adjacencyEdges: number;
  isLeader: boolean;
};

export type GateSnapshot = {
  name: string;
  pending: number;
  leased: number;
  dead: number;
  done: number;
  oldestPendingAgeSec: number;
  processedOk: number;
  processedErr: number;
  workerRestarts: number;
  activeWorkers: number;
  throughputPerSec: number;
  cpuBusyPct: number;
  p50Ms: number;
  p95Ms: number;
  lastError?: GateErrorRecord | null;
  correlationMem?: CorrelationMemStats | null;
};

export type ConnectorView = {
  id: string;
  name: string;
  kind: string;
  description: string;
  active: boolean;
  configured: boolean;
  ingestEndpoint: string;
  envHint: string;
  eventsIngested: number;
  ratePerSec: number;
  lastPollAt?: string | null;
  lastError?: string | null;
};

export type SystemTelemetrySnapshot = {
  sampledAt: string;
  uptimeSec: number;
  processCpuPct: number;
  processRssBytes: number;
  hostMemoryTotalBytes: number;
  hostLoad1m: number;
  hostLoad5m: number;
  dbPoolSize: number;
  dbPoolIdle: number;
  ingestAcceptedTotal: number;
  ingestRatePerSec: number;
  activeConnector?: string;
  connectors?: ConnectorView[];
  gates: GateSnapshot[];
};

export type GateWorkFailureView = {
  id: number;
  rawId: string;
  state: string;
  attempts: number;
  lastError?: string | null;
  createdAt: string;
};

export type GateDetailView = {
  gate: GateSnapshot;
  recentFailures: GateWorkFailureView[];
};
