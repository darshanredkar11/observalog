import { test, expect } from '@playwright/test';

const SAMPLE_CONNECTORS = [
  {
    id: 'kubernetes_fluentbit',
    name: 'Kubernetes / Fluent Bit',
    kind: 'push',
    description: 'Collects pod stdout, Kubernetes annotations, and multi-format JSON/text logs.',
    active: true,
    configured: true,
    ingestEndpoint: 'POST /ingest/raw',
    envHint: 'LITE_INGEST_TOKEN',
    eventsIngested: 420,
    ratePerSec: 3.5,
    lastPollAt: '2026-11-28T19:00:00Z',
    lastError: null,
  },
  {
    id: 'prometheus',
    name: 'Prometheus / Alertmanager',
    kind: 'push+pull',
    description: 'Ingests Alertmanager webhook alerts and optionally polls PromQL.',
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
    description: 'Accepts Splunk HEC payloads and optionally polls Splunk REST search.',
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
    description: 'Normalizes OTLP ExportLogsServiceRequest JSON batches.',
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
    description: 'Ingests vendor JSON webhooks or polls an external JSON status feed.',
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

const SAMPLE_TELEMETRY = {
  sampledAt: '2026-11-28T19:00:00Z',
  uptimeSec: 120,
  processCpuPct: 4.2,
  processRssBytes: 18 * 1024 * 1024,
  hostMemoryTotalBytes: 16 * 1024 * 1024 * 1024,
  hostLoad1m: 1.4,
  hostLoad5m: 1.2,
  dbPoolSize: 20,
  dbPoolIdle: 17,
  ingestAcceptedTotal: 420,
  ingestRatePerSec: 3.5,
  activeConnector: 'kubernetes_fluentbit',
  connectors: SAMPLE_CONNECTORS,
  gates: [
    {
      name: 'normalize',
      pending: 0,
      leased: 0,
      dead: 0,
      done: 420,
      oldestPendingAgeSec: 0,
      processedOk: 420,
      processedErr: 0,
      workerRestarts: 0,
      activeWorkers: 0,
      throughputPerSec: 3.5,
      cpuBusyPct: 2.1,
      p50Ms: 1.1,
      p95Ms: 2.8,
      lastError: null,
      correlationMem: null,
    },
    {
      name: 'quality',
      pending: 0,
      leased: 0,
      dead: 0,
      done: 420,
      oldestPendingAgeSec: 0,
      processedOk: 420,
      processedErr: 0,
      workerRestarts: 0,
      activeWorkers: 0,
      throughputPerSec: 3.5,
      cpuBusyPct: 1.5,
      p50Ms: 0.9,
      p95Ms: 2.1,
      lastError: null,
      correlationMem: null,
    },
    {
      name: 'correlate',
      pending: 3,
      leased: 1,
      dead: 1,
      done: 415,
      oldestPendingAgeSec: 1.2,
      processedOk: 415,
      processedErr: 1,
      workerRestarts: 0,
      activeWorkers: 1,
      throughputPerSec: 3.2,
      cpuBusyPct: 8.4,
      p50Ms: 2.3,
      p95Ms: 6.4,
      lastError: {
        workId: 88,
        rawId: 'raw-88',
        message: 'correlation work timestamp mismatch',
        occurredAt: '2026-11-28T19:00:00Z',
      },
      correlationMem: {
        residentEvents: 415,
        maxResidentEvents: 20000,
        identityBuckets: 120,
        adjacencyEdges: 1100,
        isLeader: true,
      },
    },
    {
      name: 'detect',
      pending: 0,
      leased: 0,
      dead: 0,
      done: 415,
      oldestPendingAgeSec: 0,
      processedOk: 415,
      processedErr: 0,
      workerRestarts: 0,
      activeWorkers: 0,
      throughputPerSec: 3.2,
      cpuBusyPct: 1.2,
      p50Ms: 0.8,
      p95Ms: 1.9,
      lastError: null,
      correlationMem: null,
    },
    {
      name: 'reason',
      pending: 0,
      leased: 0,
      dead: 0,
      done: 42,
      oldestPendingAgeSec: 0,
      processedOk: 42,
      processedErr: 0,
      workerRestarts: 0,
      activeWorkers: 0,
      throughputPerSec: 0.4,
      cpuBusyPct: 1.0,
      p50Ms: 1.4,
      p95Ms: 4.1,
      lastError: null,
      correlationMem: null,
    },
  ],
};

function setupMockBrain(page: import('@playwright/test').Page) {
  let activeConnectorId = 'kubernetes_fluentbit';
  const currentConnectors = () =>
    SAMPLE_CONNECTORS.map((c) => ({ ...c, active: c.id === activeConnectorId }));
  const currentTelemetry = () => ({
    ...SAMPLE_TELEMETRY,
    activeConnector: activeConnectorId,
    connectors: currentConnectors(),
  });

  return Promise.all([
    page.route('http://127.0.0.1:4000/graphql', async (route) => {
      const body = route.request().postDataJSON() as {
        query?: string;
        variables?: Record<string, unknown>;
      };
      const q = body.query || '';
      if (q.includes('query Findings(')) {
        return route.fulfill({
          json: {
            data: {
              findings: {
                page: 1,
                pageSize: 10,
                total: 1,
                totalPages: 1,
                totalIsApproximate: false,
                hasNext: false,
                hasPrev: false,
                nextCursorLastSeen: '2026-11-27T10:05:00Z',
                nextCursorId: 42,
                prevCursorLastSeen: '2026-11-27T10:05:00Z',
                prevCursorId: 42,
                queryMs: 1.2,
                findings: [
                  {
                    id: 42,
                    incidentKey: 'external_dependency_or_network:payment-adapter:TIMEOUT:1',
                    title: 'Payment dependency failing',
                    category: 'external_dependency_or_network',
                    likelyCause: 'Provider timeouts across checkout flow',
                    confidence: 0.91,
                    affectedServices: ['checkout', 'payment-adapter'],
                    primaryEventId: 501,
                    evidenceEventIds: [501],
                    firstSeen: '2026-11-27T10:00:00Z',
                    lastSeen: '2026-11-27T10:05:00Z',
                    occurrenceCount: 12,
                  },
                ],
              },
            },
          },
        });
      }
      if (q.includes('query FindingDetail(')) {
        return route.fulfill({
          json: {
            data: {
              finding: {
                id: 42,
                incidentKey: 'external_dependency_or_network:payment-adapter:TIMEOUT:1',
                title: 'Payment dependency failing',
                category: 'external_dependency_or_network',
                likelyCause: 'Provider timeouts across checkout flow',
                confidence: 0.91,
                affectedServices: ['checkout', 'payment-adapter'],
                primaryEventId: 501,
                triggerEventId: 501,
                evidenceEventIds: [501],
                alternatives: ['downstream_symptom'],
                cohortInterpretation: 'No isolated tenant or instance skew',
                cohortComparison: [
                  { instance: 'payment-adapter-1', version: '1.3.0', tenantId: 'tenant-a', total: 20, failures: 12 },
                ],
                limitations: ['First-pass deterministic hypothesis.'],
                firstSeen: '2026-11-27T10:00:00Z',
                lastSeen: '2026-11-27T10:05:00Z',
                occurrenceCount: 12,
                eventLinks: [{ eventA: 500, eventB: 501, relationType: 'same_trace', confidence: 0.99 }],
                linkedEvents: [
                  {
                    id: 501,
                    eventTs: '2026-11-27T10:05:00Z',
                    observedAt: '2026-11-27T10:05:00Z',
                    service: 'payment-adapter',
                    instance: 'payment-adapter-1',
                    version: '1.3.0',
                    tenantId: 'tenant-a',
                    severity: 'ERROR',
                    errorCode: 'PAYMENT_GATEWAY_TIMEOUT',
                    outcome: 'failure',
                    traceId: 'tr-501-abcdef',
                    spanId: 'sp-501',
                    parentSpanId: 'sp-500',
                    requestId: 'req-501',
                    businessEntityId: 'ord-501',
                    durationMs: 2650,
                    message: 'provider timeout',
                    qualityFlags: [],
                    canonicalJson: '{"service":"payment-adapter","message":"provider timeout"}',
                  },
                ],
              },
            },
          },
        });
      }
      if (q.includes('query Logs(')) {
        return route.fulfill({
          json: {
            data: {
              logs: [
                {
                  id: 501,
                  observedAt: '2026-11-27T10:05:00Z',
                  service: 'payment-adapter',
                  message: 'provider timeout',
                  errorCode: 'PAYMENT_GATEWAY_TIMEOUT',
                  outcome: 'failure',
                  severity: 'ERROR',
                },
              ],
            },
          },
        });
      }
      if (q.includes('query SysTelemetry')) {
        return route.fulfill({ json: { data: { systemTelemetry: currentTelemetry() } } });
      }
      if (q.includes('query Connectors')) {
        return route.fulfill({ json: { data: { connectors: currentConnectors() } } });
      }
      if (q.includes('mutation SwitchActiveConnector')) {
        const nextId = String(body.variables?.id || '');
        activeConnectorId = nextId;
        return route.fulfill({ json: { data: { switchActiveConnector: currentConnectors() } } });
      }
      if (q.includes('query GateDetail(')) {
        return route.fulfill({
          json: {
            data: {
              gateDetail: {
                gate: SAMPLE_TELEMETRY.gates[2],
                recentFailures: [
                  {
                    id: 88,
                    rawId: 'raw-88',
                    state: 'dead',
                    attempts: 5,
                    lastError: 'correlation work timestamp mismatch',
                    createdAt: '2026-11-28T19:00:00Z',
                  },
                ],
              },
            },
          },
        });
      }
      return route.fulfill({ json: { data: {} } });
    }),
    page.routeWebSocket('ws://127.0.0.1:4000/graphql/ws', (ws) => {
      ws.onMessage((msg) => {
        const parsed = JSON.parse(String(msg)) as { type?: string; id?: string };
        if (parsed.type === 'connection_init') {
          ws.send(JSON.stringify({ type: 'connection_ack' }));
        } else if (parsed.type === 'subscribe' && parsed.id === 'tel') {
          ws.send(
            JSON.stringify({
              id: parsed.id,
              type: 'next',
              payload: { data: { telemetryStream: SAMPLE_TELEMETRY } },
            }),
          );
        }
      });
    }),
  ]);
}

test('renders diagnosis-first demo workspace', async ({ page }) => {
  await page.goto('/');
  await expect(page.getByRole('heading', { name: 'Find what broke.' })).toBeVisible();
  await expect(page.getByText('Preview data · not connected to a Brain')).toBeVisible();
  await expect(page.getByText('Diagnosis history')).toBeVisible();
});

test('connects via GraphQL + WS and drills from Incidents table into fine-grained detail and per-gate page', async ({
  page,
}) => {
  await setupMockBrain(page);
  await page.goto('/');
  await page.getByPlaceholder('Brain API · http://localhost:4000').fill('http://127.0.0.1:4000');
  await page.getByPlaceholder('Ingest / read token').fill('test-token');
  await page.getByRole('button', { name: /Connect Brain/ }).click();

  await expect(page.getByText('WS LIVE')).toBeVisible();
  await expect(page.getByText('Payment dependency failing').first()).toBeVisible();
  await expect(page.getByTestId('rf__node-payment-adapter')).toBeVisible();
  await expect(page.locator('.logService', { hasText: 'payment-adapter' })).toBeVisible();

  // Navigate to dedicated paginated Incidents table and click row -> fine-grained detail.
  await page.getByRole('button', { name: /Incidents \(1\)/ }).click();
  await expect(page.getByRole('heading', { name: 'Reported Incidents' })).toBeVisible();
  await expect(page.getByLabel('Time range')).toBeVisible();
  await expect(page.getByText('1.2 ms')).toBeVisible();
  await page.getByRole('row', { name: /#42/ }).click();
  await expect(page.getByText('Linked Event Forensics (1)')).toBeVisible();
  await expect(page.getByText('PAYMENT_GATEWAY_TIMEOUT')).toBeVisible();
  await expect(page.getByText('#500 ↔ #501 · same_trace (99%)')).toBeVisible();

  // Navigate to Pipeline Gates and open correlate gate detail.
  await page.getByRole('button', { name: /Pipeline Gates/ }).click();
  await expect(page.getByText('Brain Resource Utilization & Pipeline Gates')).toBeVisible();
  await expect(page.getByText('Live Pipeline Simulation (Logs Collected → Diagnosis Done)')).toBeVisible();
  await expect(page.getByText('420 raw')).toBeVisible();
  await expect(page.getByText('18.0 MB', { exact: true })).toBeVisible();
  await page.getByRole('button', { name: /correlate/i }).first().click();
  await expect(page.getByText('correlate worker telemetry')).toBeVisible();
  await expect(page.getByText('correlation work timestamp mismatch').first()).toBeVisible();
});

test('shows all 5 connectors on Home and switches sole active connector on Connectors page with zero config forms', async ({
  page,
}) => {
  await setupMockBrain(page);
  await page.goto('/?brain=http://127.0.0.1:4000&token=test-token&autoconnect=1#/');

  // Home page displays all 5 connectors with only kubernetes_fluentbit active.
  await expect(page.getByTestId('home-connector-kubernetes_fluentbit')).toContainText('ACTIVE');
  await expect(page.getByTestId('home-connector-prometheus')).toContainText('STANDBY');
  await expect(page.getByTestId('home-connector-splunk')).toContainText('STANDBY');
  await expect(page.getByTestId('home-connector-otlp_http')).toContainText('STANDBY');
  await expect(page.getByTestId('home-connector-generic_webhook')).toContainText('STANDBY');

  // Open Connectors page via top nav and switch active connector to splunk.
  await page.getByRole('button', { name: /Connectors \(/ }).click();
  await expect(page.getByRole('heading', { name: /Connectors & Active Source/ })).toBeVisible();
  await expect(page.getByText('Backend-configured only (no UI config or credentials).')).toBeVisible();

  const splunkCard = page.getByTestId('connector-card-splunk');
  await splunkCard.getByRole('button', { name: /Switch Active Connector/ }).click();

  await expect(splunkCard).toContainText('Currently Active');
  await expect(page.getByTestId('connector-card-kubernetes_fluentbit')).toContainText('STANDBY');
  // No config form inputs are rendered inside the Connectors view.
  await expect(page.locator('.connectorCardGrid input, .connectorCardGrid textarea')).toHaveCount(0);
});

test('rejects blank Brain URL instead of requesting relative static path', async ({ page }) => {
  await page.goto('/');
  const brainInput = page.getByPlaceholder('Brain API · http://localhost:4000');
  await expect(brainInput).toHaveValue(/^http:\/\/(localhost|127\.0\.0\.1):4000$/);
  await brainInput.fill('');
  await page.getByPlaceholder('Ingest / read token').fill('test-token');
  await page.getByRole('button', { name: /Connect Brain/ }).click();
  await expect(page.locator('.errorText')).toContainText('Brain API URL');
});

test('prefills Brain API and token from URL query parameters', async ({ page }) => {
  await page.goto('/?brain=http://127.0.0.1:4000&token=prefill-token');
  await expect(page.getByPlaceholder('Brain API · http://localhost:4000')).toHaveValue('http://127.0.0.1:4000');
  await expect(page.getByPlaceholder('Ingest / read token')).toHaveValue('prefill-token');
});

test('autoconnects when autoconnect=1 is present and shows Pipeline Gates telemetry', async ({ page }) => {
  await setupMockBrain(page);
  await page.goto('/?brain=http://127.0.0.1:4000&token=test-token&autoconnect=1#/gates');
  await expect(page.getByText('Brain Resource Utilization & Pipeline Gates')).toBeVisible();
  await expect(page.getByText('18.0 MB', { exact: true })).toBeVisible();
  await expect(page.getByText('WS LIVE')).toBeVisible();
});
