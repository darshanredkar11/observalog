import { ArrowUpRight, CalendarClock, ChevronLeft, ChevronRight, Filter, Search } from 'lucide-react';
import type { FindingSummary } from '../types';

export type TimeRangePreset = 'all' | '24h' | '7d' | '30d' | '120d' | '4m_ago';

type Props = {
  findings: FindingSummary[];
  page: number;
  pageSize: number;
  total: number;
  totalPages: number;
  totalIsApproximate?: boolean;
  hasNext?: boolean;
  hasPrev?: boolean;
  queryMs?: number;
  filter: string;
  categoryFilter: string;
  timeRange: TimeRangePreset;
  onFilterChange: (value: string) => void;
  onCategoryChange: (value: string) => void;
  onTimeRangeChange: (value: TimeRangePreset) => void;
  onPrevPage: () => void;
  onNextPage: () => void;
  onPageSizeChange: (size: number) => void;
  onSelectIncident: (id: string | number) => void;
  fmtTime: (v?: string) => string;
  pct: (n?: number) => number;
};

const CATEGORIES = [
  '',
  'external_dependency_or_network',
  'instance_or_configuration_drift',
  'async_delivery_or_idempotency',
  'database_or_concurrency',
  'business_logic_or_consistency',
  'tenant_scoped_configuration_or_behavior',
  'authentication_or_identity_configuration',
  'application_failure',
  'insufficient_evidence',
];

export default function IncidentsTablePage({
  findings,
  page,
  pageSize,
  total,
  totalPages,
  totalIsApproximate,
  hasNext,
  hasPrev,
  queryMs,
  filter,
  categoryFilter,
  timeRange,
  onFilterChange,
  onCategoryChange,
  onTimeRangeChange,
  onPrevPage,
  onNextPage,
  onPageSizeChange,
  onSelectIncident,
  fmtTime,
  pct,
}: Props) {
  return (
    <section className="pagePanel">
      <div className="pageHeaderBar">
        <div>
          <div className="overline">INCIDENT LEDGER / KEYSET TIMESCALEDB</div>
          <h2 className="pageTitle">Reported Incidents</h2>
        </div>
        <div className="tableToolbar">
          <label className="searchBox">
            <Search size={14} />
            <input
              value={filter}
              onChange={(e) => onFilterChange(e.target.value)}
              placeholder="Search title, cause, or service…"
              aria-label="Filter reported incidents"
            />
          </label>
          <label className="selectBox">
            <CalendarClock size={13} />
            <select
              value={timeRange}
              onChange={(e) => onTimeRangeChange(e.target.value as TimeRangePreset)}
              aria-label="Time range"
            >
              <option value="all">All time</option>
              <option value="24h">Last 24h</option>
              <option value="7d">Last 7d</option>
              <option value="30d">Last 30d</option>
              <option value="120d">Last 4 months</option>
              <option value="4m_ago">4 months ago (110–130d)</option>
            </select>
          </label>
          <label className="selectBox">
            <Filter size={13} />
            <select
              value={categoryFilter}
              onChange={(e) => onCategoryChange(e.target.value)}
              aria-label="Filter by category"
            >
              <option value="">All categories</option>
              {CATEGORIES.filter(Boolean).map((cat) => (
                <option key={cat} value={cat}>
                  {cat}
                </option>
              ))}
            </select>
          </label>
          <label className="selectBox">
            <span>Rows</span>
            <select
              value={pageSize}
              onChange={(e) => onPageSizeChange(Number(e.target.value))}
              aria-label="Page size"
            >
              <option value={10}>10</option>
              <option value={20}>20</option>
              <option value={50}>50</option>
            </select>
          </label>
        </div>
      </div>

      <div
        tabIndex={0}
        role="region"
        aria-labelledby="incidents-table-caption"
        className="tableWrapper"
      >
        <table className="dataTable">
          <caption id="incidents-table-caption" className="srOnly">
            Paginated table of reported incidents ordered newest first
          </caption>
          <thead>
            <tr>
              <th>ID</th>
              <th>Category</th>
              <th>Title & Probable Cause</th>
              <th>Affected Services</th>
              <th>Confidence</th>
              <th>Occurrences</th>
              <th>First Seen</th>
              <th>Last Seen</th>
              <th aria-label="Inspect" />
            </tr>
          </thead>
          <tbody>
            {findings.length === 0 ? (
              <tr>
                <td colSpan={9} className="emptyCell">
                  No reported incidents match the active filters.
                </td>
              </tr>
            ) : (
              findings.map((f) => (
                <tr
                  key={String(f.id)}
                  className="clickableRow"
                  tabIndex={0}
                  onClick={() => onSelectIncident(f.id)}
                  onKeyDown={(e) => {
                    if (e.key === 'Enter' || e.key === ' ') {
                      e.preventDefault();
                      onSelectIncident(f.id);
                    }
                  }}
                >
                  <th className="mono">#{f.id}</th>
                  <td>
                    <span className="catBadge">{f.category || 'incident'}</span>
                  </td>
                  <td className="titleCell">
                    <strong>{f.title || 'Untitled finding'}</strong>
                    <span className="cellSub">{f.likelyCause || '—'}</span>
                  </td>
                  <td>
                    <div className="pillList">
                      {(f.affectedServices || []).slice(0, 4).map((svc) => (
                        <span key={svc} className="svcPill">
                          {svc}
                        </span>
                      ))}
                      {(f.affectedServices?.length || 0) > 4 && (
                        <span className="svcPill">+{(f.affectedServices?.length || 0) - 4}</span>
                      )}
                    </div>
                  </td>
                  <td className="mono">
                    <span className="confPill">{pct(f.confidence)}%</span>
                  </td>
                  <td className="mono">{f.occurrenceCount ?? 1}</td>
                  <td className="mono">{fmtTime(f.firstSeen)}</td>
                  <td className="mono">{fmtTime(f.lastSeen)}</td>
                  <td>
                    <span className="rowAction">
                      Details <ArrowUpRight size={13} />
                    </span>
                  </td>
                </tr>
              ))
            )}
          </tbody>
        </table>
      </div>

      <div className="tableFooter">
        <span className="mono">
          Showing page {page} of {totalPages} · {totalIsApproximate ? '~' : ''}
          {total.toLocaleString()} total reported incidents
          {queryMs !== undefined ? ` · ${queryMs.toFixed(1)} ms` : ''}
        </span>
        <div className="pagerButtons">
          <button onClick={onPrevPage} disabled={!(hasPrev ?? page > 1)}>
            <ChevronLeft size={14} /> Previous
          </button>
          <button onClick={onNextPage} disabled={!(hasNext ?? page < totalPages)}>
            Next <ChevronRight size={14} />
          </button>
        </div>
      </div>
    </section>
  );
}
