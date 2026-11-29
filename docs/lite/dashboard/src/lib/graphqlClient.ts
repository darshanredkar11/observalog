export async function graphqlRequest<T>(
  baseUrl: string,
  token: string,
  query: string,
  variables: Record<string, unknown> = {},
): Promise<T> {
  const endpoint = baseUrl.replace(/\/$/, '') + '/graphql';
  const res = await fetch(endpoint, {
    method: 'POST',
    headers: {
      'content-type': 'application/json',
      'x-observalog-token': token,
    },
    body: JSON.stringify({ query, variables }),
    cache: 'no-store',
  });
  if (!res.ok) {
    throw new Error(`HTTP ${res.status} ${res.statusText}`);
  }
  const payload = (await res.json()) as { data?: T; errors?: Array<{ message?: string }> };
  if (payload.errors?.length) {
    throw new Error(payload.errors.map((e) => e.message || 'GraphQL error').join('; '));
  }
  if (!payload.data) {
    throw new Error('GraphQL response missing data');
  }
  return payload.data;
}

export type SubscriptionHandlers<T> = {
  onData: (data: T) => void;
  onStatus?: (status: 'connecting' | 'live' | 'reconnecting' | 'error', detail?: string) => void;
};

/**
 * Connects to /graphql/ws using graphql-transport-ws subprotocol and authenticates
 * via connection_init payload rather than putting tokens into WebSocket URLs.
 */
export function subscribeGraphql<T>(
  baseUrl: string,
  token: string,
  subscriptions: Array<{ id: string; query: string }>,
  handlers: SubscriptionHandlers<{ id: string; data: T }>,
): () => void {
  let closedByCaller = false;
  let ws: WebSocket | null = null;
  let reconnectTimer: number | null = null;
  let attempt = 0;

  const wsUrl = baseUrl.replace(/\/$/, '').replace(/^http/i, 'ws') + '/graphql/ws';

  const connect = () => {
    if (closedByCaller) return;
    handlers.onStatus?.(attempt === 0 ? 'connecting' : 'reconnecting');
    try {
      ws = new WebSocket(wsUrl, 'graphql-transport-ws');
    } catch (err) {
      handlers.onStatus?.('error', String(err));
      scheduleReconnect();
      return;
    }

    ws.onopen = () => {
      ws?.send(JSON.stringify({ type: 'connection_init', payload: { token } }));
    };

    ws.onmessage = (event) => {
      try {
        const msg = JSON.parse(String(event.data)) as {
          id?: string;
          type?: string;
          payload?: { data?: T; errors?: Array<{ message?: string }> } | unknown;
        };
        if (msg.type === 'connection_ack') {
          attempt = 0;
          handlers.onStatus?.('live');
          for (const sub of subscriptions) {
            ws?.send(JSON.stringify({ id: sub.id, type: 'subscribe', payload: { query: sub.query } }));
          }
        } else if (msg.type === 'ping') {
          ws?.send(JSON.stringify({ type: 'pong' }));
        } else if (msg.type === 'next' && msg.id) {
          const p = msg.payload as { data?: T } | undefined;
          if (p?.data) {
            handlers.onData({ id: msg.id, data: p.data });
          }
        } else if (msg.type === 'error') {
          handlers.onStatus?.('error', JSON.stringify(msg.payload));
        }
      } catch (err) {
        handlers.onStatus?.('error', String(err));
      }
    };

    ws.onerror = () => {
      handlers.onStatus?.('error', 'WebSocket transport error');
    };

    ws.onclose = () => {
      ws = null;
      if (!closedByCaller) {
        scheduleReconnect();
      }
    };
  };

  const scheduleReconnect = () => {
    if (closedByCaller || reconnectTimer !== null) return;
    attempt += 1;
    const delayMs = Math.min(8000, 750 * attempt);
    handlers.onStatus?.('reconnecting');
    reconnectTimer = window.setTimeout(() => {
      reconnectTimer = null;
      connect();
    }, delayMs);
  };

  connect();

  return () => {
    closedByCaller = true;
    if (reconnectTimer !== null) {
      window.clearTimeout(reconnectTimer);
      reconnectTimer = null;
    }
    if (ws) {
      try {
        if (ws.readyState === WebSocket.OPEN) {
          for (const sub of subscriptions) {
            ws.send(JSON.stringify({ id: sub.id, type: 'complete' }));
          }
        }
        ws.close();
      } catch {
        // Ignore close races during teardown.
      }
      ws = null;
    }
  };
}
