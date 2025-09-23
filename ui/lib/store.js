import { reactive } from './vue.js';

/** Shared node telemetry, filled by one poller for the whole page. */
export const node = reactive({ data: null, loaded: false, error: false });

let started = false;

export async function refreshNode() {
  try {
    const response = await fetch('/api/v1/node', { cache: 'no-store' });
    if (!response.ok) throw new Error(`HTTP ${response.status}`);
    node.data = await response.json();
    node.error = false;
  } catch {
    node.error = true;
  } finally {
    node.loaded = true;
  }
}

export function startNodePolling(intervalMs = 5000) {
  if (started) return;
  started = true;
  refreshNode();
  // Hidden tabs don't poll; the visibilitychange handler refreshes on return.
  setInterval(() => { if (!document.hidden) refreshNode(); }, intervalMs);
  document.addEventListener('visibilitychange', () => {
    if (!document.hidden) refreshNode();
  });
}
