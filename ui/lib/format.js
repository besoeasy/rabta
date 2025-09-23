export const fmtBytes = (b) => {
  if (b == null || !Number.isFinite(Number(b))) return '—';
  const units = ['B', 'KB', 'MB', 'GB', 'TB'];
  let i = 0;
  let v = Number(b);
  while (v >= 1024 && i < units.length - 1) { v /= 1024; i++; }
  return `${i === 0 ? Math.round(v) : v.toFixed(1)} ${units[i]}`;
};

export const fmtCount = (n) => {
  if (n == null || !Number.isFinite(Number(n))) return '—';
  if (n >= 1e6) return (n / 1e6).toFixed(1) + 'M';
  if (n >= 1e4) return (n / 1e3).toFixed(1) + 'K';
  return Number(n).toLocaleString('en-US');
};

export const fmtShare = (bytes, total) => {
  if (!total || !bytes) return '0%';
  const p = bytes / total * 100;
  return p < 0.1 ? '<0.1%' : p < 10 ? p.toFixed(1) + '%' : Math.round(p) + '%';
};

export const fmtUptime = (seconds) => {
  if (seconds == null || !Number.isFinite(Number(seconds))) return '—';
  const s = Math.max(0, Math.floor(Number(seconds)));
  const d = Math.floor(s / 86400), h = Math.floor((s % 86400) / 3600), m = Math.floor((s % 3600) / 60);
  if (d) return `${d}d ${h}h`;
  if (h) return `${h}h ${m}m`;
  if (m) return `${m}m ${s % 60}s`;
  return `${s}s`;
};

export const clamp = (v) => Math.min(100, Math.max(0, v));

export const num = (n) => Math.round(n).toLocaleString('en-US');

export const fmtRate = (n) => `${num(n)}/s`;

export const fmtBytesIn = (bytes, reference) => {
  if (bytes == null) return '—';
  const units = ['B', 'KB', 'MB', 'GB', 'TB'];
  let i = 0;
  let r = reference;
  while (r >= 1024 && i < units.length - 1) { r /= 1024; i++; }
  const v = bytes / Math.pow(1024, i);
  return `${i === 0 ? v : v.toFixed(1)} ${units[i]}`;
};

export const hostOf = (url) => { try { return new URL(url).host; } catch { return url; } };

export const originOf = (url) => { try { return new URL(url).origin; } catch { return url; } };

export const fmtHours = (h) => (h >= 24 ? `${Math.floor(h / 24)}d ${h % 24}h` : `${h}h`);

const ago = (seconds, prefix) => {
  if (seconds < 5) return `${prefix} just now`;
  if (seconds < 60) return `${prefix} ${seconds}s ago`;
  if (seconds < 3600) return `${prefix} ${Math.floor(seconds / 60)}m ago`;
  if (seconds < 86400) return `${prefix} ${Math.floor(seconds / 3600)}h ago`;
  return `${prefix} ${Math.floor(seconds / 86400)}d ago`;
};

export const syncAge = (timestamp) => {
  if (!timestamp) return 'Not synced yet';
  return ago(Math.max(0, Math.floor(Date.now() / 1000) - timestamp), 'Synced');
};

export const sweepAge = (age) => {
  if (age == null) return 'No sweep yet';
  return ago(Math.max(0, Math.floor(age)), 'Swept');
};

export const relativeTime = (timestamp, nowMs = Date.now()) => {
  const seconds = Math.max(0, Math.floor(nowMs / 1000) - Number(timestamp || 0));
  if (seconds < 10) return 'just now';
  if (seconds < 60) return `${seconds}s ago`;
  if (seconds < 3600) return `${Math.floor(seconds / 60)}m ago`;
  if (seconds < 86400) return `${Math.floor(seconds / 3600)}h ago`;
  return `${Math.floor(seconds / 86400)}d ago`;
};

export const relativeUntil = (timestamp, nowMs = Date.now()) => {
  if (timestamp == null || timestamp === '' || !Number.isFinite(Number(timestamp))) return '—';
  const seconds = Math.floor(Number(timestamp) - nowMs / 1000);
  if (seconds <= 0) return 'expired';
  if (seconds < 60) return `in ${seconds}s`;
  if (seconds < 3600) return `in ${Math.floor(seconds / 60)}m`;
  if (seconds < 86400) return `in ${Math.floor(seconds / 3600)}h`;
  return `in ${Math.floor(seconds / 86400)}d`;
};
