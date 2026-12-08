const PALETTE = ['#d4ff7a', '#a78bfa', '#4ade80'];

/** The node id is a 64-char SHA-256 hex digest: read it as 32 bytes. */
const bytesOf = (id) => {
  if (typeof id !== 'string' || !/^[0-9a-f]{64}$/i.test(id)) return null;
  const bytes = [];
  for (let i = 0; i < id.length; i += 2) bytes.push(parseInt(id.slice(i, i + 2), 16));
  return bytes;
};

const pathOf = (points) => points.map(([x, y], i) => `${i ? 'L' : 'M'}${x.toFixed(1)} ${y.toFixed(1)}`).join('');
const n2 = (value) => Number(value.toFixed(2));

/**
 * Wide identity band for the footer: six mirrored waveform layers, a row of
 * stems and a centre medallion. Deterministic: the same hash always draws the
 * same band.
 */
export const identityBand = (id) => {
  const bytes = bytesOf(id);
  if (!bytes) return '';
  const W = 1200;
  const H = 160;
  const MID = H / 2;
  const at = (i) => bytes[i % bytes.length];
  const parts = [];

  parts.push(`<line x1="0" y1="${MID}" x2="${W}" y2="${MID}" stroke="rgba(245,245,247,.09)"/>`);

  for (let i = 0; i < 6; i++) {
    const amp = 8 + at(i) % 30;
    const freq = 0.9 + (at(i + 6) % 25) / 10;
    const phase = ((at(i + 12) % 64) / 64) * Math.PI * 2;
    const color = PALETTE[at(i + 18) % PALETTE.length];
    const opacity = 0.12 + (at(i + 24) % 6) * 0.045;
    const width = 0.7 + (at(i + 28) % 3) * 0.3;
    const top = [];
    const bottom = [];
    for (let x = 0; x <= W; x += 8) {
      const u = (x - W / 2) / (W / 2);
      const envelope = Math.exp(-u * u * 3.2);
      const y = MID - Math.sin(Math.abs(u) * Math.PI * freq + phase) * amp * envelope;
      top.push([x, y]);
      bottom.push([x, H - y]);
    }
    const stroke = `fill="none" stroke="${color}" stroke-width="${n2(width)}" stroke-linecap="round"`;
    parts.push(`<path d="${pathOf(top)}" ${stroke} stroke-opacity="${n2(opacity)}"/>`);
    parts.push(`<path d="${pathOf(bottom)}" ${stroke} stroke-opacity="${n2(opacity * 0.4)}"/>`);
  }

  for (let i = 0; i < 32; i++) {
    const x = 18 + i * 37 + (at(i) % 10);
    const h = 3 + at(i + 4) % 22;
    const lit = at(i) & 1;
    const color = lit ? PALETTE[at(i + 8) % PALETTE.length] : '#f5f5f7';
    const opacity = lit ? 0.16 + (at(i + 16) % 4) * 0.06 : 0.07;
    parts.push(`<line x1="${x}" y1="${MID - h}" x2="${x}" y2="${MID + h}" stroke="${color}" stroke-opacity="${n2(opacity)}" stroke-width="1"/>`);
  }

  const r1 = 14 + at(1) % 6;
  const r2 = r1 + 8 + at(2) % 5;
  parts.push(`<circle cx="${W / 2}" cy="${MID}" r="${r1}" fill="none" stroke="${PALETTE[at(3) % 3]}" stroke-opacity=".55" stroke-width="1" stroke-dasharray="${2 + at(4) % 4} ${3 + at(5) % 5}"/>`);
  parts.push(`<circle cx="${W / 2}" cy="${MID}" r="${r2}" fill="none" stroke="${PALETTE[at(6) % 3]}" stroke-opacity=".3" stroke-width="1" stroke-dasharray="${1 + at(7) % 3} ${4 + at(8) % 6}"/>`);
  parts.push(`<circle cx="${W / 2}" cy="${MID}" r="2.4" fill="${PALETTE[at(9) % 3]}" fill-opacity=".9"/>`);

  return `<svg viewBox="0 0 ${W} ${H}" aria-hidden="true" focusable="false">${parts.join('')}</svg>`;
};

/**
 * Compact square mark for inline use: three dashed rings and a ring of spokes.
 * Same hash, same mark.
 */
export const identityMark = (id) => {
  const bytes = bytesOf(id);
  if (!bytes) return '';
  const S = 64;
  const C = S / 2;
  const at = (i) => bytes[i % bytes.length];
  const parts = [];

  for (let i = 0; i < 3; i++) {
    const r = 9 + i * 7 + at(i) % 4;
    const color = PALETTE[at(i + 3) % PALETTE.length];
    const opacity = 0.25 + i * 0.15 + (at(i + 6) % 3) * 0.08;
    const width = 1 - i * 0.15;
    parts.push(`<circle cx="${C}" cy="${C}" r="${r}" fill="none" stroke="${color}" stroke-opacity="${n2(Math.min(opacity, 0.85))}" stroke-width="${n2(width)}" stroke-dasharray="${2 + at(i + 9) % 5} ${2 + at(i + 12) % 5}"/>`);
  }

  const spokes = 6 + at(15) % 7;
  const rotation = (at(16) / 256) * Math.PI * 2;
  for (let k = 0; k < spokes; k++) {
    const angle = rotation + (k / spokes) * Math.PI * 2;
    const inner = 12 + at(17 + k) % 5;
    const outer = inner + 4 + at(23 + k) % 10;
    const color = PALETTE[at(29 + k) % PALETTE.length];
    const opacity = 0.2 + (at(5 + k) % 4) * 0.12;
    const x1 = C + Math.cos(angle) * inner;
    const y1 = C + Math.sin(angle) * inner;
    const x2 = C + Math.cos(angle) * outer;
    const y2 = C + Math.sin(angle) * outer;
    parts.push(`<line x1="${x1.toFixed(1)}" y1="${y1.toFixed(1)}" x2="${x2.toFixed(1)}" y2="${y2.toFixed(1)}" stroke="${color}" stroke-opacity="${n2(opacity)}" stroke-width="1" stroke-linecap="round"/>`);
  }

  parts.push(`<circle cx="${C}" cy="${C}" r="1.8" fill="${PALETTE[at(20) % 3]}" fill-opacity=".9"/>`);

  return `<svg viewBox="0 0 ${S} ${S}" aria-hidden="true" focusable="false">${parts.join('')}</svg>`;
};
