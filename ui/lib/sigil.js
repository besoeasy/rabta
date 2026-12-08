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
 * Wide identity band for the footer: a chip die (pad ring + bond wires)
 * above a symmetric spectral mirror, with tick rulers along the top and
 * bottom edges of the die. Deterministic: the same hash always draws the
 * same band.
 */
export const identityBand = (id) => {
  const bytes = bytesOf(id);
  if (!bytes) return '';
  const W = 1200;
  const H = 360;
  const MID = H / 2;
  const at = (i) => bytes[i % bytes.length];
  const parts = [];

  const dieL = 60;
  const dieR = W - 60;
  const dieT = 24;
  const dieB = H - 24;
  const dieW = dieR - dieL;
  const dieH = dieB - dieT;
  const cx = W / 2;

  parts.push(`<rect x="${dieL}" y="${dieT}" width="${dieW}" height="${dieH}" fill="none" stroke="rgba(245,245,247,.10)"/>`);
  parts.push(`<rect x="${dieL + 8}" y="${dieT + 8}" width="${dieW - 16}" height="${dieH - 16}" fill="none" stroke="rgba(245,245,247,.06)"/>`);

  // Pad ring on all four edges of the die.
  const padColors = ['#d4ff7a', '#a78bfa', '#4ade80', '#f5f5f7'];
  for (let i = 0; i < 34; i++) {
    const x = dieL + 22 + i * ((dieW - 44) / 33);
    const color = padColors[at(i) % padColors.length];
    const op = 0.16 + (at(i + 8) % 4) * 0.07;
    const len = 7 + (at(i + 16) % 12);
    parts.push(`<line x1="${x.toFixed(1)}" y1="${dieT}" x2="${x.toFixed(1)}" y2="${dieT + len}" stroke="${color}" stroke-opacity="${n2(op)}" stroke-width="1"/>`);
    parts.push(`<line x1="${x.toFixed(1)}" y1="${dieB}" x2="${x.toFixed(1)}" y2="${dieB - len}" stroke="${color}" stroke-opacity="${n2(op)}" stroke-width="1"/>`);
    if (i < 16) {
      const y = dieT + 22 + i * ((dieH - 44) / 15);
      const c2 = padColors[at(i + 3) % padColors.length];
      const op2 = 0.16 + (at(i + 11) % 4) * 0.07;
      const len2 = 7 + (at(i + 19) % 12);
      parts.push(`<line x1="${dieL}" y1="${y.toFixed(1)}" x2="${dieL + len2}" y2="${y.toFixed(1)}" stroke="${c2}" stroke-opacity="${n2(op2)}" stroke-width="1"/>`);
      parts.push(`<line x1="${dieR}" y1="${y.toFixed(1)}" x2="${dieR - len2}" y2="${y.toFixed(1)}" stroke="${c2}" stroke-opacity="${n2(op2)}" stroke-width="1"/>`);
    }
  }

  // Bond wires from the die edge toward the central mirror axis.
  for (let i = 0; i < 12; i++) {
    const y = dieT + 40 + i * ((dieH - 80) / 11);
    const color = padColors[at(i + 5) % padColors.length];
    const op = 0.05 + (at(i + 21) % 4) * 0.02;
    parts.push(`<line x1="${dieL + 8}" y1="${y.toFixed(1)}" x2="${cx - 40 - (at(i) % 60)}" y2="${MID}" stroke="${color}" stroke-opacity="${n2(op)}" stroke-width="1"/>`);
    parts.push(`<line x1="${dieR - 8}" y1="${y.toFixed(1)}" x2="${cx + 40 + (at(i) % 60)}" y2="${MID}" stroke="${color}" stroke-opacity="${n2(op)}" stroke-width="1"/>`);
  }

  for (let i = 1; i < 9; i++) {
    const y = MID + (i - 4.5) * (dieH / 9);
    parts.push(`<line x1="${dieL + 8}" y1="${y.toFixed(1)}" x2="${dieR - 8}" y2="${y.toFixed(1)}" stroke="#f5f5f7" stroke-opacity="0.05"/>`);
  }

  // Symmetric spectral mirror: each layer's envelope peaks at the centre and
  // decays outward, filling most of the die's height.
  parts.push(`<line x1="${dieL + 8}" y1="${MID}" x2="${dieR - 8}" y2="${MID}" stroke="rgba(245,245,247,.09)"/>`);
  for (let i = 0; i < 8; i++) {
    const amp = 40 + (at(i) % 95);
    const freq = 1.6 + (at(i + 6) % 28) / 10;
    const phase = ((at(i + 12) % 64) / 64) * Math.PI * 2;
    const color = PALETTE[at(i + 18) % PALETTE.length];
    const opacity = 0.22 + (at(i + 24) % 6) * 0.06;
    const width = 1 + (at(i + 28) % 3) * 0.3;
    const top = [];
    const bottom = [];
    for (let x = dieL + 8; x <= dieR - 8; x += 8) {
      const u = (x - cx) / ((dieR - dieL) / 2);
      const envelope = Math.exp(-u * u * 0.75) * (1 - 0.1 * Math.abs(u));
      const y = MID - Math.sin(Math.abs(u) * Math.PI * freq + phase) * amp * envelope;
      top.push([x, y]);
      bottom.push([x, H - y]);
    }
    const path = (pts) => pts.map(([x, y], k) => `${k ? 'L' : 'M'}${x.toFixed(1)} ${y.toFixed(1)}`).join('');
    const stroke = `fill="none" stroke="${color}" stroke-width="${n2(width)}" stroke-linecap="round"`;
    parts.push(`<path d="${path(top)}" ${stroke} stroke-opacity="${n2(opacity)}"/>`);
    parts.push(`<path d="${path(bottom)}" ${stroke} stroke-opacity="${n2(opacity * 0.45)}"/>`);
  }

  // Ruler ticks along the top and bottom die edges.
  for (let i = 0; i < 60; i++) {
    const x = dieL + 12 + i * ((dieW - 24) / 59);
    const major = i % 5 === 0;
    const h = major ? 8 : 3 + (at(i) % 3);
    parts.push(`<line x1="${x.toFixed(1)}" y1="${dieT + 8}" x2="${x.toFixed(1)}" y2="${dieT + 8 + h}" stroke="#f5f5f7" stroke-opacity="${major ? 0.16 : 0.08}" stroke-width="1"/>`);
    parts.push(`<line x1="${x.toFixed(1)}" y1="${dieB - 8}" x2="${x.toFixed(1)}" y2="${dieB - 8 - h}" stroke="#f5f5f7" stroke-opacity="${major ? 0.16 : 0.08}" stroke-width="1"/>`);
  }

  // Central medallion: dashed rings plus a core dot, sitting on the axis.
  const r1 = 20 + (at(1) % 8);
  const r2 = r1 + 12 + (at(2) % 8);
  const r3 = r2 + 16 + (at(3) % 12);
  parts.push(`<circle cx="${cx}" cy="${MID}" r="${r1}" fill="none" stroke="${PALETTE[at(4) % 3]}" stroke-opacity=".75" stroke-width="1.3" stroke-dasharray="${2 + (at(5) % 4)} ${3 + (at(6) % 5)}"/>`);
  parts.push(`<circle cx="${cx}" cy="${MID}" r="${r2}" fill="none" stroke="${PALETTE[at(7) % 3]}" stroke-opacity=".45" stroke-width="1" stroke-dasharray="${1 + (at(8) % 3)} ${4 + (at(9) % 6)}"/>`);
  parts.push(`<circle cx="${cx}" cy="${MID}" r="${r3}" fill="none" stroke="${PALETTE[at(10) % 3]}" stroke-opacity=".24" stroke-width="1" stroke-dasharray="${1 + (at(11) % 2)} ${6 + (at(12) % 8)}"/>`);
  parts.push(`<circle cx="${cx}" cy="${MID}" r="3" fill="${PALETTE[at(13) % 3]}" fill-opacity=".9"/>`);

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
