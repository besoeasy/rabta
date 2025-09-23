const PALETTE = ['#d4ff7a', '#a78bfa', '#4ade80'];

/** The node id is a 64-char SHA-256 hex digest: read it as 32 bytes. */
const bytesOf = (id) => {
  if (typeof id !== 'string' || !/^[0-9a-f]{64}$/i.test(id)) return null;
  const bytes = [];
  for (let i = 0; i < id.length; i += 2) bytes.push(parseInt(id.slice(i, i + 2), 16));
  return bytes;
};

const n2 = (value) => Number(value.toFixed(2));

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
