import { computed, ref } from '../lib/vue.js';
import { node } from '../lib/store.js';
import { copyText } from '../lib/copy.js';

const PALETTE = ['#d4ff7a', '#a78bfa', '#4ade80'];
const W = 1200;
const H = 160;
const MID = H / 2;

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
 * Deterministic identity band: the same node hash always draws the same
 * waveform, stems and medallion, mirrored around the centre line.
 */
const buildSigil = (id) => {
  const bytes = bytesOf(id);
  if (!bytes) return '';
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

export default {
  name: 'node-sigil',
  setup() {
    const nodeId = computed(() => (typeof node.data?.node_id === 'string' ? node.data.node_id : ''));
    const nodeShort = computed(() => (nodeId.value ? `${nodeId.value.slice(0, 8)}…${nodeId.value.slice(-6)}` : ''));
    const art = computed(() => buildSigil(nodeId.value));
    const copyLabel = ref('Copy');
    let copyTimer = 0;
    const copyNodeId = async () => {
      if (!nodeId.value) return;
      const result = await copyText(nodeId.value);
      copyLabel.value = result === 'failed' ? 'Copy failed' : 'Copied';
      clearTimeout(copyTimer);
      copyTimer = setTimeout(() => { copyLabel.value = 'Copy'; }, 1400);
    };
    return { art, nodeId, nodeShort, copyLabel, copyNodeId };
  },
  template: `
    <footer class="page-foot">
      <div class="node-sigil" v-html="art"></div>
      <div class="idrow">
        <span class="k">node</span>
        <code :title="nodeId"><template v-if="nodeId">{{ nodeShort }}</template><template v-else>Loading node identity&hellip;</template></code>
        <button class="cp" type="button" aria-label="Copy node ID" :disabled="!nodeId" @click="copyNodeId">{{ copyLabel }}</button>
      </div>
    </footer>
  `,
};
