import { computed } from '../lib/vue.js';
import { node } from '../lib/store.js';
import { clamp, fmtBytes, fmtBytesIn, fmtCount, fmtShare } from '../lib/format.js';

export default {
  name: 'storage-panel',
  setup() {
    const data = computed(() => node.data ?? {});
    const budget = computed(() => data.value.storage?.store_bytes ?? 0);
    const events = computed(() => data.value.events?.bytes ?? 0);
    const claimed = computed(() => data.value.blobs?.claimed_bytes ?? 0);
    const used = computed(() => events.value + claimed.value);
    const unclaimed = computed(() => Math.max(0, (data.value.blobs?.bytes ?? 0) - claimed.value));
    const total = computed(() => events.value + claimed.value + unclaimed.value);
    const denom = computed(() => (budget.value > 0 ? budget.value : total.value || 1));
    const usedShare = computed(() => (denom.value > 0 ? clamp(used.value / denom.value * 100) : 0));
    const free = computed(() => Math.max(budget.value - used.value, 0));
    const pctText = computed(() => (budget.value > 0 ? `${fmtShare(used.value, budget.value)} of ${fmtBytes(budget.value)}` : 'No budget set'));
    const donutLabel = computed(() => `Storage use: ${fmtBytes(used.value)} of ${budget.value > 0 ? fmtBytes(budget.value) : 'no budget'} (${fmtShare(used.value, denom.value)})`);
    const liveBlobs = computed(() => data.value.blobs?.live ?? 0);
    const unclaimedBlobs = computed(() => data.value.blobs?.unclaimed ?? 0);
    const rows = computed(() => [
      { key: 'events', cls: 'ev', label: 'Events', count: fmtCount(data.value.events?.live ?? 0), bytes: events.value },
      { key: 'claimed', cls: 'cl', label: 'Claimed blobs', count: fmtCount(Math.max(0, liveBlobs.value - unclaimedBlobs.value)), bytes: claimed.value },
      { key: 'unclaimed', cls: 'un', label: 'Unclaimed blobs', count: fmtCount(unclaimedBlobs.value), bytes: unclaimed.value },
    ].map((row) => ({ ...row, bytesText: fmtBytes(row.bytes), share: fmtShare(row.bytes, denom.value) })));
    const zoomTotal = computed(() => (total.value > 0 ? total.value : 1));
    const zoom = computed(() => ({
      events: (events.value / zoomTotal.value * 100).toFixed(3),
      claimed: (claimed.value / zoomTotal.value * 100).toFixed(3),
      unclaimed: (unclaimed.value / zoomTotal.value * 100).toFixed(3),
    }));
    const freeText = computed(() => (budget.value > 0 ? fmtBytesIn(free.value, budget.value) : '—'));
    const freeShare = computed(() => (budget.value > 0 ? fmtShare(free.value, denom.value) : '—'));
    return {
      pctText, donutLabel, usedShare, rows, zoom, freeText, freeShare,
      liveEventsText: computed(() => fmtCount(data.value.events?.live ?? 0)),
      liveBlobsText: computed(() => fmtCount(liveBlobs.value)),
      maxBlobText: computed(() => fmtBytes(data.value.blobs?.max_single_bytes ?? 0)),
    };
  },
  template: `
    <section class="sec storage-section" id="storage" aria-label="Storage">
      <div class="sec-head"><h2>Storage</h2><span class="meta">{{ pctText }}</span></div>
      <div class="storage-split">
        <div class="storage-donut">
          <div class="donut" role="img" :aria-label="donutLabel">
            <svg viewBox="0 0 120 120" aria-hidden="true">
              <circle class="d-track" cx="60" cy="60" r="52"/>
              <circle class="d-used" cx="60" cy="60" r="52" pathLength="100" :style="{ strokeDasharray: usedShare + ' 100' }"/>
            </svg>
            <div class="d-core"><span>used</span></div>
          </div>
        </div>
        <div class="storage-ledger" aria-label="Storage breakdown">
          <div class="srow" v-for="row in rows" :key="row.key">
            <i :class="row.cls"></i>
            <span>{{ row.label }} <small class="cnt">{{ row.count }}</small></span>
            <b>{{ row.bytesText }}</b>
            <em>{{ row.share }}</em>
          </div>
          <div class="srow"><i class="fr"></i><span>Free</span><b>{{ freeText }}</b><em>{{ freeShare }}</em></div>
          <div class="zoom">
            <span class="k">on disk, magnified</span>
            <div class="zoom-bar" aria-hidden="true">
              <i :style="{ flexGrow: zoom.events }"></i><i :style="{ flexGrow: zoom.claimed }"></i><i :style="{ flexGrow: zoom.unclaimed }"></i><u></u>
            </div>
          </div>
        </div>
      </div>
      <div class="storage-totals">
        <span>events <b>{{ liveEventsText }}</b></span>
        <span>blobs <b>{{ liveBlobsText }}</b></span>
        <span>max blob <b>{{ maxBlobText }}</b></span>
      </div>
      <p class="storage-caption">Events plus claimed and unclaimed blobs on disk, measured against the node budget.</p>
    </section>
  `,
};
