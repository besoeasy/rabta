import { computed } from '../lib/vue.js';
import { node } from '../lib/store.js';
import { clamp, fmtBytes, fmtCount, fmtHours, relativeTime } from '../lib/format.js';

export default {
  name: 'eviction-watch',
  setup() {
    const data = computed(() => node.data ?? {});
    const budget = computed(() => data.value.storage?.store_bytes ?? 0);
    const used = computed(() => (data.value.events?.bytes ?? 0) + (data.value.blobs?.claimed_bytes ?? 0));
    const evicting = computed(() => budget.value > 0 && used.value > budget.value);
    const candidates = computed(() => data.value.eviction?.candidates ?? {});
    const event = computed(() => candidates.value.largest_event ?? null);
    // Original TTL is only a display denominator now; the server ranks (and
    // reports) remaining lifetime, so derive the original from the timestamps.
    const ttlHours = computed(() => (event.value?.created_at != null && event.value?.expires_at != null
      ? Math.max(0, Math.floor((event.value.expires_at - event.value.created_at) / 3600))
      : 0));
    const remainingHours = computed(() => (event.value?.remaining_hours != null
      ? Number(event.value.remaining_hours)
      : (event.value?.expires_at
        ? Math.max(0, Math.floor((event.value.expires_at - Date.now() / 1000) / 3600))
        : 0)));
    const ttlText = computed(() => (ttlHours.value > 0 ? fmtHours(ttlHours.value) : '—'));
    const remainingText = computed(() => (event.value?.expires_at ? fmtHours(remainingHours.value) : '—'));
    const ttlBar = computed(() => `${ttlHours.value > 0 ? clamp(remainingHours.value / ttlHours.value * 100) : 0}%`);
    const expiresText = computed(() => (event.value?.expires_at ? fmtHours(remainingHours.value) : '—'));
    const createdText = computed(() => (event.value?.created_at ? relativeTime(event.value.created_at) : '—'));
    const weightValue = computed(() => (event.value
      ? (Number(event.value.envelope_bytes ?? 0) + Number(event.value.blob_bytes ?? 0)) * remainingHours.value
      : null));
    const weightText = computed(() => (weightValue.value != null
      ? weightValue.value.toLocaleString('en-US')
      : null));
    // Compact hero figure (233K-style); the exact value stays in weightText.
    const weightBig = computed(() => {
      if (weightValue.value == null) return '—';
      let v = weightValue.value;
      let unit = '';
      for (const suffix of ['K', 'M', 'B', 'T']) {
        if (v < 1000) break;
        v /= 1000;
        unit = suffix;
      }
      return (unit ? v.toFixed(1).replace(/\.0$/, '') : Math.round(v).toLocaleString('en-US')) + unit;
    });
    const shortId = computed(() => (event.value?.id
      ? `${event.value.id.slice(0, 8)}…${event.value.id.slice(-6)}`
      : 'Event —'));
    const eventHref = computed(() => (event.value?.id ? `/api/v1/events/${encodeURIComponent(event.value.id)}` : '#'));
    const stateText = computed(() => (evicting.value ? 'Storage pressure active' : 'No storage pressure'));
    const envelopeBytes = computed(() => Number(event.value?.envelope_bytes ?? 0));
    const blobBytes = computed(() => Number(event.value?.blob_bytes ?? 0));
    const reclaimBytes = computed(() => Number(event.value?.envelope_bytes ?? 0) + Number(event.value?.blob_bytes ?? 0));
    const splitBytes = computed(() => envelopeBytes.value + blobBytes.value);
    const reclaimText = computed(() => (reclaimBytes.value > 0 ? fmtBytes(reclaimBytes.value) : '—'));
    const envelopeText = computed(() => fmtBytes(envelopeBytes.value));
    const blobText = computed(() => fmtBytes(blobBytes.value));
    const envelopeShare = computed(() => (splitBytes.value > 0 ? `${envelopeBytes.value / splitBytes.value * 100}%` : '0%'));
    const blobShare = computed(() => (splitBytes.value > 0 ? `${blobBytes.value / splitBytes.value * 100}%` : '0%'));
    const candidateCountText = computed(() => fmtCount(candidates.value.events ?? 0));
    const totalReclaimText = computed(() => fmtBytes((candidates.value.envelope_bytes ?? 0) + (candidates.value.blob_bytes ?? 0)));
    return {
      evicting, event, stateText, ttlText, remainingText, ttlBar, expiresText, createdText,
      weightText, weightBig, shortId, eventHref, reclaimText, envelopeText, blobText,
      envelopeShare, blobShare, candidateCountText, totalReclaimText,
    };
  },
  template: `
    <section class="sec" id="eviction" aria-label="Eviction watch">
      <div class="ev-layout">
        <div class="ev-rail">
          <h2 class="ev-title">Eviction watch</h2>
          <span class="ev-state" :class="{ 'is-active': evicting }"><i aria-hidden="true"></i><span :style="{ color: evicting ? 'var(--amber)' : 'var(--green)' }">{{ stateText }}</span></span>
          <div v-if="event" class="ev-id">
            <span class="k">next to evict</span>
            <div class="ev-name">
              <a class="candidate-link" :href="eventHref" target="_blank" rel="noopener noreferrer" :title="event.id">{{ shortId }}</a>
              <span class="ev-coll">{{ event.collection || '—' }}</span>
            </div>
            <div class="ev-meta">created {{ createdText }}</div>
          </div>
        </div>
        <div class="ev-main">
          <template v-if="event">
            <p class="ev-lede">When storage fills, Rabta removes the highest-burden event first — <strong>{{ reclaimText }}</strong> of reclaimable bytes held for <strong>{{ remainingText }}</strong> more hours, an eviction weight of <strong>{{ weightBig }}&nbsp;B&middot;h</strong>. This event carries that burden right now.</p>
            <div class="ev-stats">
              <div class="ev-stat is-hero">
                <b class="ev-big" :title="weightText != null ? weightText + ' B·h' : ''">{{ weightBig }}<small>B&middot;h</small></b>
                <span class="ev-stat-label">eviction weight</span>
                <div class="ev-formula" aria-hidden="true"><span class="ev-chip">{{ reclaimText }}</span><span class="ev-op">&times;</span><span class="ev-chip">{{ remainingText }}</span></div>
                <div class="ev-sub"><span>highest weight</span><span>removed first</span></div>
              </div>
              <div class="ev-stat">
                <b class="ev-big">{{ remainingText }}</b>
                <span class="ev-stat-label">remaining</span>
                <div class="ev-strip" aria-hidden="true"><span class="ev-fill" :style="{ width: ttlBar }"><i class="ev-shimmer"></i></span></div>
                <div class="ev-sub"><span>of {{ ttlText }} ttl</span><span>expires in {{ expiresText }}</span></div>
              </div>
              <div class="ev-stat">
                <b class="ev-big">{{ reclaimText }}</b>
                <span class="ev-stat-label">reclaimable bytes</span>
                <div class="ev-split" aria-hidden="true"><span class="env" :style="{ width: envelopeShare }"></span><span class="blob" :style="{ width: blobShare }"></span></div>
                <div class="ev-sub"><span>envelope {{ envelopeText }}</span><span>blobs {{ blobText }}</span></div>
              </div>
            </div>
            <div class="ev-foot">
              <span>{{ candidateCountText }} candidates &middot; {{ totalReclaimText }} reclaimable in total</span>
              <span>ranked by weight</span>
            </div>
          </template>
          <div v-else class="note">No eligible event candidates right now.</div>
        </div>
      </div>
    </section>
  `,
};
