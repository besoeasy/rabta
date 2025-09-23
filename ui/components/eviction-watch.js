import { computed } from '../lib/vue.js';
import { node } from '../lib/store.js';
import { fmtBytes, fmtCount, fmtHours, relativeTime, sweepAge } from '../lib/format.js';

export default {
  name: 'eviction-watch',
  setup() {
    const data = computed(() => node.data ?? {});
    const budget = computed(() => data.value.storage?.store_bytes ?? 0);
    const used = computed(() => (data.value.events?.bytes ?? 0) + (data.value.blobs?.claimed_bytes ?? 0));
    const evicting = computed(() => budget.value > 0 && used.value > budget.value);
    const eviction = computed(() => data.value.eviction ?? {});
    const candidates = computed(() => eviction.value.candidates ?? {});
    const event = computed(() => candidates.value.largest_event ?? null);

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
    const createdText = computed(() => (event.value?.created_at ? relativeTime(event.value.created_at) : '—'));

    const envelopeBytes = computed(() => Number(event.value?.envelope_bytes ?? 0));
    const blobBytes = computed(() => Number(event.value?.blob_bytes ?? 0));
    const reclaimBytes = computed(() => envelopeBytes.value + blobBytes.value);
    const weightValue = computed(() => (event.value ? reclaimBytes.value * remainingHours.value : null));
    const weightText = computed(() => (weightValue.value != null ? weightValue.value.toLocaleString('en-US') : ''));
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
      : '—'));
    const eventHref = computed(() => (event.value?.id ? `/api/v1/events/${encodeURIComponent(event.value.id)}` : '#'));
    const reclaimText = computed(() => (reclaimBytes.value > 0 ? fmtBytes(reclaimBytes.value) : '—'));
    const envBlobLine = computed(() => `env ${fmtBytes(envelopeBytes.value)} · blobs ${fmtBytes(blobBytes.value)}`);
    const candidateCountText = computed(() => fmtCount(candidates.value.events ?? 0));
    const totalReclaimText = computed(() => `${fmtBytes((candidates.value.envelope_bytes ?? 0) + (candidates.value.blob_bytes ?? 0))} total`);

    const eventsEvictedText = computed(() => fmtCount(eviction.value.events_evicted ?? 0));
    const blobsEvictedText = computed(() => fmtCount(eviction.value.blobs_evicted ?? 0));
    const bytesReclaimedText = computed(() => `${fmtBytes(eviction.value.bytes_reclaimed ?? 0)} reclaimed`);
    const unclaimedEvictedText = computed(() => fmtCount(eviction.value.unclaimed_blobs_evicted ?? 0));
    const unclaimedReclaimedText = computed(() => fmtBytes(eviction.value.unclaimed_bytes_reclaimed ?? 0));

    const sweepMetaText = computed(() => {
      const last = data.value.reaper?.last_sweep_at;
      const age = last ? Math.max(0, Math.floor(Date.now() / 1000 - last)) : null;
      const intervalS = Number(data.value.reaper?.interval_s ?? 0);
      const every = intervalS > 0 ? ` · every ${intervalS >= 60 ? `${Math.round(intervalS / 60)}m` : `${intervalS}s`}` : '';
      return `${sweepAge(age).toLowerCase()}${every}`;
    });
    const sweepIntervalText = computed(() => {
      const intervalS = Number(data.value.reaper?.interval_s ?? 0);
      if (intervalS <= 0) return 'reaper idle';
      return `next pass every ${intervalS >= 60 ? `${Math.round(intervalS / 60)}m` : `${intervalS}s`}`;
    });

    const stateLabel = computed(() => (evicting.value ? 'pressure active' : 'idle'));
    const stubStatus = computed(() => (evicting.value ? 'pressure active · removing' : 'idle · standing by'));

    return {
      evicting, event, ttlText, remainingText, createdText,
      weightText, weightBig, shortId, eventHref, reclaimText, envBlobLine,
      candidateCountText, totalReclaimText,
      eventsEvictedText, blobsEvictedText, bytesReclaimedText,
      unclaimedEvictedText, unclaimedReclaimedText,
      sweepMetaText, sweepIntervalText, stateLabel, stubStatus,
    };
  },
  template: `
    <section class="sec" id="eviction" aria-label="Eviction watch">
      <div class="sec-head">
        <h2>Eviction watch</h2>
        <span class="ev-head-right">
          <span class="ev-sweep-meta">{{ sweepMetaText }}</span>
          <span class="status-pill" :class="evicting ? 'warn' : 'ok'">{{ stateLabel }}</span>
        </span>
      </div>
      <div v-if="event" class="ec-ticket" :class="{ 'is-warn': evicting }">
        <div class="ec-stub">
          <span class="ec-rank">QUEUE #1</span>
          <div class="ec-weight num" :title="weightText ? weightText + ' B·h' : ''">
            <span>{{ weightBig }}</span>
            <small>B&middot;h weight</small>
          </div>
          <span class="ev-sweep-meta">{{ stubStatus }}</span>
        </div>
        <div class="ec-body">
          <div class="ec-fields">
            <div class="ec-field">
              <span class="ec-k">Event ID</span>
              <b><a class="ec-link" :href="eventHref" target="_blank" rel="noopener noreferrer" :title="event.id">{{ shortId }}</a></b>
              <small>created {{ createdText }}</small>
            </div>
            <div class="ec-field">
              <span class="ec-k">Collection</span>
              <b class="ec-coll">{{ event.collection || '—' }}</b>
              <small>ranked by B&middot;h</small>
            </div>
            <div class="ec-field">
              <span class="ec-k">Remaining TTL</span>
              <b>{{ remainingText }}</b>
              <small>of {{ ttlText }} ttl</small>
            </div>
            <div class="ec-field">
              <span class="ec-k">Reclaimable</span>
              <b>{{ reclaimText }}</b>
              <small>{{ envBlobLine }}</small>
            </div>
            <div class="ec-field">
              <span class="ec-k">Candidates</span>
              <b>{{ candidateCountText }}</b>
              <small>{{ totalReclaimText }}</small>
            </div>
            <div class="ec-field">
              <span class="ec-k">Lifetime evicted</span>
              <b>{{ eventsEvictedText }}</b>
              <small>{{ bytesReclaimedText }}</small>
            </div>
          </div>
          <div class="ec-foot">
            <span>Blobs evicted <b>{{ blobsEvictedText }}</b></span>
            <span>Unclaimed purged <b>{{ unclaimedEvictedText }}</b> (<b>{{ unclaimedReclaimedText }}</b>)</span>
            <span>{{ sweepIntervalText }}</span>
          </div>
        </div>
      </div>
      <div v-else class="ec-empty">No eligible event candidates right now.</div>
    </section>
  `,
};
