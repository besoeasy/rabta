import { computed, onMounted, onUnmounted, reactive, ref, watch } from '../lib/vue.js';
import { node } from '../lib/store.js';
import { fmtBytes, fmtCount, relativeTime, relativeUntil } from '../lib/format.js';

const LIMITS = [10, 20, 50];
const SIZE_TTL = 60 * 1000;

export default {
  name: 'recent-events',
  setup() {
    const events = ref([]);
    const limit = ref(20);
    const loaded = ref(false);
    const failed = ref(false);
    const nowMs = ref(Date.now());
    const sizes = reactive({});
    const sizeFailures = reactive({});
    const pending = new Map();
    let etag = null;
    let busy = false;
    let timer = 0;
    let clock = 0;

    const retained = computed(() => fmtCount(node.data?.events?.live));

    const eventSize = (event) => {
      try { return new TextEncoder().encode(JSON.stringify(event)).length; } catch { return null; }
    };
    const sizeEntry = (event) => sizes[event.id] ?? null;
    const sizePending = (event) => !sizeEntry(event) && !sizeFailures[event.id];
    const sizeText = (event) => {
      const entry = sizeEntry(event);
      return entry ? fmtBytes(entry.total) : `${fmtBytes(eventSize(event))}…`;
    };
    const sizeTitle = (event) => {
      const entry = sizeEntry(event);
      if (!entry) return sizeFailures[event.id] ? 'envelope only' : '';
      const blobs = entry.total - entry.envelope;
      return blobs > 0 ? `${fmtBytes(entry.envelope)} envelope + ${fmtBytes(blobs)} blobs` : 'envelope only';
    };

    const loadTotalSize = async (event) => {
      if (typeof event.id !== 'string') return;
      const cached = sizes[event.id];
      if (cached && Date.now() - cached.at < SIZE_TTL) return;
      let request = pending.get(event.id);
      if (!request) {
        request = fetch(`/api/v1/events/${encodeURIComponent(event.id)}/size`, { cache: 'no-store' })
          .then((response) => (response.ok ? response.json() : null))
          .then((data) => {
            if (!data || !Number.isFinite(Number(data.total_size))) throw new Error('no size');
            const entry = {
              total: Number(data.total_size),
              envelope: Number.isFinite(Number(data.envelope_size)) ? Number(data.envelope_size) : eventSize(event),
              at: Date.now(),
            };
            sizes[event.id] = entry;
            return entry;
          })
          .catch(() => { sizeFailures[event.id] = true; return null; })
          .finally(() => pending.delete(event.id));
        pending.set(event.id, request);
      }
      await request;
    };

    const prune = () => {
      const live = new Set(events.value.map((event) => event.id));
      for (const key of Object.keys(sizes)) if (!live.has(key)) delete sizes[key];
      for (const key of Object.keys(sizeFailures)) if (!live.has(key)) delete sizeFailures[key];
    };

    const load = async () => {
      if (busy || document.hidden) return;
      busy = true;
      try {
        const headers = etag ? { 'If-None-Match': etag } : {};
        const response = await fetch(`/api/v1/events?limit=${limit.value}`, { cache: 'no-store', headers });
        if (response.status === 304) return;
        if (!response.ok) throw new Error(`HTTP ${response.status}`);
        etag = response.headers.get('etag') || etag;
        const data = await response.json();
        events.value = Array.isArray(data.events) ? data.events : [];
        failed.value = false;
        prune();
        for (const event of events.value) loadTotalSize(event);
      } catch {
        if (!events.value.length) failed.value = true;
      } finally {
        loaded.value = true;
        busy = false;
      }
    };

    watch(limit, () => { etag = null; load(); });

    const onVisibility = () => { if (!document.hidden) load(); };
    onMounted(() => {
      load();
      timer = setInterval(load, 5000);
      clock = setInterval(() => { nowMs.value = Date.now(); }, 10000);
      document.addEventListener('visibilitychange', onVisibility);
    });
    onUnmounted(() => {
      clearInterval(timer);
      clearInterval(clock);
      document.removeEventListener('visibilitychange', onVisibility);
    });

    const shortId = (id) => (typeof id === 'string' ? `${id.slice(0, 8)}…${id.slice(-6)}` : '—');
    const iso = (timestamp) => (timestamp != null && Number.isFinite(Number(timestamp))
      ? new Date(Number(timestamp) * 1000).toISOString()
      : '');
    const blobCount = (event) => (Array.isArray(event.blobs) ? String(event.blobs.length) : '0');

    return {
      limits: LIMITS,
      events, limit, loaded, failed, retained, shortId, iso, blobCount,
      age: (event) => relativeTime(event.created_at, nowMs.value),
      expiry: (event) => relativeUntil(event.expires_at, nowMs.value),
      sizePending, sizeText, sizeTitle,
    };
  },
  template: `
    <section class="sec" id="events-section" aria-label="Recent events">
      <div class="sec-head">
        <h2>Recent events</h2>
        <span class="limit">
          <select v-model.number="limit" aria-label="Number of recent events to show" title="Number of recent events to show">
            <option v-for="n in limits" :key="n" :value="n">{{ n }}</option>
          </select>
          <span class="meta">{{ retained }} retained</span>
        </span>
      </div>
      <div class="table-wrap" tabindex="0" role="region" aria-label="Recent events table">
        <table class="event-table">
          <caption class="sr-only">Recent events on this node</caption>
          <thead><tr><th scope="col">Age</th><th scope="col">Expires</th><th scope="col">Event</th><th scope="col">Collection</th><th scope="col">Blobs</th><th scope="col" title="Envelope plus attached blobs">Size</th></tr></thead>
          <tbody>
            <tr v-if="!events.length">
              <td class="events-empty" colspan="6" :style="failed ? { color: 'var(--amber)' } : null">{{ failed ? 'Recent events are temporarily unavailable.' : (loaded ? 'No live events yet.' : 'Loading recent events…') }}</td>
            </tr>
            <tr v-for="event in events" :key="event.id">
              <td class="dim" data-label="Age" :title="iso(event.created_at)">{{ age(event) }}</td>
              <td class="dim" data-label="Expires" :title="iso(event.expires_at)">{{ expiry(event) }}</td>
              <td data-label="Event"><a :href="'/api/v1/events/' + encodeURIComponent(event.id)" target="_blank" rel="noopener noreferrer" :title="event.id">{{ shortId(event.id) }}</a></td>
              <td data-label="Collection" :title="event.collection || ''">{{ event.collection || '—' }}</td>
              <td data-label="Blobs">{{ blobCount(event) }}</td>
              <td class="dim" data-label="Size" :class="{ 'size-pending': sizePending(event) }" :title="sizeTitle(event)">{{ sizeText(event) }}</td>
            </tr>
          </tbody>
        </table>
      </div>
    </section>
  `,
};
