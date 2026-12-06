import { computed } from '../lib/vue.js';
import { node } from '../lib/store.js';
import { clamp, fmtBytes, fmtHours } from '../lib/format.js';

export default {
  name: 'eviction-watch',
  setup() {
    const data = computed(() => node.data ?? {});
    const budget = computed(() => data.value.storage?.store_bytes ?? 0);
    const used = computed(() => data.value.storage?.used_bytes ?? 0);
    const evicting = computed(() => budget.value > 0 && used.value > budget.value);
    const candidates = computed(() => data.value.eviction?.candidates ?? {});
    const event = computed(() => candidates.value.largest_event ?? null);
    const reclaimable = computed(() => candidates.value.reclaimable_bytes ?? 0);
    const ttlHours = computed(() => Number(event.value?.ttl_hours ?? 0));
    const remainingHours = computed(() => (event.value?.expires_at
      ? Math.max(0, Math.floor((event.value.expires_at - Date.now() / 1000) / 3600))
      : 0));
    const ttlText = computed(() => (ttlHours.value > 0
      ? `${fmtHours(ttlHours.value)} / ${fmtHours(remainingHours.value)} left`
      : '—'));
    const ttlBar = computed(() => `${ttlHours.value > 0 ? clamp(remainingHours.value / ttlHours.value * 100) : 0}%`);
    const weightText = computed(() => (event.value?.weight != null
      ? Number(event.value.weight).toLocaleString('en-US')
      : null));
    const shortId = computed(() => (event.value?.id
      ? `${event.value.id.slice(0, 8)}…${event.value.id.slice(-6)}`
      : 'Event —'));
    const eventHref = computed(() => (event.value?.id ? `/api/v1/events/${encodeURIComponent(event.value.id)}` : '#'));
    const stateText = computed(() => (evicting.value ? 'Storage pressure active' : 'No storage pressure'));
    return {
      evicting, event, reclaimable, ttlText, ttlBar, weightText, shortId, eventHref, stateText,
      reclaimableText: computed(() => (reclaimable.value > 0 ? fmtBytes(reclaimable.value) : '—')),
    };
  },
  template: `
    <section class="sec" id="eviction" aria-label="Eviction watch">
      <div class="sec-head">
        <h2>Eviction watch</h2>
        <span class="ev-state" :class="{ 'is-active': evicting }"><i aria-hidden="true"></i><span :style="{ color: evicting ? 'var(--amber)' : 'var(--green)' }">{{ stateText }}</span></span>
      </div>
      <div v-if="event">
        <div class="ev-rows">
          <div class="ev-row">
            <div class="ev-top">
              <span class="k">next event</span>
              <span class="ev-idwrap">
                <a class="candidate-link" :href="eventHref" target="_blank" rel="noopener noreferrer" :title="event.id">{{ shortId }}</a>
                <span class="ev-coll">{{ event.collection || '—' }}</span>
              </span>
            </div>
            <div class="ev-strip" aria-hidden="true"><span class="ev-march"></span></div>
          </div>
          <div class="ev-row">
            <div class="ev-top"><span class="k">ttl / remaining</span><b>{{ ttlText }}</b></div>
            <div class="ev-strip" aria-hidden="true"><span class="ev-fill" :style="{ width: ttlBar }"><i class="ev-shimmer"></i></span></div>
          </div>
          <div class="ev-row">
            <div class="ev-top"><span class="k">eviction weight</span><b><template v-if="weightText != null">{{ weightText }} <small>B&middot;h</small></template><template v-else>&mdash;</template></b></div>
            <div class="ev-strip ev-eq" aria-hidden="true"><i></i><i></i><i></i><i></i><i></i><i></i><i></i><i></i><i></i><i></i><i></i><i></i></div>
          </div>
        </div>
        <div class="ev-foot">
          <span><b>{{ reclaimableText }}</b> reclaimable</span>
        </div>
      </div>
      <div v-else><div class="note">No eligible event candidates right now.</div></div>
    </section>
  `,
};
