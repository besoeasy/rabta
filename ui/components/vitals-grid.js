import { computed } from '../lib/vue.js';
import { node } from '../lib/store.js';
import { fmtBytes, fmtCount, fmtRate, fmtUptime, sweepAge } from '../lib/format.js';
import { useCountUp } from '../lib/motion.js';

export default {
  name: 'vitals-grid',
  setup() {
    const events = computed(() => node.data?.events?.live ?? 0);
    const blobs = computed(() => node.data?.blobs?.live ?? 0);
    const storage = computed(() => node.data?.storage?.used_bytes ?? 0);
    const eventsText = useCountUp(events, (v) => fmtCount(Math.round(v)));
    const blobsText = useCountUp(blobs, (v) => fmtCount(Math.round(v)));
    const storageText = useCountUp(storage, (v) => fmtBytes(Math.round(v)));
    const uptime = computed(() => fmtUptime(node.data?.uptime_s));
    const regen = computed(() => {
      const rate = node.data?.limits?.battery?.regen_per_sec;
      return rate != null ? fmtRate(rate) : '—';
    });
    const sweep = computed(() => {
      const at = node.data?.reaper?.last_sweep_at;
      const age = at ? Math.max(0, Math.floor(Date.now() / 1000 - at)) : null;
      return age == null ? 'No sweep yet' : sweepAge(age).replace(/^Swept /, '');
    });
    const storageSub = computed(() => {
      const budget = node.data?.storage?.store_bytes ?? 0;
      return budget > 0 ? `of ${fmtBytes(budget)}` : 'no budget';
    });
    return { eventsText, blobsText, storageText, uptime, regen, sweep, storageSub };
  },
  template: `
    <div class="vitals" role="group" aria-label="Node vitals">
      <div class="vital" style="--d:.4s"><span class="k">live events</span><b>{{ eventsText }}</b><small>retained</small></div>
      <div class="vital" style="--d:.46s"><span class="k">blobs</span><b>{{ blobsText }}</b><small>stored</small></div>
      <div class="vital" style="--d:.52s"><span class="k">storage</span><b>{{ storageText }}</b><small>{{ storageSub }}</small></div>
      <div class="vital" style="--d:.58s"><span class="k">uptime</span><b>{{ uptime }}</b><small>since start</small></div>
      <div class="vital" style="--d:.64s"><span class="k">regen</span><b>{{ regen }}</b><small>units / sec</small></div>
      <div class="vital" style="--d:.7s"><span class="k">last sweep</span><b>{{ sweep }}</b><small>reaper pass</small></div>
    </div>
  `,
};
