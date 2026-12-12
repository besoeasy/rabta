import { computed } from '../lib/vue.js';
import { node } from '../lib/store.js';
import { clamp, fmtBytes, fmtCount, fmtRate, hostOf, num, originOf, syncAge } from '../lib/format.js';
import { identityMark } from '../lib/sigil.js';

export default {
  name: 'node-status',
  setup() {
    const data = computed(() => node.data ?? {});
    const nodeId = computed(() => (typeof data.value.node_id === 'string' ? data.value.node_id : ''));
    const nodeShort = computed(() => (nodeId.value ? `${nodeId.value.slice(0, 8)}…${nodeId.value.slice(-6)}` : ''));
    const mark = computed(() => identityMark(nodeId.value));
    const peers = computed(() => {
      const items = Array.isArray(data.value.peers?.items) ? data.value.peers.items : [];
      const configured = new Set((Array.isArray(data.value.sync) ? data.value.sync : []).map(originOf));
      if (!configured.size) return [];
      return items
        .filter((peer) => configured.has(originOf(peer.url)))
        .map((peer) => {
          const battery = peer.battery;
          const errored = peer.last_error_at != null && (peer.last_success_at == null || peer.last_error_at > peer.last_success_at);
          const pct = battery && battery.max > 0 ? clamp(battery.remaining / battery.max * 100) : null;
          const title = [hostOf(peer.url)];
          if (battery && battery.max > 0) title.push(`${num(battery.remaining)} / ${num(battery.max)}`);
          if (peer.last_error) title.push(`Last error: ${peer.last_error}`);
          return {
            ...peer,
            errored,
            pct,
            host: hostOf(peer.url),
            title: title.join(' · '),
            when: errored ? `${syncAge(peer.last_success_at)} · last attempt failed` : syncAge(peer.last_success_at),
          };
        });
    });
    const erroredPeers = computed(() => peers.value.filter((peer) => peer.errored));
    const peerLine = computed(() => {
      if (erroredPeers.value.length) {
        const peer = erroredPeers.value[0];
        return `${peer.last_success_at == null ? 'not synced yet' : syncAge(peer.last_success_at).toLowerCase()} · last attempt failed`;
      }
      if (peers.value.length) return syncAge(Math.max(...peers.value.map((peer) => peer.last_success_at || 0))).toLowerCase();
      return 'no peers connected';
    });
    const configuredPeers = computed(() => (Array.isArray(data.value.sync) ? data.value.sync.length : 0));
    const peerStateText = computed(() => (peers.value.length
      ? peerLine.value
      : configuredPeers.value ? 'No peer connected yet' : 'No peers configured'));
    const peerStateDetail = computed(() => {
      if (erroredPeers.value.length) return erroredPeers.value[0].last_error || 'no error detail';
      if (peers.value.length) return 'all peers reachable';
      return configuredPeers.value
        ? 'The configured peer has not synced yet. Check its URL and network.'
        : 'Set SYNC on the relay to start replicating.';
    });
    const peerDotClass = computed(() => (erroredPeers.value.length ? 'bad' : peers.value.length ? 'live' : ''));

    const battery = computed(() => data.value.peers?.local_battery ?? null);
    const pct = computed(() => (battery.value && battery.value.max > 0
      ? clamp(battery.value.remaining / battery.value.max * 100)
      : null));
    const pctText = computed(() => (pct.value == null ? '—' : Math.round(pct.value) + '%'));
    const battMode = computed(() => battery.value?.mode ?? '—');
    const batteryWarn = computed(() => battery.value != null && battMode.value !== 'readwrite');
    const batterySub = computed(() => {
      const b = battery.value;
      if (!b || !(b.max > 0)) return '';
      const regenRate = data.value.limits?.battery?.regen_per_sec;
      const regen = regenRate != null ? `+${fmtRate(regenRate)}` : '';
      return [regen, `${fmtCount(b.remaining)} / ${fmtCount(b.max)}`].filter(Boolean).join(' · ');
    });

    const budget = computed(() => data.value.storage?.store_bytes ?? 0);
    const used = computed(() => (data.value.events?.bytes ?? 0) + (data.value.blobs?.claimed_bytes ?? 0));
    const evicting = computed(() => budget.value > 0 && used.value > budget.value);
    const eventsSub = computed(() => fmtBytes(data.value.events?.bytes ?? 0));
    const blobsSub = computed(() => {
      const live = data.value.blobs?.live ?? 0;
      const unclaimed = data.value.blobs?.unclaimed ?? 0;
      return `claimed ${fmtCount(Math.max(0, live - unclaimed))} · unclaimed ${fmtCount(unclaimed)}`;
    });

    return {
      peers, peerStateText, peerStateDetail, peerDotClass, configuredPeers,
      battery, pct, pctText, battMode, batteryWarn, batterySub, evicting,
      nodeId, nodeShort, mark, eventsSub, blobsSub,
      eventsText: computed(() => fmtCount(data.value.events?.live ?? 0)),
      blobsText: computed(() => fmtCount(data.value.blobs?.live ?? 0)),
    };
  },
  template: `
    <div class="console-wrap" id="console">
      <div class="console rise" style="--d:.4s">
        <div class="con-layout">
          <div class="con-rail">
            <h2 class="con-title">Node status</h2>
            <span class="meta sec-id">
              <span class="node-mark" v-html="mark" :title="nodeId"></span>
              <code v-if="nodeShort">{{ nodeShort }}</code>
              <span class="live-tag">live</span>
            </span>
            <p class="con-lede">This node replicates with <strong>{{ peers.length }} of {{ configuredPeers }} configured peers</strong> — battery at <strong>{{ pctText }}</strong> in <strong>{{ battMode }}</strong> mode, holding <strong>{{ eventsText }}</strong> events and <strong>{{ blobsText }}</strong> blobs.</p>
          </div>
          <div class="con-content">
            <div class="con-stats">
              <div class="con-stat is-hero" :class="{ 'is-warn': batteryWarn }">
                <b class="con-big">{{ pctText }}</b>
                <span class="con-stat-label">sync battery &middot; {{ battMode }}</span>
                <div class="con-track" aria-hidden="true"><i :style="{ width: (pct ?? 0) + '%' }"></i></div>
                <div class="con-sub" v-if="batterySub">{{ batterySub }}</div>
              </div>
              <div class="con-stat">
                <b class="con-big">{{ peers.length }}</b>
                <span class="con-stat-label">peers connected</span>
                <small class="con-stat-sub">{{ peerStateText }}</small>
              </div>
              <div class="con-stat">
                <b class="con-big">{{ eventsText }}</b>
                <span class="con-stat-label">events</span>
                <small class="con-stat-sub">{{ eventsSub }}</small>
              </div>
              <div class="con-stat">
                <b class="con-big">{{ blobsText }}</b>
                <span class="con-stat-label">blobs</span>
                <small class="con-stat-sub">{{ blobsSub }}</small>
              </div>
            </div>
            <div class="con-peers" id="peers">
              <div v-if="peers.length">
                <div class="node-list">
                  <div class="node" v-for="peer in peers" :key="peer.url" :title="peer.title">
                    <span class="dot" :class="peer.errored ? 'bad' : 'live'"></span>
                    <div><span class="host">{{ peer.host }}</span><span class="when" :class="{ bad: peer.errored }">{{ peer.when }}</span></div>
                    <div class="meter"><i :style="{ width: (peer.pct ?? 0) + '%' }"></i></div>
                    <span class="pc">{{ peer.pct == null ? '—' : Math.round(peer.pct) + '%' }}</span>
                  </div>
                </div>
              </div>
              <div class="peer-setup" v-else>
                <span class="peer-state-text"><i class="peer-dot" :class="peerDotClass" aria-hidden="true"></i>{{ peerStateText }}</span>
                <code class="peer-sync-example">SYNC=https://peer.example.com</code>
                <a class="peer-docs" href="https://github.com/besoeasy/rabta" target="_blank" rel="noopener noreferrer">Peer docs &nearr;</a>
              </div>
            </div>
            <div class="con-foot">
              <span class="con-foot-item">Eviction <span class="status-pill" :class="evicting ? 'warn' : 'ok'">{{ evicting ? 'pressure' : 'idle' }}</span></span>
              <span class="con-foot-detail">{{ peerStateDetail }}</span>
            </div>
          </div>
        </div>
      </div>
    </div>
  `,
};
