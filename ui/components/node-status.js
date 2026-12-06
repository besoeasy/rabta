import { computed } from '../lib/vue.js';
import { node } from '../lib/store.js';
import { clamp, fmtCount, hostOf, num, originOf, syncAge } from '../lib/format.js';

export default {
  name: 'node-status',
  setup() {
    const data = computed(() => node.data ?? {});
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
    const peerDetail = computed(() => {
      if (erroredPeers.value.length) return erroredPeers.value[0].last_error || 'no error detail';
      return peers.value.length ? 'all peers reachable' : '';
    });
    const configuredPeers = computed(() => (Array.isArray(data.value.sync) ? data.value.sync.length : 0));
    const peerIssues = computed(() => peers.value.filter((peer) => peer.errored).length);
    const peerSummary = computed(() => (configuredPeers.value
      ? `${configuredPeers.value} configured · ${peerIssues.value} with recent errors`
      : 'No peers configured'));

    const battery = computed(() => data.value.peers?.local_battery ?? null);
    const pct = computed(() => (battery.value && battery.value.max > 0
      ? clamp(battery.value.remaining / battery.value.max * 100)
      : null));
    const pctText = computed(() => (pct.value == null ? '—' : Math.round(pct.value) + '%'));
    const battMode = computed(() => battery.value?.mode ?? '—');

    const budget = computed(() => data.value.storage?.store_bytes ?? 0);
    const used = computed(() => data.value.storage?.used_bytes ?? 0);
    const evicting = computed(() => budget.value > 0 && used.value > budget.value);

    return {
      peers, peerLine, peerDetail, peerSummary, configuredPeers,
      peerLineOk: computed(() => !erroredPeers.value.length && peers.value.length > 0),
      battery, pct, pctText, battMode, evicting,
      eventsText: computed(() => fmtCount(data.value.events?.live ?? 0)),
      blobsText: computed(() => fmtCount(data.value.blobs?.live ?? 0)),
    };
  },
  template: `
    <div class="console-wrap" id="console">
      <div class="console rise" style="--d:.4s">
        <div class="sec-head">
          <h2>Node status</h2>
          <span class="meta"><span class="live-tag">live</span></span>
        </div>
        <div class="status-grid">
          <div class="status-block" :class="{ 'is-empty': !peers.length }" id="peers">
            <div class="k">peers <span class="count" v-if="peers.length">{{ peers.length }} {{ peers.length === 1 ? 'node' : 'nodes' }}</span></div>
            <div class="peer-state"><b :class="{ 'is-ok': peerLineOk }">{{ peerLine }}</b><span class="muted">{{ peerDetail }}</span></div>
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
            <div class="con-empty" v-else>
              <b>{{ configuredPeers ? 'No peer connected yet' : 'No peers configured' }}</b>
              <span v-if="configuredPeers">The configured peer has not synced yet. Check its URL and network.</span>
              <span v-else>Set <code>SYNC</code> to a peer URL to start replicating.</span>
            </div>
            <div class="status-note">{{ peerSummary }}</div>
          </div>
          <div class="status-block">
            <div class="k">sync battery</div>
            <div class="con-val"><span>{{ pctText }}</span><small>{{ battMode }}</small></div>
            <div class="con-track" aria-hidden="true"><i :style="{ width: (pct ?? 0) + '%' }"></i></div>
          </div>
          <div class="status-block">
            <div class="k">data</div>
            <div class="status-row"><span>events</span><b>{{ eventsText }}</b></div>
            <div class="status-row"><span>blobs</span><b>{{ blobsText }}</b></div>
            <div class="status-row"><span>eviction</span><b :style="{ color: evicting ? 'var(--amber)' : 'var(--green)' }">{{ evicting ? 'pressure' : 'idle' }}</b></div>
          </div>
        </div>
      </div>
    </div>
  `,
};
