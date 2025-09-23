import { node, startNodePolling } from './lib/store.js';
import { fmtUptime } from './lib/format.js';
import VitalsGrid from './components/vitals-grid.js';
import StoragePanel from './components/storage-panel.js';
import EvictionWatch from './components/eviction-watch.js';
import SyncBattery from './components/sync-battery.js';
import RecentEvents from './components/recent-events.js';
import NodeStatus from './components/node-status.js';
import ProtocolStrip from './components/protocol-strip.js';
import SharedCanvas from './components/shared-canvas.js';
import AgentPrompt from './components/agent-prompt.js';
import NodeSigil from './components/node-sigil.js';

const { createApp, computed } = Vue;

const App = {
  setup() {
    startNodePolling();
    const versionText = computed(() => (node.data?.version ? 'v' + node.data.version : 'v…'));
    const online = computed(() => node.data != null && !node.error);
    const onlineText = computed(() => (online.value ? 'Node online' : 'Connecting…'));
    const uptimeValue = computed(() => (node.data?.uptime_s != null ? fmtUptime(node.data.uptime_s) : ''));
    return { versionText, online, onlineText, uptimeValue };
  },
};

const app = createApp(App);
app.component('vitals-grid', VitalsGrid);
app.component('storage-panel', StoragePanel);
app.component('eviction-watch', EvictionWatch);
app.component('sync-battery', SyncBattery);
app.component('recent-events', RecentEvents);
app.component('node-status', NodeStatus);
app.component('protocol-strip', ProtocolStrip);
app.component('shared-canvas', SharedCanvas);
app.component('agent-prompt', AgentPrompt);
app.component('node-sigil', NodeSigil);
app.mount('#app');
