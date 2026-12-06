import { node, startNodePolling } from './lib/store.js';
import { copyText } from './lib/copy.js';
import VitalsGrid from './components/vitals-grid.js';
import StoragePanel from './components/storage-panel.js';
import EvictionWatch from './components/eviction-watch.js';
import SyncBattery from './components/sync-battery.js';
import RecentEvents from './components/recent-events.js';
import NodeStatus from './components/node-status.js';
import ProtocolStrip from './components/protocol-strip.js';
import SharedCanvas from './components/shared-canvas.js';
import AgentPrompt from './components/agent-prompt.js';

const { createApp, computed, ref } = Vue;

const App = {
  setup() {
    startNodePolling();
    const versionText = computed(() => (node.data?.version ? 'v' + node.data.version : 'v…'));
    const nodeId = computed(() => (typeof node.data?.node_id === 'string' ? node.data.node_id : ''));
    const nodeShort = computed(() => (nodeId.value ? `${nodeId.value.slice(0, 8)}…${nodeId.value.slice(-6)}` : ''));
    const copyLabel = ref('Copy');
    let copyTimer = 0;
    const copyNodeId = async () => {
      if (!nodeId.value) return;
      const result = await copyText(nodeId.value);
      copyLabel.value = result === 'failed' ? 'Copy failed' : 'Copied';
      clearTimeout(copyTimer);
      copyTimer = setTimeout(() => { copyLabel.value = 'Copy'; }, 1400);
    };
    return { versionText, nodeId, nodeShort, copyLabel, copyNodeId };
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
app.mount('#app');
