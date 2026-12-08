import { computed, ref } from '../lib/vue.js';
import { node } from '../lib/store.js';
import { copyText } from '../lib/copy.js';
import { identityBand } from '../lib/sigil.js';

export default {
  name: 'node-sigil',
  setup() {
    const nodeId = computed(() => (typeof node.data?.node_id === 'string' ? node.data.node_id : ''));
    const nodeShort = computed(() => (nodeId.value ? `${nodeId.value.slice(0, 8)}…${nodeId.value.slice(-6)}` : ''));
    const art = computed(() => identityBand(nodeId.value));
    const copyLabel = ref('Copy');
    let copyTimer = 0;
    const copyNodeId = async () => {
      if (!nodeId.value) return;
      const result = await copyText(nodeId.value);
      copyLabel.value = result === 'failed' ? 'Copy failed' : 'Copied';
      clearTimeout(copyTimer);
      copyTimer = setTimeout(() => { copyLabel.value = 'Copy'; }, 1400);
    };
    return { art, nodeId, nodeShort, copyLabel, copyNodeId };
  },
  template: `
    <footer class="page-foot">
      <div class="node-sigil" v-html="art"></div>
      <div class="idrow">
        <span class="k">node</span>
        <code :title="nodeId"><template v-if="nodeId">{{ nodeShort }}</template><template v-else>Loading node identity&hellip;</template></code>
        <button class="cp" type="button" aria-label="Copy node ID" :disabled="!nodeId" @click="copyNodeId">{{ copyLabel }}</button>
      </div>
    </footer>
  `,
};
