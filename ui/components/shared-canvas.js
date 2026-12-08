import { computed, onMounted, onUnmounted, ref } from '../lib/vue.js';

const COLLECTION = 'shared/canvas';
const WIDTH = 1000;
const HEIGHT = 500;
const MAX_POINTS = 1024;
const MIN_STEP = 2;
const COLORS = ['#c7f36b', '#79d4c5', '#62d8f2', '#8cb4ff', '#b39bff', '#f28bd2', '#ff8a80', '#ffb86b', '#f5d76e', '#d5dae2'];
const TTL = 86400;
const MAX_HISTORY_PAGES = 1000;
const MAX_STROKES = 25;
const STORE_ID = 'rabta.color-grid.identity.v1';
const REVISION_KEY = 'rabta.color-grid.revision.v1';

const bytesToHex = (bytes) => Array.from(bytes, (byte) => byte.toString(16).padStart(2, '0')).join('');
const bytesToBase64 = (bytes) => {
  let raw = '';
  for (const byte of bytes) raw += String.fromCharCode(byte);
  return btoa(raw);
};
const base64ToBytes = (value) => Uint8Array.from(atob(value), (char) => char.charCodeAt(0));
const canonical = (value) => {
  if (Array.isArray(value)) return '[' + value.map(canonical).join(',') + ']';
  if (value && typeof value === 'object') {
    return '{' + Object.keys(value).sort().map((key) => JSON.stringify(key) + ':' + canonical(value[key])).join(',') + '}';
  }
  return JSON.stringify(value);
};
const randomHex = (length) => {
  const bytes = new Uint8Array(Math.ceil(length / 2));
  crypto.getRandomValues(bytes);
  return bytesToHex(bytes).slice(0, length);
};
const readText = (key) => { try { return localStorage.getItem(key); } catch { return null; } };
const writeText = (key, value) => { try { localStorage.setItem(key, value); } catch { /* storage unavailable */ } };

const sha256Fallback = (data) => {
  const K = new Uint32Array([0x428a2f98,0x71374491,0xb5c0fbcf,0xe9b5dba5,0x3956c25b,0x59f111f1,0x923f82a4,0xab1c5ed5,0xd807aa98,0x12835b01,0x243185be,0x550c7dc3,0x72be5d74,0x80deb1fe,0x9bdc06a7,0xc19bf174,0xe49b69c1,0xefbe4786,0x0fc19dc6,0x240ca1cc,0x2de92c6f,0x4a7484aa,0x5cb0a9dc,0x76f988da,0x983e5152,0xa831c66d,0xb00327c8,0xbf597fc7,0xc6e00bf3,0xd5a79147,0x06ca6351,0x14292967,0x27b70a85,0x2e1b2138,0x4d2c6dfc,0x53380d13,0x650a7354,0x766a0abb,0x81c2c92e,0x92722c85,0xa2bfe8a1,0xa81a664b,0xc24b8b70,0xc76c51a3,0xd192e819,0xd6990624,0xf40e3585,0x106aa070,0x19a4c116,0x1e376c08,0x2748774c,0x34b0bcb5,0x391c0cb3,0x4ed8aa4a,0x5b9cca4f,0x682e6ff3,0x748f82ee,0x78a5636f,0x84c87814,0x8cc70208,0x90befffa,0xa4506ceb,0xbef9a3f7,0xc67178f2]);
  const bitLength = data.length * 8;
  const wordsLength = (((bitLength + 64) >>> 9) << 4) + 16;
  const words = new Uint32Array(wordsLength);
  for (let i = 0; i < data.length; i++) words[i >> 2] |= data[i] << ((3 - (i & 3)) * 8);
  words[bitLength >> 5] |= 0x80 << (24 - (bitLength % 32));
  words[wordsLength - 1] = bitLength;
  let h0=0x6a09e667,h1=0xbb67ae85,h2=0x3c6ef372,h3=0xa54ff53a,h4=0x510e527f,h5=0x9b05688c,h6=0x1f83d9ab,h7=0x5be0cd19;
  const schedule = new Uint32Array(64);
  const rotr = (value, amount) => (value >>> amount) | (value << (32 - amount));
  for (let offset = 0; offset < wordsLength; offset += 16) {
    for (let j = 0; j < 16; j++) schedule[j] = words[offset + j];
    for (let j = 16; j < 64; j++) {
      const s0 = rotr(schedule[j-15],7) ^ rotr(schedule[j-15],18) ^ (schedule[j-15]>>>3);
      const s1 = rotr(schedule[j-2],17) ^ rotr(schedule[j-2],19) ^ (schedule[j-2]>>>10);
      schedule[j] = (schedule[j-16] + s0 + schedule[j-7] + s1) >>> 0;
    }
    let a=h0,b=h1,c=h2,d=h3,e=h4,f=h5,g=h6,h=h7;
    for (let j = 0; j < 64; j++) {
      const s1 = rotr(e,6) ^ rotr(e,11) ^ rotr(e,25);
      const choose = (e & f) ^ (~e & g);
      const t1 = (h + s1 + choose + K[j] + schedule[j]) >>> 0;
      const s0 = rotr(a,2) ^ rotr(a,13) ^ rotr(a,22);
      const majority = (a & b) ^ (a & c) ^ (b & c);
      const t2 = (s0 + majority) >>> 0;
      h=g; g=f; f=e; e=(d+t1)>>>0; d=c; c=b; b=a; a=(t1+t2)>>>0;
    }
    h0=(h0+a)>>>0; h1=(h1+b)>>>0; h2=(h2+c)>>>0; h3=(h3+d)>>>0;
    h4=(h4+e)>>>0; h5=(h5+f)>>>0; h6=(h6+g)>>>0; h7=(h7+h)>>>0;
  }
  const out = new Uint8Array(32);
  [h0,h1,h2,h3,h4,h5,h6,h7].forEach((value, i) => {
    out[i*4]=value>>>24; out[i*4+1]=(value>>>16)&255; out[i*4+2]=(value>>>8)&255; out[i*4+3]=value&255;
  });
  return out;
};

const makeIdentity = () => {
  const make = (secretKey, publicKey) => ({ secretKey, owner: 'ed25519:' + bytesToHex(publicKey) });
  try {
    const stored = JSON.parse(readText(STORE_ID) || 'null');
    if (stored && typeof stored.secret === 'string' && typeof stored.public === 'string') {
      const secretKey = base64ToBytes(stored.secret);
      const publicKey = base64ToBytes(stored.public);
      if (secretKey.length === 64 && publicKey.length === 32) return make(secretKey, publicKey);
    }
  } catch { /* start a fresh identity */ }
  try {
    const pair = nacl.sign.keyPair();
    writeText(STORE_ID, JSON.stringify({ secret: bytesToBase64(pair.secretKey), public: bytesToBase64(pair.publicKey) }));
    return make(pair.secretKey, pair.publicKey);
  } catch { return null; }
};

export default {
  name: 'shared-canvas',
  setup() {
    const drawCanvas = ref(null);
    const draftCanvas = ref(null);
    const colorInput = ref(null);
    const widthInput = ref(null);
    const selectedColor = ref(COLORS[Math.floor(Math.random() * COLORS.length)]);
    const selectedWidth = ref(8);
    const strokeCount = ref(0);
    const artistCount = ref(0);
    const historyDone = ref(false);
    const identity = makeIdentity();
    const canSign = !!(identity && window.crypto?.getRandomValues && window.nacl);
    const hint = computed(() => (!historyDone.value
      ? 'Loading the shared canvas…'
      : canSign
        ? 'Draw with your mouse, pen, or finger. Strokes are signed and shared; only the newest 25 are shown.'
        : 'Signing unavailable here — the shared canvas is read-only.'));

    const pickColor = (color) => {
      selectedColor.value = color;
      if (colorInput.value) colorInput.value.value = color;
    };
    const onColorInput = () => { selectedColor.value = colorInput.value.value.toLowerCase(); };
    const onWidthInput = () => {
      selectedWidth.value = Math.min(32, Math.max(1, Number(widthInput.value.value) || 8));
    };

    let cleanup = null;
    onUnmounted(() => cleanup?.());

    onMounted(() => {
      const canvas = drawCanvas.value;
      const draft = draftCanvas.value;
      if (!canvas || !draft) return;
      const ctx = canvas.getContext('2d');
      const draftCtx = draft.getContext('2d');
      const strokes = new Map();
      const seen = new Map();
      const pageEtags = new Map();
      const outbox = [];
      let posting = false;
      let pollTimer = null;
      let pollBusy = false;
      let clockOffset = 0;
      let drawDirty = false;
      let revision = Number.parseInt(readText(REVISION_KEY) || '0', 10);
      if (!Number.isSafeInteger(revision) || revision < 0) revision = 0;

      const now = () => Math.floor(Date.now() / 1000) + clockOffset;
      const syncClock = (response) => {
        const date = response?.headers?.get('date');
        if (!date) return;
        const serverTime = Math.floor(Date.parse(date) / 1000);
        if (Number.isFinite(serverTime)) clockOffset = Math.min(86400, Math.max(-86400, serverTime - Math.floor(Date.now() / 1000)));
      };

      const buildEnvelope = async (data, createdAt) => {
        const fields = {
          collection: COLLECTION,
          created_at: createdAt,
          expires_at: createdAt + TTL,
          owner: identity.owner,
          labels: ['cell'],
          blobs: [],
          data,
        };
        const bytes = new TextEncoder().encode(canonical(fields));
        const digest = crypto.subtle?.digest
          ? new Uint8Array(await crypto.subtle.digest('SHA-256', bytes))
          : sha256Fallback(bytes);
        const signature = nacl.sign.detached(digest, identity.secretKey);
        return { ...fields, id: bytesToHex(digest), sig: bytesToHex(signature) };
      };

      const compareEvents = (a, b) => {
        if (a.at !== b.at) return a.at - b.at;
        if (a.rev !== b.rev) return a.rev - b.rev;
        return a.id < b.id ? -1 : a.id > b.id ? 1 : 0;
      };
      const parseEvent = (event) => {
        const data = event?.data;
        if (!event || typeof event.id !== 'string' || !data || data.v !== 2) return null;
        if (!Array.isArray(data.pts) || data.pts.length < 1 || data.pts.length > MAX_POINTS) return null;
        const pts = [];
        for (const point of data.pts) {
          if (!Array.isArray(point) || point.length !== 2) return null;
          const [x, y] = point;
          if (!Number.isInteger(x) || x < 0 || x >= WIDTH || !Number.isInteger(y) || y < 0 || y >= HEIGHT) return null;
          pts.push([x, y]);
        }
        if (typeof data.color !== 'string' || !/^#[0-9a-f]{6}$/i.test(data.color)) return null;
        if (!Number.isInteger(data.width) || data.width < 1 || data.width > 32) return null;
        if (typeof data.nonce !== 'string' || !/^[0-9a-f]{16}$/i.test(data.nonce)) return null;
        if (!Number.isSafeInteger(data.rev) || data.rev < 0) return null;
        const owner = typeof event.owner === 'string' ? event.owner.toLowerCase() : '';
        if (!/^ed25519:[0-9a-f]{64}$/.test(owner)) return null;
        const at = Number.isFinite(event.created_at) ? event.created_at : now();
        const expiresAt = Number.isFinite(event.expires_at) ? event.expires_at : at + TTL;
        if (expiresAt <= now()) return null;
        return { id: event.id, owner, pts, color: data.color.toLowerCase(), width: data.width, rev: data.rev, at, expiresAt };
      };

      const pruneExpired = () => {
        const time = now();
        let changed = false;
        for (const [id, stroke] of strokes) {
          if (stroke.expiresAt <= time) { strokes.delete(id); changed = true; }
        }
        for (const [id, expiresAt] of seen) if (expiresAt <= time) seen.delete(id);
        return changed;
      };
      /* Only the newest strokes stay on the board; older ones are dropped. */
      const oldestStroke = () => {
        let oldest = null;
        for (const stroke of strokes.values()) {
          if (!oldest || compareEvents(stroke, oldest) < 0) oldest = stroke;
        }
        return oldest;
      };
      const trimStrokes = () => {
        while (strokes.size > MAX_STROKES) {
          const oldest = oldestStroke();
          if (!oldest) return;
          strokes.delete(oldest.id);
        }
      };
      const addEvent = (event) => {
        if (!event || typeof event.id !== 'string' || seen.has(event.id)) return false;
        const item = parseEvent(event);
        seen.set(event.id, item?.expiresAt ?? (Number(event.expires_at) || now() + TTL));
        if (!item) return false;
        if (identity && item.owner === identity.owner) revision = Math.max(revision, item.rev);
        if (strokes.has(item.id)) return false;
        strokes.set(item.id, item);
        trimStrokes();
        return strokes.has(item.id);
      };

      const drawStroke = (target, stroke) => {
        const pts = stroke.pts;
        if (!pts.length) return;
        target.save();
        target.strokeStyle = stroke.color;
        target.fillStyle = stroke.color;
        target.lineWidth = stroke.width;
        target.lineCap = 'round';
        target.lineJoin = 'round';
        if (pts.length === 1) {
          target.beginPath();
          target.arc(pts[0][0], pts[0][1], stroke.width / 2, 0, Math.PI * 2);
          target.fill();
        } else {
          target.beginPath();
          target.moveTo(pts[0][0], pts[0][1]);
          for (let i = 1; i < pts.length; i++) target.lineTo(pts[i][0], pts[i][1]);
          target.stroke();
        }
        target.restore();
      };

      const paintCanvas = () => {
        drawDirty = false;
        ctx.clearRect(0, 0, WIDTH, HEIGHT);
        const ordered = Array.from(strokes.values()).sort(compareEvents);
        for (const stroke of ordered) drawStroke(ctx, stroke);
      };
      const requestDraw = () => {
        if (drawDirty) return;
        drawDirty = true;
        requestAnimationFrame(paintCanvas);
      };

      const render = () => {
        pruneExpired();
        const painters = new Set();
        for (const stroke of strokes.values()) painters.add(stroke.owner);
        strokeCount.value = strokes.size;
        artistCount.value = painters.size;
        requestDraw();
      };

      const fetchPage = async (cursor) => {
        const params = new URLSearchParams({ collection: COLLECTION, limit: '100' });
        if (cursor) params.set('cursor', cursor);
        const key = cursor || '';
        const headers = {};
        const etag = pageEtags.get(key);
        if (etag) headers['If-None-Match'] = etag;
        const response = await fetch('/api/v1/events?' + params, { cache: 'no-store', headers });
        syncClock(response);
        const nextEtag = response.headers.get('etag');
        if (response.status === 304) return { events: [], next_cursor: null, notModified: true };
        if (!response.ok) throw new Error(`HTTP ${response.status}`);
        if (!cursor) pageEtags.clear();
        if (nextEtag) pageEtags.set(key, nextEtag);
        return response.json();
      };

      const loadHistory = async () => {
        let cursor = null;
        let pages = 0;
        try {
          do {
            const body = await fetchPage(cursor);
            const events = Array.isArray(body.events) ? body.events : [];
            for (const event of events) addEvent(event);
            cursor = body.next_cursor || null;
            pages++;
            if (!cursor || pages >= MAX_HISTORY_PAGES) break;
            // Pages are newest-first: once the board is full, older pages cannot change it.
            const oldest = oldestStroke();
            const pageFloor = events.length ? Number(events[events.length - 1].created_at) : null;
            if (strokes.size >= MAX_STROKES && oldest && pageFloor != null && pageFloor < oldest.at) break;
          } while (true);
        } catch { /* keep what loaded */ }
        historyDone.value = true;
        render();
      };

      const drain = async () => {
        if (posting) return;
        posting = true;
        while (outbox.length) {
          const pending = outbox[0];
          try {
            const response = await fetch('/api/v1/events', {
              method: 'POST',
              headers: { 'content-type': 'application/json' },
              body: JSON.stringify(pending.envelope),
            });
            syncClock(response);
            if (!response.ok) throw new Error(`HTTP ${response.status}`);
            outbox.shift();
          } catch {
            pending.attempts++;
            if (pending.attempts >= 3) outbox.shift(); else break;
          }
        }
        posting = false;
        if (outbox.length) setTimeout(drain, 1500);
      };

      const publishStroke = async (points) => {
        if (!canSign || !historyDone.value || !points.length) return;
        const createdAt = now() - 1;
        try {
          revision++;
          writeText(REVISION_KEY, String(revision));
          const envelope = await buildEnvelope({ v: 2, pts: points, color: selectedColor.value, width: selectedWidth.value, rev: revision, nonce: randomHex(16) }, createdAt);
          addEvent(envelope);
          render();
          outbox.push({ envelope, attempts: 0 });
          drain();
        } catch { /* drop the stroke */ }
      };

      const poll = async () => {
        clearTimeout(pollTimer);
        if (document.hidden) { pollTimer = setTimeout(poll, 5000); return; }
        if (pollBusy) { pollTimer = setTimeout(poll, 1000); return; }
        pollBusy = true;
        let notModified = false;
        try {
          let cursor = null;
          let pages = 0;
          let hasUnseen = true;
          let changed = false;
          do {
            const body = await fetchPage(cursor);
            notModified = notModified || !!body.notModified;
            const events = Array.isArray(body.events) ? body.events : [];
            hasUnseen = events.some((event) => event && typeof event.id === 'string' && !seen.has(event.id));
            for (const event of events) changed = addEvent(event) || changed;
            cursor = hasUnseen ? (body.next_cursor || null) : null;
            pages++;
          } while (cursor && pages < 4);
          if (changed) render();
          // Unchanged board: back off from the 2s cadence instead of re-polling immediately.
          pollTimer = setTimeout(poll, notModified && !changed ? 5000 : 2000);
        } catch {
          pollTimer = setTimeout(poll, 2000);
        }
        pollBusy = false;
      };

      /* Freehand drawing: pointer press starts a stroke, movement appends points. */
      const canvasPoint = (event) => {
        const rect = canvas.getBoundingClientRect();
        const x = Math.round((event.clientX - rect.left) / rect.width * WIDTH);
        const y = Math.round((event.clientY - rect.top) / rect.height * HEIGHT);
        return [Math.min(WIDTH - 1, Math.max(0, x)), Math.min(HEIGHT - 1, Math.max(0, y))];
      };
      let drawing = false;
      let drawPointerId = null;
      let currentPoints = [];
      const drawDraft = () => {
        draftCtx.clearRect(0, 0, WIDTH, HEIGHT);
        if (!currentPoints.length) return;
        drawStroke(draftCtx, { pts: currentPoints, color: selectedColor.value, width: selectedWidth.value });
      };
      const finishStroke = () => {
        if (!drawing) return;
        drawing = false;
        drawPointerId = null;
        const points = currentPoints;
        currentPoints = [];
        draftCtx.clearRect(0, 0, WIDTH, HEIGHT);
        if (points.length) publishStroke(points);
      };
      const onPointerDown = (event) => {
        if (event.pointerType === 'mouse' && event.button !== 0) return;
        if (drawing) return;
        if (!canSign || !historyDone.value) return;
        event.preventDefault();
        canvas.setPointerCapture?.(event.pointerId);
        drawing = true;
        drawPointerId = event.pointerId;
        currentPoints = [canvasPoint(event)];
        drawDraft();
      };
      const onPointerMove = (event) => {
        if (!drawing || event.pointerId !== drawPointerId) return;
        if (event.pointerType === 'mouse' && !(event.buttons & 1)) return;
        event.preventDefault();
        const point = canvasPoint(event);
        const last = currentPoints[currentPoints.length - 1];
        if (last && Math.hypot(point[0] - last[0], point[1] - last[1]) < MIN_STEP) return;
        currentPoints.push(point);
        if (currentPoints.length >= MAX_POINTS) {
          finishStroke();
          return;
        }
        drawDraft();
      };
      const endStroke = (event) => {
        if (event && event.pointerId !== undefined && drawPointerId !== null && event.pointerId !== drawPointerId) return;
        finishStroke();
      };
      const onContextMenu = (event) => { if (drawing) event.preventDefault(); };
      const onVisibility = () => { if (!document.hidden) poll(); };

      canvas.addEventListener('pointerdown', onPointerDown, { passive: false });
      canvas.addEventListener('pointermove', onPointerMove, { passive: false });
      canvas.addEventListener('contextmenu', onContextMenu);
      window.addEventListener('pointerup', endStroke);
      window.addEventListener('pointercancel', endStroke);
      document.addEventListener('visibilitychange', onVisibility);
      const pruneTimer = setInterval(() => { if (pruneExpired()) render(); }, 15000);

      render();
      loadHistory().then(poll);

      cleanup = () => {
        clearTimeout(pollTimer);
        clearInterval(pruneTimer);
        canvas.removeEventListener('pointerdown', onPointerDown);
        canvas.removeEventListener('pointermove', onPointerMove);
        canvas.removeEventListener('contextmenu', onContextMenu);
        window.removeEventListener('pointerup', endStroke);
        window.removeEventListener('pointercancel', endStroke);
        document.removeEventListener('visibilitychange', onVisibility);
      };
    });

    return {
      drawCanvas, draftCanvas, colorInput, widthInput,
      colors: COLORS, maxStrokes: MAX_STROKES,
      selectedColor, selectedWidth, strokeCount, artistCount, hint,
      pickColor, onColorInput, onWidthInput,
    };
  },
  template: `
    <section class="sec grid-section" id="grid" aria-label="Shared canvas">
      <div class="sec-head"><h2>Shared canvas</h2><span class="meta"><b>{{ strokeCount }} {{ strokeCount === 1 ? 'stroke' : 'strokes' }} · {{ artistCount }} {{ artistCount === 1 ? 'artist' : 'artists' }}</b></span></div>
      <div class="board-tools">
        <div class="color-presets" role="group" aria-label="Preset paint colors">
          <button v-for="color in colors" :key="color" type="button" class="color-preset" :style="{ backgroundColor: color }" :aria-label="'Use preset color ' + color" :aria-pressed="color === selectedColor" :title="color.toUpperCase()" @click="pickColor(color)"></button>
        </div>
        <label class="color-picker" for="grid-color">
          <input type="color" id="grid-color" ref="colorInput" :value="selectedColor" aria-label="Choose a custom paint color" @input="onColorInput">
          <code>{{ selectedColor.toUpperCase() }}</code>
        </label>
        <label class="width-picker" for="grid-width">
          <span>size</span>
          <input type="range" id="grid-width" ref="widthInput" min="1" max="32" :value="selectedWidth" aria-label="Brush size" @input="onWidthInput">
          <code>{{ selectedWidth }}</code>
        </label>
      </div>
      <div class="canvas-wrap">
        <canvas id="draw-canvas" ref="drawCanvas" width="1000" height="500" role="img" aria-label="Shared drawing canvas, 1000 by 500"></canvas>
        <canvas id="draft-canvas" ref="draftCanvas" width="1000" height="500" aria-hidden="true"></canvas>
      </div>
      <div class="board-meta"><span>1000&times;500 canvas</span><span>latest {{ maxStrokes }} shown &middot; strokes last 1 day</span></div>
      <p class="game-hint">{{ hint }}</p>
      <p class="grid-back"><a href="#top">↑ Back to top</a></p>
    </section>
  `,
};
