import { Peer, util, type DataConnection, type PeerOptions } from 'peerjs';
import './styles.css';
import { ReceiveJob, SendSession, parseMeta, type FileInfo, type Pipe } from './transfer';
import { FIRST_BUFFER, LANE_BUFFER, Lanes, pipeFor, wanted } from './lanes';
import { cleanUp, openTarget, type Target } from './sink';

const app = document.getElementById('drop')!;
type Kid = Node | string | null | false;
function h(tag: string, props: Record<string, any> = {}, ...kids: Kid[]): HTMLElement {
  const el = document.createElement(tag);
  for (const [k, v] of Object.entries(props)) {
    if (k in el) (el as any)[k] = v; else el.setAttribute(k, v);
  }
  el.append(...kids.filter((k): k is Node | string => !!k));
  return el;
}

// ---------- helpers ----------
const size = (n: number) => {
  const u = ['B', 'KB', 'MB', 'GB', 'TB'];
  let i = 0;
  while (n >= 1000 && i < 4) { n /= 1000; i++; }
  return `${n.toFixed(i < 2 || n >= 100 ? 0 : 1)} ${u[i]}`;
};
/** Bytes per second as megabits, the unit internet plans and speed tests use. */
const speed = (n: number) => { const m = n * 8 / 1e6; return `${m.toFixed(m < 10 ? 1 : 0)} Mbps`; };
const duration = (s: number) => s < 60 ? `${Math.max(1, Math.round(s))} s` : s < 3600 ? `${Math.round(s / 60)} min` : `${Math.floor(s / 3600)} h ${Math.round((s % 3600) / 60)} min`;

/** Speed over the last few seconds, so the time left settles quickly after a stall. */
class Meter {
  private pts: [number, number][] = [];
  text(done: number, total: number) {
    const now = performance.now();
    if (this.pts.length && done < this.pts[this.pts.length - 1][1]) this.pts = [];
    if (!this.pts.length || now - this.pts[this.pts.length - 1][0] > 200) this.pts.push([now, done]);
    while (this.pts.length > 2 && now - this.pts[0][0] > 8000) this.pts.shift();
    const [t0, n0] = this.pts[0];
    const rate = now - t0 > 1000 ? (done - n0) / ((now - t0) / 1000) : 0;
    return `${size(done)} of ${size(total)}` + (rate > 0 ? ` · ${speed(rate)} · ${duration((total - done) / rate)} left` : '');
  }
}

function progress() {
  const bar = h('i'), label = h('p', { className: 'mute small' });
  const track = h('div', { className: 'bar', role: 'progressbar', 'aria-valuemin': '0', 'aria-valuemax': '100', 'aria-label': 'Transfer progress' }, bar);
  return {
    el: h('div', {}, track, label),
    set(done: number, total: number, text: string) {
      const pct = total ? (done / total) * 100 : 100;
      bar.style.width = `${pct}%`;
      track.setAttribute('aria-valuenow', String(Math.floor(pct)));
      label.textContent = text;
    },
  };
}

// A sleeping phone or a closed tab stops the transfer, so guard against both while one is running.
let busy = false;
let wakeLock: WakeLockSentinel | null = null;
async function keepAwake() {
  if (!busy || (wakeLock && !wakeLock.released) || document.visibilityState !== 'visible') return;
  wakeLock = await navigator.wakeLock?.request('screen').catch(() => null) ?? null;
}
function setBusy(b: boolean) {
  if (b === busy) return;
  busy = b;
  if (b) void keepAwake(); else { void wakeLock?.release(); wakeLock = null; }
}
addEventListener('beforeunload', (e) => { if (busy) e.preventDefault(); });
document.addEventListener('visibilitychange', () => void keepAwake());

// ---------- connection ----------
// Defaults to the free public PeerJS service, which only introduces the two browsers. See the README to use your own.
function peerOptions(): PeerOptions {
  const o: PeerOptions = { debug: 0 };
  const server = import.meta.env.VITE_PEER_SERVER, ice = import.meta.env.VITE_ICE_SERVERS;
  if (server) {
    const u = new URL(server);
    Object.assign(o, { host: u.hostname, port: Number(u.port) || (u.protocol === 'https:' ? 443 : 80), path: u.pathname, secure: u.protocol === 'https:' });
  }
  if (ice) o.config = { iceServers: JSON.parse(ice) };
  return o;
}

const rtcConfig = (): RTCConfiguration => peerOptions().config ?? util.defaultConfig;

const header = () => h('header', {}, h('a', { className: 'logo', href: location.pathname }, 'File', h('b', {}, 'Share')));

// ---------- sending ----------
function sendScreen() {
  const input = h('input', { type: 'file', accept: 'video/*', multiple: true, className: 'hide-input', id: 'pick' }) as HTMLInputElement;
  const zone = h('label', { className: 'zone' }, input,
    h('strong', {}, 'Drop a video here'), h('span', { className: 'mute' }, 'or tap to choose one'));
  zone.setAttribute('for', 'pick');
  const note = h('p', { className: 'bad', role: 'alert' });
  const take = (list: FileList | null | undefined) => {
    const files = [...(list ?? [])];
    if (files.length) shareScreen(files);
    else note.textContent = 'That wasn’t a file. Try dragging the video itself.';
  };
  input.onchange = () => { if (input.files?.length) take(input.files); };
  // Accept a drop anywhere: missing the box would otherwise make the browser open the video instead.
  document.ondragover = (e) => { e.preventDefault(); zone.classList.add('over'); };
  document.ondragleave = (e) => { if (!e.relatedTarget) zone.classList.remove('over'); };
  document.ondrop = (e) => { e.preventDefault(); zone.classList.remove('over'); take(e.dataTransfer?.files); };
  app.replaceChildren(header(),
    h('h1', {}, 'Send a big video to a friend'),
    h('p', { className: 'mute' }, 'It goes straight from your device to theirs, at full quality. No account, no upload to wait for.'),
    zone, note);
}

function shareScreen(files: File[]) {
  document.ondragover = document.ondrop = (e) => e.preventDefault();
  document.ondragleave = null;
  const id = `drop-${[...crypto.getRandomValues(new Uint8Array(16))].map((b) => b.toString(16).padStart(2, '0')).join('')}`;
  const link = `${location.origin}${location.pathname}#${id}`;
  const total = files.reduce((a, f) => a + f.size, 0);

  const status = h('p', { className: 'mute', role: 'status' }, 'Getting your link ready…');
  const friends = h('div', { className: 'list' });
  const url = h('input', { type: 'text', readOnly: true, value: link, 'aria-label': 'Link for your friend', onfocus: () => url.select() }) as HTMLInputElement;
  const copy = h('button', { className: 'btn', onclick: async () => {
    try { await navigator.clipboard.writeText(link); copy.textContent = 'Copied'; setTimeout(() => { copy.textContent = 'Copy link'; }, 2000); }
    catch { url.focus(); url.select(); }
  } }, 'Copy link');
  const share = !!navigator.share && h('button', { className: 'btn ghost', onclick: () => void navigator.share({ title: 'A video for you', url: link }).catch(() => {}) }, 'Share…');
  const box = h('div', { className: 'card', hidden: true }, h('h2', {}, 'Send your friend this link'), url, h('div', { className: 'row' }, copy, share),
    h('p', { className: 'mute small' }, 'Keep this page open until they have the video. Anyone with the link can download it while this page is open.'));

  app.replaceChildren(header(),
    h('h1', {}, files.length === 1 ? files[0].name : `${files.length} files`),
    h('p', { className: 'mute' }, size(total)),
    box, status, friends);

  const active = new Set<SendSession>();
  const sending = (s: SendSession) => s.current >= 0 && s.acked < files[s.current].size;
  const refresh = () => setBusy([...active].some(sending));

  let count = 0;
  const onFriend = (conn: DataConnection) => {
    let session: SendSession | null = null, lanes: Lanes | null = null;
    const p = progress(), title = h('h3', {}, 'Friend connected');
    const card = h('div', { className: 'card' }, title, p.el);
    let meter = new Meter(), shown = -1;
    const draw = () => {
      if (!session) return;
      const { current, acked, saved } = session;
      if (current < 0) p.set(0, 1, saved.size ? 'Waiting for them to pick another file.' : 'Waiting for them to start the download.');
      else {
        const f = files[current];
        if (shown !== current) { shown = current; meter = new Meter(); }
        if (acked >= f.size) p.set(1, 1, `They have ${f.name}.` + (saved.size === files.length ? ' All done — you can close this page.' : ''));
        else p.set(acked, f.size, `${f.name} · ${meter.text(acked, f.size)}`);
      }
      refresh();
    };
    conn.on('open', () => {
      count++;
      title.textContent = count === 1 ? 'Friend connected' : `Connection ${count}`;
      friends.prepend(card);
      status.textContent = '';
      const s = session = new SendSession(files, pipeFor(conn.dataChannel, FIRST_BUFFER), draw);
      const pipes = new Map<RTCDataChannel, Pipe>();
      lanes = new Lanes(rtcConfig(), (m) => { if (conn.open) conn.dataChannel.send(JSON.stringify(m)); }, {
        open(dc) { const p = pipeFor(dc, LANE_BUFFER); pipes.set(dc, p); s.addLane(p); },
        close(dc) { s.removeLane(pipes.get(dc)!); pipes.delete(dc); },
      });
      active.add(session);
      draw();
    });
    conn.on('data', (d) => { session?.handle(d); lanes?.handle(d); });
    conn.on('close', () => {
      if (!session) return;
      const { saved } = session;
      lanes?.close();
      session.stop();
      active.delete(session);
      refresh();
      if (saved.size) title.textContent = 'Friend disconnected';
      else card.remove();
      if (!active.size && saved.size < files.length) status.textContent = 'Your friend disconnected. If they still have the link open, the transfer picks up where it stopped.';
    });
    conn.on('error', () => {});
  };

  let peer: Peer;
  const start = () => {
    peer = new Peer(id, peerOptions());
    peer.on('open', () => { box.hidden = false; if (!count) status.textContent = 'Waiting for your friend to open the link…'; });
    peer.on('connection', onFriend);
    peer.on('error', () => {
      // Existing transfers don't need the introduction service, only new or returning friends do.
      if (!active.size) status.textContent = 'Can’t reach the connection service. Check your internet. Trying again…';
      if (peer.destroyed) setTimeout(start, 3000);
    });
    peer.on('disconnected', () => { const me = peer; setTimeout(() => { if (!me.destroyed && me.disconnected) me.reconnect(); }, 2000); });
  };
  start();
}

// ---------- receiving ----------
function receiveScreen(id: string) {
  const status = h('p', { className: 'mute', role: 'status' }, 'Connecting to your friend…');
  const list = h('div', { className: 'list' });
  const title = h('h1', {}, 'A video for you');
  app.replaceChildren(header(), title, status, list);

  let files: FileInfo[] | null = null;
  let pipe: Pipe | null = null, job: ReceiveJob | null = null;
  let conn: DataConnection | null = null, peer: Peer | null = null, lanes: Lanes | null = null;
  let retry = 0, tries = 0, opening = false, lastHeard = 0;
  const rows: { button: HTMLButtonElement; needed: boolean }[] = [];
  const syncButtons = () => rows.forEach((r) => { r.button.disabled = !pipe || !!job || opening; });

  const again = (why: string) => {
    if (pipe) job?.detach();
    pipe = null;
    lanes?.close();
    lanes = null;
    syncButtons();
    if (!job && rows.length && rows.every((r) => !r.needed)) return; // got everything
    status.textContent = why;
    clearTimeout(retry);
    retry = window.setTimeout(connect, Math.min(10000, 1500 * ++tries));
  };

  // Every attempt starts clean: new peer, new connection. Events from older attempts are ignored.
  const connect = () => {
    clearTimeout(retry);
    conn = null;
    peer?.destroy();
    const p = peer = new Peer(peerOptions());
    const lost = (why: string) => { if (peer === p) { peer = null; p.destroy(); again(why); } };
    const giveUp = window.setTimeout(() => { if (!pipe) lost('Couldn’t reach your friend’s device. Some school and work networks block direct connections, so try another Wi-Fi or a phone hotspot. Trying again…'); }, 25000);
    p.on('open', () => {
      if (peer !== p || conn) return;
      const c = conn = p.connect(id, { serialization: 'raw', reliable: true });
      c.on('open', () => {
        if (peer !== p) return;
        clearTimeout(giveUp);
        tries = 0;
        lastHeard = performance.now();
        pipe = pipeFor(c.dataChannel, FIRST_BUFFER);
        lanes = new Lanes(rtcConfig(), (m) => { if (c.open) c.dataChannel.send(JSON.stringify(m)); }, {
          data(d) { if (peer === p && job?.data(d)) lastHeard = performance.now(); },
        });
      });
      c.on('data', (d) => {
        if (peer !== p || !pipe) return;
        // Only new data counts as progress: repeats keep coming even when this side can't get through.
        if (d instanceof ArrayBuffer) { if (job?.data(d)) lastHeard = performance.now(); return; }
        if (typeof d !== 'string') return;
        lanes?.handle(d);
        const meta = parseMeta(d);
        if (meta) onMeta(meta);
        else if (d.startsWith('{"t":"meta"')) status.textContent = 'One of these pages is out of date. Reload both and use the new link.';
        else if (d.startsWith('{"t":"error"')) job?.fail(new Error(String(JSON.parse(d).message)));
      });
      c.on('close', () => { clearTimeout(giveUp); lost('Connection lost. Reconnecting…'); });
      c.on('error', () => {});
    });
    p.on('error', (e) => {
      if (pipe && peer === p) return; // connected already, so the introduction service no longer matters
      clearTimeout(giveUp);
      lost(e.type === 'peer-unavailable' ? 'Your friend’s page isn’t open. Ask them to open it and keep it open. Trying again…'
        : e.type === 'browser-incompatible' ? 'This browser can’t receive files directly. Try Chrome, Edge, Safari or Firefox.'
        : 'Can’t connect right now. Check your internet. Trying again…');
    });
  };

  // WebRTC can take a long time to notice that the other side vanished.
  setInterval(() => {
    if (job && pipe && job.receiving) {
      if (performance.now() - lastHeard > 20000) { const p = peer; peer = null; p?.destroy(); again('Connection stalled. Reconnecting…'); }
    } else lastHeard = performance.now();
  }, 5000);

  const openLanes = (to: Pipe) => { try { to.send(JSON.stringify({ t: 'lanes', n: wanted() })); } catch { /* reconnecting will ask again */ } };
  const begin = (j: ReceiveJob, to: Pipe) => {
    openLanes(to);
    lastHeard = performance.now();
    j.attach(to, rows.flatMap((r, i) => r.needed ? [] : [i]));
  };

  const onMeta = (meta: FileInfo[]) => {
    if (!files) {
      files = meta;
      if (meta.length > 1) title.textContent = `${meta.length} files for you`;
      list.replaceChildren(...meta.map((f, i) => row(f, i)));
    }
    status.textContent = 'Connected.';
    if (job && pipe) begin(job, pipe);
    syncButtons();
  };

  const row = (f: FileInfo, i: number) => {
    const p = progress(), actions = h('div', { className: 'row' }), note = h('p', { className: 'small', role: 'status' });
    const button = h('button', { className: 'btn', onclick: () => void start() }, 'Download') as HTMLButtonElement;
    const cancel = h('button', { className: 'btn ghost', onclick: () => job?.cancel() }, 'Cancel');
    const state = { button, needed: true };
    rows.push(state);
    p.el.hidden = true;
    actions.append(button);

    const start = async () => {
      if (job || opening) return;
      note.textContent = '';
      note.className = 'small';
      let target: Target | null = null;
      opening = true;
      syncButtons();
      if (pipe) openLanes(pipe); // so they're ready by the time a place to save is chosen
      try { target = await openTarget(f); }
      catch (e) { note.textContent = (e as Error).message; note.classList.add('bad'); }
      opening = false;
      syncButtons();
      if (!target) return;

      const meter = new Meter();
      const mine = job = new ReceiveJob(i, f, target.sink, () => { lastHeard = performance.now(); p.set(mine.written, f.size, meter.text(mine.written, f.size)); });
      p.el.hidden = false;
      p.set(0, f.size, meter.text(0, f.size));
      actions.replaceChildren(cancel);
      syncButtons();
      setBusy(true);
      lastHeard = performance.now();
      if (pipe) begin(mine, pipe);
      try {
        await mine.done;
        const file = await target.result();
        state.needed = false;
        p.el.hidden = true;
        finish(file);
      } catch (e) {
        note.textContent = (e as Error).message;
        note.classList.add('bad');
        p.el.hidden = true;
        button.textContent = 'Try again';
        actions.replaceChildren(button);
      }
      job = null;
      setBusy(false);
      syncButtons();
    };

    const finish = (file: File | null) => {
      if (!file) { note.textContent = 'Saved to the folder you chose.'; actions.replaceChildren(); return; }
      note.textContent = 'It’s here. Save it before you close this page.';
      const save = h('a', { className: 'btn', href: URL.createObjectURL(file), download: file.name }, 'Save to this device');
      // On phones, the share sheet is the way into Photos and other apps.
      const canShare = matchMedia('(pointer: coarse)').matches && !!navigator.canShare?.({ files: [file] });
      const share = canShare && h('button', { className: 'btn ghost', onclick: () => void navigator.share({ files: [file] }).catch((e: Error) => {
        if (e.name !== 'AbortError') note.textContent = 'Sharing didn’t work for this file. Use “Save to this device”.';
      }) }, 'Share or save to Photos');
      actions.replaceChildren(save, ...(share ? [share] : []));
    };

    return h('div', { className: 'card' }, h('h3', {}, f.name), h('p', { className: 'mute small' }, size(f.size)), p.el, note, actions);
  };

  connect();
}

// ---------- start ----------
void cleanUp();
addEventListener('hashchange', () => location.reload());
const code = location.hash.slice(1);
if (!('RTCPeerConnection' in window)) app.replaceChildren(header(), h('h1', {}, 'This browser can’t send files directly'), h('p', { className: 'mute' }, 'Try an up-to-date Chrome, Edge, Safari or Firefox.'));
else if (/^drop-[0-9a-f]{32}$/.test(code)) receiveScreen(code);
else if (code) app.replaceChildren(header(), h('h1', {}, 'That link isn’t complete'), h('p', { className: 'mute' }, 'Ask your friend to copy and send it again.'));
else sendScreen();
