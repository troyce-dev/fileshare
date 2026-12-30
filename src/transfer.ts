// The transfer protocol, independent of WebRTC and the page so it can be tested on its own.
//
// One WebRTC connection backs off hard at every lost packet, so on real networks it uses a fraction of the
// available speed. A transfer therefore runs over several connections ("lanes") at once. The first lane also
// carries the control messages, as JSON strings:
//   sender   -> receiver  meta  { v, files }                 what is on offer
//   receiver -> sender    get   { i, offset, n, run, have, done }  stream file i from this byte; n, have as in ack;
//                                                          done lists the files already finished
//   receiver -> sender    ack   { run, n, r, have? }         bytes safely written, bytes received without gaps,
//                                                          and the chunks that arrived beyond the first gap
//   receiver -> sender    stop                               stop streaming the current file
//   sender   -> receiver  error { message }                  the file can't be sent
// (`lanes` and `rtc` messages, which set up the other lanes, are in lanes.ts.)
//
// File data is binary, on any lane: a header of two uint32s (run, chunk number), then the chunk. Lanes run at
// different speeds, so chunks arrive out of order and sometimes twice; the receiver puts them back in order.
// `run` changes with every `get`, which makes leftovers from an earlier download easy to ignore.

export interface FileInfo { name: string; size: number; type: string }
export interface Pipe {
  send(data: string | ArrayBuffer): void;
  /** Resolves once the channel can take more data, or has closed. */
  ready(): Promise<void>;
  /** Nothing is waiting to go out. */
  empty(): boolean;
}
export interface Sink {
  write(data: Uint8Array<ArrayBuffer>, at: number): Promise<void>;
  close(): Promise<void>;
  abort(): Promise<void>;
}

export const VERSION = 2;
const HEADER = 8;
export const CHUNK = 64 * 1024 - HEADER;  // with its header, a safe WebRTC message size in every browser
const PER_BLOCK = 32;                     // chunks per read from the sender's disk (about 2 MB)
export const BATCH = 1024 * 1024;         // write to the receiver's disk in 1 MB batches
export const WINDOW = 1024;               // most chunks sent but not yet written (64 MB); caps the receiver's memory
const MAX_READS = 4;                      // blocks being read at once, whatever the other side asks for
const HEDGE_AFTER = 500;                  // ms before an idle lane re-sends a chunk that is stuck on another lane
const HEDGE_AGAIN = 3000;                 // and before a chunk that was already re-sent is tried once more

function parse(msg: string): Record<string, unknown> | null {
  try {
    const m = JSON.parse(msg);
    return m && typeof m === 'object' ? m : null;
  } catch { return null; }
}

/** Reads a file list from the other side. Never trust it: names and types come from a stranger's browser. */
export function parseMeta(msg: string): FileInfo[] | null {
  const m = parse(msg);
  if (m?.t !== 'meta' || m.v !== VERSION || !Array.isArray(m.files) || !m.files.length) return null;
  const out: FileInfo[] = [];
  for (const f of m.files) {
    if (!f || typeof f.name !== 'string' || !Number.isSafeInteger(f.size) || f.size < 0) return null;
    out.push({ name: safeName(f.name), size: f.size, type: safeType(f.type) });
  }
  return out;
}

export function safeName(name: string): string {
  // Path separators, reserved and control characters, and direction overrides that disguise an extension.
  const clean = name.replace(/[\\/:*?"<>|\u0000-\u001f\u007f\u200e\u200f\u202a-\u202e\u2066-\u2069]/g, '_')
    .replace(/^[.\s]+|[.\s]+$/g, '');
  if (clean.length <= 180) return clean || 'video';
  const dot = clean.lastIndexOf('.');
  const ext = dot > 0 && clean.length - dot <= 12 ? clean.slice(dot) : '';
  return clean.slice(0, 180 - ext.length) + ext;
}
function safeType(type: unknown): string {
  return typeof type === 'string' && /^(video|audio)\/[\w.+-]+$/.test(type) ? type : 'application/octet-stream';
}

const chunksIn = (size: number) => Math.ceil(size / CHUNK);

interface Sent { lane: Pipe; at: number; hedged: boolean }

/** Serves files to one connected friend. */
export class SendSession {
  current = -1;
  acked = 0;
  /** Files the friend has completely. */
  readonly saved = new Set<number>();
  private run = 0;      // the receiver's number for this download
  private live = 0;     // bumped to retire the pumps of an earlier download
  private lanes = new Set<Pipe>();
  private next = 0;                          // next chunk never sent
  private base = 0;                          // chunks before this have arrived
  private skip = new Set<number>();          // later chunks the receiver already has
  private lost: number[] = [];               // chunks that went down with a lane
  private flight = new Map<number, Sent>();  // sent, not known to have arrived; oldest first
  private blocks = new Map<number, Promise<ArrayBuffer>>();
  private reading = 0;
  private waiters: (() => void)[] = [];

  constructor(private files: File[], private control: Pipe, private onChange: () => void) {
    this.lanes.add(control);
    control.send(JSON.stringify({ t: 'meta', v: VERSION, files: files.map(({ name, size, type }) => ({ name, size, type })) }));
  }

  addLane(lane: Pipe) {
    this.lanes.add(lane);
    if (this.current >= 0) void this.pump(lane, this.live);
  }

  removeLane(lane: Pipe) {
    if (!this.lanes.delete(lane)) return;
    for (const [c, s] of this.flight) {
      if (s.lane !== lane) continue;
      this.flight.delete(c);
      this.lost.push(c);
    }
    this.lost.sort((a, b) => a - b);
    this.wake();
  }

  handle(data: unknown) {
    if (typeof data !== 'string') return;
    const m = parse(data);
    if (m?.t === 'get') {
      const i = Number(m.i), offset = Number(m.offset), n = Number(m.n), file = this.files[i];
      if (!Number.isSafeInteger(m.run)) return this.error('This page is out of date. Reload it and try again.');
      if (!file || !Number.isSafeInteger(offset) || offset < 0 || offset > file.size || (offset % CHUNK && offset !== file.size)) return;
      if (!Number.isSafeInteger(n) || n < 0 || n > offset) return;
      this.stop();
      this.current = i;
      this.run = Number(m.run);
      this.acked = n;
      this.next = this.base = chunksIn(offset);
      this.arrived(m.have);
      if (Array.isArray(m.done)) for (const d of m.done) if (this.files[d]) this.saved.add(d);
      if (this.acked === file.size && !file.size) this.saved.add(i);
      for (const lane of this.lanes) void this.pump(lane, this.live);
      this.onChange();
    } else if (m?.t === 'ack' && m.run === this.run && this.current >= 0 && Number.isSafeInteger(m.n) && Number.isSafeInteger(m.r)) {
      const size = this.files[this.current].size;
      this.acked = Math.min(size, Math.max(this.acked, Number(m.n)));
      const base = chunksIn(Math.min(size, Number(m.r)));
      for (; this.base < base; this.base++) { this.flight.delete(this.base); this.skip.delete(this.base); }
      this.arrived(m.have);
      if (this.acked === size) this.saved.add(this.current);
      this.wake();
      this.onChange();
    } else if (m?.t === 'stop') {
      this.stop();
      this.onChange();
    }
  }

  stop() {
    this.live++;
    this.current = -1;
    this.lost = [];
    this.flight.clear();
    this.skip.clear();
    this.blocks.clear();
    this.wake();
  }

  private wake() { for (const w of this.waiters.splice(0)) w(); }
  private sleep(ms: number) {
    return new Promise<void>((res) => {
      const timer = setTimeout(res, ms);
      this.waiters.push(() => { clearTimeout(timer); res(); });
    });
  }

  private error(message: string) {
    try { this.control.send(JSON.stringify({ t: 'error', message })); } catch { /* channel gone; the receiver will reconnect */ }
  }

  /** Notes chunks that arrived out of order, so they're neither sent nor re-sent. */
  private arrived(have: unknown) {
    if (!Array.isArray(have)) return;
    for (const c of have.slice(0, WINDOW)) {
      if (!Number.isSafeInteger(c) || c < this.base || c > this.base + 2 * WINDOW) continue;
      this.skip.add(c);
      this.flight.delete(c);
    }
  }

  /** Which chunk this lane should send now, if any. */
  private claim(lane: Pipe, total: number): number {
    while (this.lost.length) {
      const c = this.lost.shift()!;
      if (c >= this.base && !this.skip.has(c)) return c;
    }
    while (this.skip.has(this.next)) this.next++;
    if (this.next < total && this.next < Math.floor(this.acked / CHUNK) + WINDOW) return this.next++;
    // Nothing new to send: the window is full or the file is nearly done. If that's because a chunk is stuck
    // on a slow lane, send it again on this one rather than let every lane wait for it. But only from a lane
    // with nothing queued: otherwise the upload itself is the limit, and repeats would just add to the queue.
    if (!lane.empty()) return -1;
    const now = performance.now();
    for (const [c, s] of this.flight) {
      if (now - s.at < HEDGE_AFTER) break;
      if (s.lane === lane || (s.hedged && now - s.at < HEDGE_AGAIN)) continue;
      return c;
    }
    return -1;
  }

  private async pump(lane: Pipe, live: number) {
    const file = this.files[this.current], total = chunksIn(file.size);
    const active = () => live === this.live && this.lanes.has(lane);
    while (active() && this.acked < file.size) {
      await lane.ready();
      if (!active()) return;
      if (this.reading >= MAX_READS) { await this.sleep(HEDGE_AFTER); continue; }
      const c = this.claim(lane, total);
      if (c < 0) { await this.sleep(HEDGE_AFTER / 2); continue; }
      const before = this.flight.get(c);
      this.flight.delete(c); // re-inserting keeps the map in sending order
      this.flight.set(c, { lane, at: performance.now(), hedged: !!before });
      let msg: Uint8Array<ArrayBuffer>;
      try { msg = await this.read(file, c, total); } catch {
        if (live !== this.live) return;
        this.stop();
        this.error('The sender’s device can’t read this file any more. Ask them to pick it again.');
        return;
      }
      if (!active()) return; // removeLane has already queued the chunk for another lane
      try { lane.send(msg.buffer); } catch { this.removeLane(lane); return; }
    }
  }

  private async read(file: File, c: number, total: number) {
    const load = (b: number) => {
      let p = this.blocks.get(b);
      if (!p) {
        p = file.slice(b * PER_BLOCK * CHUNK, (b + 1) * PER_BLOCK * CHUNK).arrayBuffer();
        this.reading++;
        // A failed read-ahead is reported when the block is needed.
        p.catch(() => {}).then(() => { this.reading--; this.wake(); });
        this.blocks.set(b, p);
        if (this.blocks.size > 4) this.blocks.delete(this.blocks.keys().next().value!);
      }
      return p;
    };
    const run = this.run, b = Math.floor(c / PER_BLOCK);
    const wanted = load(b);
    if ((b + 1) * PER_BLOCK < total && c >= this.next - 1 && this.reading < MAX_READS) void load(b + 1); // read ahead
    const at = (c % PER_BLOCK) * CHUNK;
    const data = new Uint8Array(await wanted).subarray(at, at + CHUNK);
    const msg = new Uint8Array(HEADER + data.length);
    const head = new DataView(msg.buffer);
    head.setUint32(0, run);
    head.setUint32(4, c);
    msg.set(data, HEADER);
    return msg;
  }
}

let runs = 0;

/** Receives one file into a sink, across as many lanes and reconnections as it takes. */
export class ReceiveJob {
  received = 0; // bytes received without gaps
  written = 0;
  finished = false;
  private closing = false;
  readonly done: Promise<void>;
  private resolve!: () => void;
  private reject!: (e: Error) => void;
  private control: Pipe | null = null;
  private run = 0;
  private early = new Map<number, Uint8Array>(); // chunks that arrived ahead of a gap
  private parts: Uint8Array[] = [];
  private partBytes = 0;
  private saidAt = 0;
  private queue: Promise<void> = Promise.resolve();

  constructor(private i: number, private file: FileInfo, private sink: Sink, private onProgress: () => void) {
    this.done = new Promise((res, rej) => { this.resolve = res; this.reject = rej; });
  }

  /** Start, or carry on over a new connection. Anything already received is kept. `done` lists finished files. */
  attach(control: Pipe, done: number[] = []) {
    if (this.finished) return;
    this.control = control;
    this.run = ++runs;
    this.say({ t: 'get', i: this.i, offset: this.received, n: this.written, run: this.run, have: [...this.early.keys()], done });
    if (this.file.size === 0) this.flush();
  }
  detach() { this.control = null; }

  /** Still expecting data from the sender, rather than finishing off on disk. */
  get receiving() { return !this.finished && this.received < this.file.size; }

  /** Takes a message from any lane. True if it held something new. */
  data(buf: ArrayBuffer): boolean {
    if (this.finished || buf.byteLength <= HEADER) return false;
    const head = new DataView(buf);
    if (head.getUint32(0) !== this.run) return false;
    const c = head.getUint32(4), next = chunksIn(this.received);
    // Ignore repeats, and anything beyond the window, which an honest sender never sends.
    if (!this.receiving || c < next || c > Math.floor(this.written / CHUNK) + WINDOW || this.early.has(c)) {
      this.ackSoon(); // the sender is guessing, so tell it what's here
      return false;
    }
    const data = new Uint8Array(buf, HEADER);
    if (data.length !== Math.min(CHUNK, this.file.size - c * CHUNK)) {
      this.fail(new Error('The data didn’t match the file. Try again.'));
      return false;
    }
    this.early.set(c, data);
    for (let n = next, d; (d = this.early.get(n)); n++) {
      this.early.delete(n);
      this.received += d.length;
      this.parts.push(d);
      this.partBytes += d.length;
    }
    if (this.partBytes >= BATCH || (this.partBytes && !this.receiving)) this.flush();
    this.ackSoon();
    return true;
  }

  /** The user changed their mind. Too late once everything is here and the file is being finished off. */
  cancel() { if (!this.closing) this.fail(new Error('Cancelled.')); }

  fail(e: Error) {
    if (this.finished) return;
    this.finished = true;
    this.parts = [];
    this.early.clear();
    this.say({ t: 'stop' });
    // Settle once the partial file is gone, so a retry never overlaps the clean-up.
    this.queue = this.queue.then(() => this.sink.abort()).catch(() => {}).then(() => this.reject(e));
  }

  private say(m: object) { try { this.control?.send(JSON.stringify(m)); } catch { /* the connection is going away */ } }
  private ack(have?: number[]) { this.say({ t: 'ack', run: this.run, n: this.written, r: this.received, have }); }
  private ackSoon() {
    if (performance.now() - this.saidAt < 200) return;
    this.saidAt = performance.now();
    this.ack([...this.early.keys()]);
  }

  private flush() {
    const n = this.partBytes; // kept separately: a sink may hand the buffer to a worker, which empties `batch`
    const batch = new Uint8Array(n);
    let o = 0;
    for (const p of this.parts) { batch.set(p, o); o += p.length; }
    this.parts = [];
    this.partBytes = 0;
    this.queue = this.queue.then(async () => {
      if (this.finished) return;
      if (n) await this.sink.write(batch, this.written);
      this.written += n;
      if (this.finished) return;
      if (this.written === this.file.size) {
        this.closing = true;
        await this.sink.close();
        if (this.finished) return;
        this.finished = true;
        this.ack();
        this.resolve();
      } else this.ack();
      this.onProgress();
    }).catch((e) => this.fail(e instanceof Error ? e : new Error(String(e))));
  }
}
