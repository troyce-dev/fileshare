// The transfer protocol, independent of WebRTC and the page so it can be tested on its own.
//
// Control messages are JSON strings and file data is raw binary, on one ordered, reliable channel:
//   sender   -> receiver  meta  { files }        what is on offer
//   receiver -> sender    get   { i, offset }    stream file i from this byte
//   receiver -> sender    ack   { n }            bytes of the current file safely written
//   receiver -> sender    stop                   stop streaming the current file
//   sender   -> receiver  error { message }      the file can't be read any more
// Because the receiver always says where to start, resuming after a dropped connection is just another `get`.

export interface FileInfo { name: string; size: number; type: string }
export interface Pipe {
  send(data: string | ArrayBuffer): void;
  /** Resolves once the channel can take more data (or has closed). */
  ready(): Promise<void>;
}
export interface Sink {
  write(data: Uint8Array<ArrayBuffer>, at: number): Promise<void>;
  close(): Promise<void>;
  abort(): Promise<void>;
}

export const CHUNK = 64 * 1024;          // safe WebRTC message size in every browser
const READ = 2 * 1024 * 1024;            // read from the sender's disk in 2 MB blocks
export const BATCH = 1024 * 1024;        // write to the receiver's disk in 1 MB batches
export const WINDOW = 32 * 1024 * 1024;  // most data sent but not yet written; caps the receiver's memory

function parse(msg: string): Record<string, unknown> | null {
  try {
    const m = JSON.parse(msg);
    return m && typeof m === 'object' ? m : null;
  } catch { return null; }
}

/** Reads a file list from the other side. Never trust it: names and types come from a stranger's browser. */
export function parseMeta(msg: string): FileInfo[] | null {
  const m = parse(msg);
  if (m?.t !== 'meta' || !Array.isArray(m.files) || !m.files.length) return null;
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

/** Serves files to one connected friend. */
export class SendSession {
  current = -1;
  acked = 0;
  private run = 0;
  private wake: () => void = () => {};

  constructor(private files: File[], private pipe: Pipe, private onChange: () => void) {
    pipe.send(JSON.stringify({ t: 'meta', files: files.map(({ name, size, type }) => ({ name, size, type })) }));
  }

  handle(data: unknown) {
    if (typeof data !== 'string') return;
    const m = parse(data);
    if (m?.t === 'get') {
      const i = Number(m.i), offset = Number(m.offset), file = this.files[i];
      if (!file || !Number.isSafeInteger(offset) || offset < 0 || offset > file.size) return;
      this.stop();
      this.current = i;
      this.acked = offset;
      void this.stream(file, offset, this.run);
      this.onChange();
    } else if (m?.t === 'ack' && Number.isSafeInteger(m.n)) {
      this.acked = Math.max(this.acked, Number(m.n));
      this.wake();
      this.onChange();
    } else if (m?.t === 'stop') {
      this.stop();
      this.current = -1;
      this.onChange();
    }
  }

  stop() { this.run++; this.wake(); }

  private async stream(file: File, pos: number, run: number) {
    try {
      while (pos < file.size) {
        const block = await file.slice(pos, pos + READ).arrayBuffer();
        for (let o = 0; o < block.byteLength; o += CHUNK) {
          while (run === this.run && pos - this.acked >= WINDOW) await new Promise<void>((r) => { this.wake = r; });
          if (run === this.run) await this.pipe.ready();
          if (run !== this.run) return;
          const chunk = block.slice(o, o + CHUNK);
          this.pipe.send(chunk);
          pos += chunk.byteLength;
        }
      }
    } catch {
      if (run !== this.run) return;
      this.stop();
      try { this.pipe.send(JSON.stringify({ t: 'error', message: 'The sender’s device can’t read this file any more. Ask them to pick it again.' })); } catch { /* channel gone; the receiver will reconnect */ }
    }
  }
}

/** Receives one file into a sink, across as many connections as it takes. */
export class ReceiveJob {
  received = 0;
  written = 0;
  finished = false;
  readonly done: Promise<void>;
  private resolve!: () => void;
  private reject!: (e: Error) => void;
  private pipe: Pipe | null = null;
  private parts: Uint8Array[] = [];
  private partBytes = 0;
  private queue: Promise<void> = Promise.resolve();

  constructor(private i: number, private file: FileInfo, private sink: Sink, private onProgress: () => void) {
    this.done = new Promise((res, rej) => { this.resolve = res; this.reject = rej; });
  }

  /** Start, or carry on over a new connection. Anything already received is kept. */
  attach(pipe: Pipe) {
    if (this.finished) return;
    this.pipe = pipe;
    if (this.received === this.file.size) this.flush();
    else pipe.send(JSON.stringify({ t: 'get', i: this.i, offset: this.received }));
  }
  /** Still expecting data from the sender, rather than finishing off on disk. */
  get receiving() { return !this.finished && this.received < this.file.size; }
  detach() { this.pipe = null; }

  data(buf: ArrayBuffer) {
    if (this.finished) return;
    if (this.received + buf.byteLength > this.file.size) return this.fail(new Error('Received more data than expected.'));
    this.received += buf.byteLength;
    this.parts.push(new Uint8Array(buf));
    this.partBytes += buf.byteLength;
    if (this.partBytes >= BATCH || this.received === this.file.size) this.flush();
  }

  fail(e: Error) {
    if (this.finished) return;
    this.finished = true;
    this.parts = [];
    this.say({ t: 'stop' });
    // Settle once the partial file is gone, so a retry never overlaps the clean-up.
    this.queue = this.queue.then(() => this.sink.abort()).catch(() => {}).then(() => this.reject(e));
  }

  private say(m: object) { try { this.pipe?.send(JSON.stringify(m)); } catch { /* the connection is going away */ } }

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
        await this.sink.close();
        if (this.finished) return;
        this.finished = true;
        this.say({ t: 'ack', n: this.written });
        this.resolve();
      } else this.say({ t: 'ack', n: this.written });
      this.onProgress();
    }).catch((e) => this.fail(e instanceof Error ? e : new Error(String(e))));
  }
}
