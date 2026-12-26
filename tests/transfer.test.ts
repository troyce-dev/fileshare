import { describe, expect, it } from 'vitest';
import { ReceiveJob, SendSession, WINDOW, parseMeta, safeName, type Pipe, type Sink } from '../src/transfer';

const MB = 1024 * 1024;
function bytes(n: number) {
  const b = new Uint8Array(n);
  for (let i = 0; i < n; i++) b[i] = (i * 31 + (i >> 12)) & 255;
  return b;
}
const same = (a: Uint8Array, b: Uint8Array) => a.length === b.length && a.every((v, i) => v === b[i]);
function deferred() {
  let resolve!: () => void;
  const promise = new Promise<void>((r) => { resolve = r; });
  return { promise, resolve };
}
function memorySink(size: number, delay?: () => Promise<void>) {
  const out = new Uint8Array(size);
  const state = { out, closed: false, aborted: false };
  const sink: Sink = {
    async write(d, at) { await delay?.(); out.set(d, at); structuredClone(d.buffer, { transfer: [d.buffer] }); }, // takes the buffer, as the worker does
    async close() { state.closed = true; },
    async abort() { state.aborted = true; },
  };
  return { sink, state };
}
/** An in-memory connection. `cutAfter` drops it once that many data bytes have gone through. */
function link(files: File[], job: () => ReceiveJob, cutAfter = Infinity) {
  let open = true, sent = 0;
  const cut = deferred();
  const toSender: Pipe = { send: (d) => { if (open) queueMicrotask(() => session.handle(d)); }, ready: async () => {} };
  const toReceiver: Pipe = {
    ready: () => new Promise((r) => setTimeout(r)),
    send(d) {
      if (!open || typeof d === 'string') return;
      job().data(d);
      sent += d.byteLength;
      if (sent >= cutAfter) { open = false; session.stop(); job().detach(); cut.resolve(); }
    },
  };
  const session: SendSession = new SendSession(files, toReceiver, () => {});
  return { pipe: toSender, session, cut: cut.promise, sent: () => sent };
}

describe('transfer', () => {
  it('delivers a file byte for byte', async () => {
    const src = bytes(5 * MB + 123), file = new File([src], 'a.mp4');
    const { sink, state } = memorySink(src.length);
    const job = new ReceiveJob(0, file, sink, () => {});
    const l = link([file], () => job);
    job.attach(l.pipe);
    await job.done;
    expect(same(state.out, src)).toBe(true);
    expect(state.closed).toBe(true);
  });

  it('resumes where it stopped after the connection drops', async () => {
    const src = bytes(6 * MB + 7), file = new File([src], 'a.mp4');
    const { sink, state } = memorySink(src.length);
    const job = new ReceiveJob(0, file, sink, () => {});
    const a = link([file], () => job, 2.5 * MB);
    job.attach(a.pipe);
    await a.cut;
    const b = link([file], () => job);
    job.attach(b.pipe);
    await job.done;
    expect(a.sent() + b.sent()).toBe(src.length); // nothing sent twice
    expect(same(state.out, src)).toBe(true);
  });

  it('waits for a slow disk instead of piling data up in memory', async () => {
    const src = bytes(WINDOW + 4 * MB), file = new File([src], 'a.mp4');
    const gate = deferred();
    const { sink } = memorySink(src.length, () => gate.promise);
    const job = new ReceiveJob(0, file, sink, () => {});
    const l = link([file], () => job);
    job.attach(l.pipe);
    while (l.sent() < WINDOW) await new Promise((r) => setTimeout(r, 5));
    await new Promise((r) => setTimeout(r, 50));
    expect(l.sent()).toBe(WINDOW);
    gate.resolve();
    await job.done;
    expect(l.sent()).toBe(src.length);
  });

  it('finishes an empty file', async () => {
    const file = new File([], 'empty.mp4');
    const { sink, state } = memorySink(0);
    const job = new ReceiveJob(0, file, sink, () => {});
    job.attach(link([file], () => job).pipe);
    await job.done;
    expect(state.closed).toBe(true);
  });

  it('cleans up and reports it when the disk fills', async () => {
    const file = new File([bytes(3 * MB)], 'a.mp4');
    const { sink, state } = memorySink(3 * MB, async () => { throw new Error('disk full'); });
    const job = new ReceiveJob(0, file, sink, () => {});
    job.attach(link([file], () => job).pipe);
    await expect(job.done).rejects.toThrow('disk full');
    expect(state.aborted).toBe(true);
  });

  it('does not trust names, types or sizes from the other side', () => {
    expect(safeName('../../etc/passwd')).not.toMatch(/[\\/]|^\./);
    expect(safeName('clip\u202e4pm.exe')).not.toContain('\u202e');
    expect(safeName('x'.repeat(400) + '.mp4')).toMatch(/^x+\.mp4$/);
    const meta = (f: object) => parseMeta(JSON.stringify({ t: 'meta', files: [f] }));
    expect(meta({ name: 'a.html', size: 1, type: 'text/html' })![0].type).toBe('application/octet-stream');
    expect(meta({ name: 'a.mp4', size: 1, type: 'video/mp4' })![0].type).toBe('video/mp4');
    expect(meta({ name: 'a', size: -1 })).toBeNull();
    expect(parseMeta('nope')).toBeNull();
  });
});
