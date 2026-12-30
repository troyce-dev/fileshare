import { describe, expect, it } from 'vitest';
import { CHUNK, ReceiveJob, SendSession, VERSION, WINDOW, parseMeta, safeName, type Pipe, type Sink } from '../src/transfer';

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
const tick = (ms = 0) => new Promise<void>((r) => setTimeout(r, ms));

/** An in-memory connection made of several lanes. `pace` gives each lane's delay per chunk, in ms. */
function link(files: File[], job: () => ReceiveJob, pace: number[] = [0]) {
  const net = { open: true, chunks: 0, onChunk: (_n: number) => {} };
  const lane = (ms: number) => {
    const l = { alive: true, frozen: false, sent: 0, held: [] as ArrayBuffer[] };
    let busy = Promise.resolve();
    const pipe: Pipe = {
      ready: () => busy,
      empty: () => true,
      send(d) {
        if (!net.open || !l.alive) throw new Error('closed');
        if (typeof d === 'string') return;
        l.sent++;
        busy = tick(ms).then(() => {
          if (l.frozen) { l.held.push(d); return new Promise<void>(() => {}); }
          if (!net.open || !l.alive) return;
          net.chunks++;
          job().data(d);
          net.onChunk(net.chunks);
        });
      },
    };
    return Object.assign(l, { pipe });
  };
  const lanes = pace.map(lane);
  const session = new SendSession(files, lanes[0].pipe, () => {});
  lanes.slice(1).forEach((l) => session.addLane(l.pipe));
  const toSender: Pipe = { send: (d) => { queueMicrotask(() => { if (net.open) session.handle(d); }); }, ready: async () => {}, empty: () => true };
  return {
    pipe: toSender, session, lanes, net,
    cut() { net.open = false; session.stop(); job().detach(); },
    kill(i: number) { lanes[i].alive = false; session.removeLane(lanes[i].pipe); },
  };
}
function setup(n: number, delay?: () => Promise<void>) {
  const src = bytes(n), file = new File([src], 'a.mp4');
  const { sink, state } = memorySink(n, delay);
  const job = new ReceiveJob(0, file, sink, () => {});
  return { src, file, state, job };
}
const total = (n: number) => Math.ceil(n / CHUNK);

describe('transfer', () => {
  it('delivers a file byte for byte over one lane', async () => {
    const { src, file, state, job } = setup(5 * MB + 123);
    const l = link([file], () => job);
    job.attach(l.pipe);
    await job.done;
    expect(same(state.out, src)).toBe(true);
    expect(state.closed).toBe(true);
    expect(l.net.chunks).toBe(total(src.length)); // nothing sent twice
  });

  it('puts chunks back in order when lanes run at different speeds, and shares the work', async () => {
    const { src, file, state, job } = setup(20 * MB + 1);
    const l = link([file], () => job, [1, 7, 0, 23]);
    job.attach(l.pipe);
    await job.done;
    expect(same(state.out, src)).toBe(true);
    expect(l.lanes.every((x) => x.sent > 0)).toBe(true);
    expect(l.lanes[2].sent).toBeGreaterThan(l.lanes[3].sent);
  });

  it('re-sends what was lost when a lane dies', async () => {
    const { src, file, state, job } = setup(12 * MB);
    const l = link([file], () => job, [2, 2, 2]);
    l.net.onChunk = (n) => { if (n === 40) l.kill(1); if (n === 80) l.kill(0); };
    job.attach(l.pipe);
    await job.done;
    expect(same(state.out, src)).toBe(true);
  });

  it('works around a lane that freezes without closing, and ignores repeats', async () => {
    const { src, file, state, job } = setup(8 * MB);
    const l = link([file], () => job, [1, 1, 1]);
    const seen: ArrayBuffer[] = [], take = job.data.bind(job);
    job.data = (d) => { seen.push(d); return take(d); };
    let repeats: boolean[] = [];
    l.net.onChunk = (n) => {
      if (n === 20) l.lanes[1].frozen = true;
      // Repeats while still downloading: one from before the gap the frozen lane left, one from after it.
      if (n === 60) repeats = [seen[0], seen[58]].map(take);
    };
    job.attach(l.pipe);
    await job.done;
    expect(repeats).toEqual([false, false]);
    expect(same(state.out, src)).toBe(true);
  });

  it('uses lanes that open partway through', async () => {
    const { src, file, state, job } = setup(10 * MB);
    const l = link([file], () => job, [3]);
    const extra = link([], () => job, [0]).lanes[0];
    l.net.onChunk = (n) => { if (n === 10) l.session.addLane(extra.pipe); };
    job.attach(l.pipe);
    await job.done;
    expect(extra.sent).toBeGreaterThan(50);
    expect(same(state.out, src)).toBe(true);
  });

  it('resumes after the whole connection drops, without re-sending what arrived', async () => {
    const { src, file, state, job } = setup(16 * MB + 7);
    const a = link([file], () => job, [1, 9, 0]);
    const cut = deferred();
    a.net.onChunk = (n) => { if (n === 100) { a.cut(); cut.resolve(); } };
    job.attach(a.pipe);
    await cut.promise;
    const b = link([file], () => job, [1, 1, 1]);
    job.attach(b.pipe);
    await job.done;
    expect(b.net.chunks).toBe(total(src.length) - 100);
    expect(same(state.out, src)).toBe(true);
  });

  it('waits for a slow disk instead of piling data up in memory', async () => {
    const gate = deferred();
    const { src, file, state, job } = setup((WINDOW + 60) * CHUNK, () => gate.promise);
    const l = link([file], () => job, [0, 0]);
    let highest = 0;
    const data = job.data.bind(job);
    job.data = (d) => { highest = Math.max(highest, new DataView(d).getUint32(4)); return data(d); };
    job.attach(l.pipe);
    while (highest < WINDOW - 1) await tick(5);
    await tick(700);
    expect(highest).toBe(WINDOW - 1);
    gate.resolve();
    await job.done;
    expect(same(state.out, src)).toBe(true);
  });

  it('does not re-send chunks that already arrived out of order', async () => {
    const { src, file, state, job } = setup((WINDOW + 400) * CHUNK);
    // One lane sits on its first chunk, which holds up the whole window.
    const l = link([file], () => job, [0, 1500, 0, 0]);
    job.attach(l.pipe);
    await job.done;
    expect(l.net.chunks).toBeLessThan(total(src.length) + 40);
    expect(same(state.out, src)).toBe(true);
  });

  it('only calls a file saved once it is written, even after reconnecting', async () => {
    const gate = deferred();
    const { file, job } = setup(3 * MB, () => gate.promise);
    const a = link([file], () => job);
    job.attach(a.pipe);
    while (job.receiving) await tick(5);
    a.cut();
    const b = link([file], () => job);
    job.attach(b.pipe, []);
    await tick(20);
    expect(b.session.acked).toBe(0);
    expect(b.session.saved.size).toBe(0);
    gate.resolve();
    await job.done;
    await tick(5);
    expect([...b.session.saved]).toEqual([0]);
  });

  it('ignores a cancel once the finished file is being closed', async () => {
    const file = new File([bytes(MB)], 'a.mp4'), closing = deferred(), gate = deferred();
    const sink: Sink = { write: async () => {}, close: () => { closing.resolve(); return gate.promise; }, abort: async () => {} };
    const job = new ReceiveJob(0, file, sink, () => {});
    job.attach(link([file], () => job).pipe);
    await closing.promise;
    job.cancel();
    gate.resolve();
    await job.done;
  });

  it('limits disk reads however often the other side restarts', async () => {
    const file = new File([bytes(12 * MB)], 'a.mp4');
    let open = 0, most = 0;
    file.slice = () => ({ arrayBuffer: async () => { most = Math.max(most, ++open); await tick(5); open--; return new ArrayBuffer(2 * MB); } }) as unknown as Blob;
    const session = new SendSession([file], { send() {}, ready: async () => {}, empty: () => true }, () => {});
    for (let run = 1; run <= 200; run++) {
      session.handle(JSON.stringify({ t: 'get', i: 0, offset: (run % 100) * CHUNK, n: 0, run, have: [], done: [] }));
      if (run % 20 === 0) await tick();
    }
    expect(most).toBeLessThanOrEqual(5);
    session.stop();
  });

  it('ignores leftovers from a cancelled download', async () => {
    const files = [new File([bytes(4 * MB)], 'a.mp4'), new File([bytes(4 * MB).reverse()], 'b.mp4')];
    const first = memorySink(4 * MB), second = memorySink(4 * MB);
    const a = new ReceiveJob(0, files[0], first.sink, () => {}), b = new ReceiveJob(1, files[1], second.sink, () => {});
    let job = a;
    const l = link(files, () => job, [1, 15]);
    l.net.onChunk = (n) => { if (n === 20) a.fail(new Error('Cancelled.')); };
    a.attach(l.pipe);
    await expect(a.done).rejects.toThrow('Cancelled.');
    job = b;
    b.attach(l.pipe);
    await b.done;
    expect(first.state.aborted).toBe(true);
    expect(same(second.state.out, new Uint8Array(await files[1].arrayBuffer()))).toBe(true);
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
    const meta = (f: object) => parseMeta(JSON.stringify({ t: 'meta', v: VERSION, files: [f] }));
    expect(meta({ name: 'a.html', size: 1, type: 'text/html' })![0].type).toBe('application/octet-stream');
    expect(meta({ name: 'a.mp4', size: 1, type: 'video/mp4' })![0].type).toBe('video/mp4');
    expect(meta({ name: 'a', size: -1 })).toBeNull();
    expect(parseMeta(JSON.stringify({ t: 'meta', files: [{ name: 'a', size: 1 }] }))).toBeNull(); // older page
    expect(parseMeta('nope')).toBeNull();
  });
});
