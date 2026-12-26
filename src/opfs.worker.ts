// Writes to the browser's private disk storage. The synchronous handle only exists in workers, and it's
// the one way to write big files to disk that Safari, Firefox and Chrome all support.
const ctx = self as unknown as { onmessage: (e: MessageEvent) => void; postMessage(m: unknown): void };
let dir: any, handle: any, entry = '';

async function run(m: any) {
  if (m.op === 'open') {
    entry = m.name;
    dir = await (await navigator.storage.getDirectory()).getDirectoryHandle('drops', { create: true });
    handle = await ((await dir.getFileHandle(entry, { create: true })) as any).createSyncAccessHandle();
    handle.truncate(0);
  } else if (m.op === 'write') {
    const n = handle.write(m.data, { at: m.at });
    if (n !== m.data.byteLength) throw new Error('There isn’t enough free space on this device.');
  } else if (m.op === 'close') {
    handle.flush();
    handle.close();
  } else if (m.op === 'abort') {
    try { handle?.close(); } finally { await dir?.removeEntry(entry); }
  }
}
let queue = Promise.resolve();
ctx.onmessage = (e) => {
  queue = queue.then(() => run(e.data)).then(
    () => ctx.postMessage({ ok: true }),
    (err) => ctx.postMessage({ ok: false, message: String(err?.message || err) }),
  );
};
