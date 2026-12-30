import type { FileInfo, Sink } from './transfer';

/** Where a received file goes. `result` gives the finished file, or null if it's already in the user's folder. */
export interface Target { sink: Sink; result(): Promise<File | null> }

const MEMORY_LIMIT = 500 * 1024 * 1024;
const session = crypto.randomUUID();
let serial = 0;

/** Must be called straight from a tap or click, since the save dialog needs one. Null means the user cancelled. */
export async function openTarget(file: FileInfo): Promise<Target | null> {
  const picker = (window as any).showSaveFilePicker;
  if (picker) {
    try {
      const handle = await picker.call(window, { suggestedName: file.name });
      const out = await handle.createWritable();
      return {
        sink: {
          write: (data, at) => out.write({ type: 'write', position: at, data }),
          close: () => out.close(),
          abort: () => out.abort(),
        },
        result: async () => null,
      };
    } catch (e) {
      if ((e as Error).name === 'AbortError') return null;
      // Otherwise the picker is blocked here: use private storage instead.
    }
  }
  return (await privateTarget(file)) ?? memoryTarget(file);
}

async function privateTarget(file: FileInfo): Promise<Target | null> {
  if (!navigator.storage?.getDirectory) return null;
  const { quota, usage } = await navigator.storage.estimate().catch(() => ({ quota: undefined, usage: undefined }));
  if (quota !== undefined && quota - (usage ?? 0) < file.size) throw new Error('There isn’t enough free space on this device for this file.');

  const worker = new Worker(new URL('./opfs.worker.ts', import.meta.url), { type: 'module' });
  const waiting: { res: () => void; rej: (e: Error) => void }[] = [];
  worker.onmessage = (e) => {
    const w = waiting.shift();
    if (e.data.ok) w?.res(); else w?.rej(new Error(e.data.message));
  };
  worker.onerror = () => { for (const w of waiting.splice(0)) w.rej(new Error('Couldn’t write to this device’s storage.')); };
  const call = (m: object, transfer: Transferable[] = []) => new Promise<void>((res, rej) => {
    waiting.push({ res, rej });
    worker.postMessage(m, transfer);
  });

  let closed = false;
  const name = `${session}.${serial++}`;
  try {
    await call({ op: 'open', name });
  } catch {
    worker.terminate();
    return null; // private browsing, usually
  }
  return {
    sink: {
      // Private windows report plenty of space, then stop at a much lower hidden limit.
      write: (data, at) => call({ op: 'write', data, at }, [data.buffer]).catch(() => { throw new Error('This device ran out of space for the file. If this is a private window, open the link in a normal one. Otherwise free up some space and try again.'); }),
      close: () => call({ op: 'close' }).then(() => { closed = true; worker.terminate(); }),
      abort: async () => {
        if (!closed) return call({ op: 'abort' }).finally(() => worker.terminate());
        await (await (await navigator.storage.getDirectory()).getDirectoryHandle('drops')).removeEntry(name);
      },
    },
    async result() {
      const dir = await (await navigator.storage.getDirectory()).getDirectoryHandle('drops');
      const stored = await (await dir.getFileHandle(name)).getFile();
      return new File([stored], file.name, { type: file.type });
    },
  };
}

function memoryTarget(file: FileInfo): Target {
  if (file.size > MEMORY_LIMIT) throw new Error('This browser window can’t save a file this big. Open the link in a normal (not private) window in an up-to-date Chrome, Edge, Safari or Firefox.');
  let parts: BlobPart[] = [];
  return {
    sink: { write: async (d) => { parts.push(d); }, close: async () => {}, abort: async () => { parts = []; } },
    result: async () => new File(parts, file.name, { type: file.type }),
  };
}

/** Frees private storage left by tabs that have since closed. Each open tab holds a lock on its own files. */
export async function cleanUp() {
  if (!navigator.locks || !navigator.storage?.getDirectory) return;
  try {
    await new Promise<void>((held) => { void navigator.locks.request(`drop:${session}`, () => { held(); return new Promise(() => {}); }); });
    const live = new Set((await navigator.locks.query()).held?.map((l) => l.name));
    const dir: any = await (await navigator.storage.getDirectory()).getDirectoryHandle('drops');
    const names: string[] = [];
    for await (const name of dir.keys()) names.push(name);
    for (const name of names) if (!live.has(`drop:${name.split('.')[0]}`)) await dir.removeEntry(name).catch(() => {});
  } catch { /* nothing stored yet */ }
}
