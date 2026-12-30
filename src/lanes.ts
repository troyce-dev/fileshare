// Opens the extra connections a transfer runs over. Each lane is its own RTCPeerConnection, because channels
// within one connection share a single speed limit. They're negotiated over the first connection, so the public
// introduction service only ever sees that one:
//   receiver -> sender  lanes { n }                     open lanes until there are n in total
//   both ways           rtc   { k, sdp } or { k, ice }  negotiation for lane k
import type { Pipe } from './transfer';

const MAX = 16;
/** Extra lanes across every friend connected to this page. Browsers cap connections per page at about 500. */
const PAGE_MAX = 128;
let onPage = 0;
/** Phones get fewer: each connection costs memory and battery. */
export const wanted = () => matchMedia('(pointer: coarse)').matches ? 8 : MAX;

export function pipeFor(dc: RTCDataChannel, high: number): Pipe {
  dc.bufferedAmountLowThreshold = high / 2;
  return {
    send: (d) => dc.send(d as string),
    ready: () => dc.readyState !== 'open' || dc.bufferedAmount < high ? Promise.resolve() : new Promise((res) => {
      const go = () => { dc.removeEventListener('bufferedamountlow', go); dc.removeEventListener('close', go); res(); };
      dc.addEventListener('bufferedamountlow', go);
      dc.addEventListener('close', go);
    }),
    empty: () => dc.bufferedAmount === 0,
  };
}

/** Queue per lane. Small, so little is stuck behind a lane that stalls. */
export const LANE_BUFFER = 512 * 1024;
/** Smaller still on the first lane, where control messages wait their turn behind the data. */
export const FIRST_BUFFER = 128 * 1024;

interface Events {
  open?(dc: RTCDataChannel): void;
  close?(dc: RTCDataChannel): void;
  data?(d: ArrayBuffer): void;
}

export class Lanes {
  private pcs = new Map<number, RTCPeerConnection>();
  private serial = 0;
  private target = 0;
  private failures = 0;
  private closed = false;

  constructor(private config: RTCConfiguration, private say: (m: object) => void, private on: Events) {}

  /** Handles a control message, if it's one of ours. */
  handle(msg: unknown) {
    if (this.closed || typeof msg !== 'string') return;
    let m: any;
    try { m = JSON.parse(msg); } catch { return; }
    if (m?.t === 'lanes' && this.on.open) {
      this.target = Math.min(Number(m.n) || 1, wanted()) - 1;
      this.fill();
    } else if (m?.t === 'rtc' && Number.isSafeInteger(m.k)) void this.negotiate(m).catch(() => this.drop(m.k));
  }

  private fill() { while (!this.closed && this.pcs.size < this.target && onPage < PAGE_MAX) this.offer(); }

  close() {
    this.closed = true;
    for (const k of [...this.pcs.keys()]) this.drop(k);
  }

  private create(k: number) {
    const pc = new RTCPeerConnection(this.config);
    this.pcs.set(k, pc);
    onPage++;
    pc.onicecandidate = (e) => { if (e.candidate) this.say({ t: 'rtc', k, ice: e.candidate.toJSON() }); };
    pc.onconnectionstatechange = () => { if (pc.connectionState === 'failed') this.drop(k); };
    return pc;
  }

  private drop(k: number) {
    const pc = this.pcs.get(k);
    if (!pc) return;
    this.pcs.delete(k);
    onPage--;
    pc.close();
  }

  private offer() {
    const k = ++this.serial, pc = this.create(k);
    const dc = pc.createDataChannel('lane');
    let opened = false, over = false;
    const timer = setTimeout(() => { if (!opened) end(); }, 30000);
    const end = () => {
      if (over) return;
      over = true;
      clearTimeout(timer);
      if (opened) this.on.close?.(dc);
      this.drop(k);
      if (this.closed) return;
      // Replace it, unless extra lanes just don't work between these two networks.
      if (!opened) this.failures++;
      if (this.failures < MAX) setTimeout(() => this.fill(), 3000);
    };
    dc.onopen = () => { opened = true; this.failures = 0; this.on.open?.(dc); };
    dc.onclose = end;
    // pc.close() fires no events on its own side, so failures are reported from here.
    pc.onconnectionstatechange = () => { if (pc.connectionState === 'failed') end(); };
    // A negotiation error drops the connection without an event; the timer above then replaces it.
    pc.setLocalDescription().then(() => this.say({ t: 'rtc', k, sdp: pc.localDescription })).catch(end);
  }

  private async negotiate(m: any) {
    let pc = this.pcs.get(m.k);
    if (m.sdp?.type === 'offer' && !pc && !this.on.open && this.pcs.size < MAX * 2) {
      pc = this.create(m.k);
      pc.ondatachannel = ({ channel }) => {
        channel.binaryType = 'arraybuffer';
        channel.onmessage = (e) => { if (e.data instanceof ArrayBuffer) this.on.data?.(e.data); };
        channel.onclose = () => this.drop(m.k);
      };
      await pc.setRemoteDescription(m.sdp);
      await pc.setLocalDescription();
      this.say({ t: 'rtc', k: m.k, sdp: pc.localDescription });
    } else if (pc && m.sdp?.type === 'answer') await pc.setRemoteDescription(m.sdp);
    else if (pc && m.ice) await pc.addIceCandidate(m.ice).catch(() => {}); // one unusable route isn't fatal
  }
}
