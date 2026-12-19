import { WorkerEntrypoint } from 'cloudflare:workers';
import type { Change } from './bindings';
import { type Env, hash, readBytes } from './contract';

const encoder = new TextEncoder();
const hex = (bytes: ArrayBuffer) => Array.from(new Uint8Array(bytes), (b) => b.toString(16).padStart(2, '0')).join('');

// QQ defines the Ed25519 seed as the first 32 bytes of the repeated app secret.
// RFC 8410 PKCS#8 prefix for a 32-byte Ed25519 private key.
async function keys(secret: string) {
  const pkcs8 = new Uint8Array(48);
  pkcs8.set([0x30, 0x2e, 0x02, 0x01, 0x00, 0x30, 0x05, 0x06, 0x03, 0x2b, 0x65, 0x70, 0x04, 0x22, 0x04, 0x20]);
  pkcs8.set(encoder.encode(secret.repeat(32)).subarray(0, 32), 16);
  const key = await crypto.subtle.importKey('pkcs8', pkcs8, 'Ed25519', true, ['sign']);
  const { x } = (await crypto.subtle.exportKey('jwk', key)) as JsonWebKey;
  const publicKey = await crypto.subtle.importKey('jwk', { kty: 'OKP', crv: 'Ed25519', x }, 'Ed25519', false, [
    'verify',
  ]);
  return { key, publicKey };
}
type EventData = Record<string, unknown> & { author?: Record<string, unknown> };
async function change(t: string, d: EventData): Promise<Change | undefined> {
  const group = t.startsWith('GROUP_');
  const channel = group ? 'qq_group' : 'qq_user';
  const openid = group ? d.group_openid : t === 'C2C_MESSAGE_CREATE' ? d.author?.user_openid : d.openid;
  if (typeof openid !== 'string' || !/^[a-zA-Z0-9_-]{1,128}$/.test(openid)) return;
  const at = typeof d.timestamp === 'number' ? d.timestamp * 1000 : Date.parse(String(d.timestamp));
  if (!Number.isFinite(at) || at > Date.now() + 60000) return;
  const base = { channel, openid, at } as const;
  if (t === 'FRIEND_DEL' || t === 'GROUP_DEL_ROBOT') return { ...base, kind: 'revoked' };
  if (t === 'C2C_MSG_RECEIVE' || t === 'C2C_MSG_REJECT')
    return { ...base, kind: t === 'C2C_MSG_RECEIVE' ? 'active' : 'disabled' };
  if (t === 'GROUP_BOT_PROACTIVE_MSG_CHANGE' && typeof d.allow_proactive_msg === 'boolean')
    return { ...base, kind: d.allow_proactive_msg ? 'active' : 'disabled' };
  let code: unknown;
  if (t === 'FRIEND_ADD') code = d.scene_param;
  else if (t === 'GROUP_AT_MESSAGE_CREATE' || t === 'C2C_MESSAGE_CREATE') {
    if (d.author?.bot || typeof d.content !== 'string') return;
    if (group && d.author?.member_role !== 'owner' && d.author?.member_role !== 'admin') return;
    code = /^绑定\s+([A-Z2-9]{12})$/i.exec(d.content.trim())?.[1]?.toUpperCase();
  }
  if (typeof code === 'string' && /^[A-Z2-9]{12}$/.test(code))
    return { ...base, kind: 'match', codeHash: await hash(code) };
}
const reject = (status = 401) => new Response(null, { status });
const recent = (ts: string) => /^\d{10}$/.test(ts) && Math.abs(Date.now() - Number(ts) * 1000) <= 300000;

export async function receive(req: Request, env: Env) {
  if (env.STAGE !== 'production' || req.method !== 'POST' || new URL(req.url).pathname !== '/qq/events')
    return reject(404);
  const app = env.QQ_APP_ID,
    secret = env.QQ_APP_SECRET;
  if (!app || !secret || req.headers.get('X-Bot-Appid') !== app) return reject();
  const ts = req.headers.get('X-Signature-Timestamp');
  const sig = req.headers.get('X-Signature-Ed25519');
  const unsigned = ts === null && sig === null;
  const bytes = await readBytes(req, unsigned ? 2048 : 256 * 1024);
  if (typeof bytes === 'number') return reject(bytes);
  if (!unsigned) {
    if (!ts || !recent(ts) || !sig || !/^[\da-f]{128}$/i.test(sig)) return reject();
    const signed = new Uint8Array(ts.length + bytes.length);
    signed.set(encoder.encode(ts));
    signed.set(bytes, ts.length);
    const { publicKey } = await keys(secret);
    const signature = Uint8Array.from(sig.match(/../g) ?? [], (s) => Number.parseInt(s, 16));
    if (!(await crypto.subtle.verify('Ed25519', publicKey, signature, signed))) return reject();
  }
  let payload: { op: number; t: string; d: EventData };
  try {
    payload = JSON.parse(new TextDecoder('utf-8', { fatal: true, ignoreBOM: false }).decode(bytes));
  } catch {
    return reject(400);
  }
  if (unsigned && payload?.op !== 13) return reject();
  if (!payload?.d || typeof payload.d !== 'object') return reject(400);
  const { op, t, d } = payload;
  if (op === 13) {
    // QQ's URL challenge can omit both signature headers. Never sign arbitrary
    // strings (in particular, a serialized event) or dispatch a challenge.
    const { plain_token, event_ts } = d;
    if (
      typeof plain_token !== 'string' ||
      !/^[A-Za-z0-9_-]{1,128}$/.test(plain_token) ||
      typeof event_ts !== 'string' ||
      !recent(event_ts)
    )
      return reject(400);
    const { key } = await keys(secret);
    const signature = await crypto.subtle.sign('Ed25519', key, encoder.encode(event_ts + plain_token));
    return Response.json({ plain_token, signature: hex(signature) });
  }
  if (op !== 0 || typeof t !== 'string') return reject(400);
  const event = await change(t, d);
  if (event) await env.COORDINATOR.getByName('bridge').event(await hash(env.STAGE, app), event);
  return Response.json({ op: 12, d: 0 });
}

export class QQEvents extends WorkerEntrypoint<Env> {
  async fetch(req: Request) {
    try {
      return await receive(req, this.env);
    } catch {
      console.error({ event: 'qq_callback_failed' });
      return reject(503);
    }
  }
}
