import type { Coordinator } from './coordinator';

export type Payload = { to: string; text: string; ttl: number } & (
  | { channel: 'email'; subject: string }
  | { channel: 'qq_group' | 'qq_user' }
);
export type Channel = Payload['channel'];
export type Job = { id: string; client: string; payload: Payload };
export type Env = {
  COORDINATOR: DurableObjectNamespace<Coordinator>;
  EMAIL: Queue<Job>;
  QQ: Queue<Job>;
  STAGE: 'preview' | 'production';
  EMAIL_DAILY: number;
  QQ_DAILY: number;
  CLIENTS: string;
  RESEND_API_KEY?: string;
  QQ_APP_ID?: string;
  QQ_APP_SECRET?: string;
};

type Client = { token: string; channels: Channel[]; emailDaily?: number; qqDaily?: number; from?: string };
const encoder = new TextEncoder();
const mailbox = /^[a-z0-9_+%-]+(?:\.[a-z0-9_+%-]+)*@(?:[a-z0-9-]+\.)+[a-z]{2,63}$/i;
const channels = ['email', 'qq_group', 'qq_user'];

export function clients(env: Env): Map<string, Client> {
  const data = JSON.parse(env.CLIENTS);
  if (!data || typeof data !== 'object' || Array.isArray(data)) throw new Error('Invalid clients');
  const entries = new Map(Object.entries<Client>(data));
  const tokens = new Set<string>();
  for (const [id, c] of entries) {
    if (
      !/^[a-z0-9_-]{1,48}$/.test(id) ||
      typeof c.token !== 'string' ||
      !/^[\w-]{32,128}$/.test(c.token) ||
      tokens.has(c.token) ||
      !Array.isArray(c.channels) ||
      c.channels.some((ch) => !channels.includes(ch)) ||
      (c.channels.includes('email') &&
        (typeof c.from !== 'string' || !mailbox.test(c.from) || !validLimit(c.emailDaily))) ||
      (c.channels.some((ch) => ch !== 'email') && !validLimit(c.qqDaily))
    )
      throw new Error('Invalid client policy');
    tokens.add(c.token);
  }
  return entries;
}

function validLimit(value: unknown): value is number {
  return typeof value === 'number' && Number.isSafeInteger(value) && value >= 0;
}

export function authenticate(req: Request, env: Env) {
  const id = req.headers.get('X-Client-Id') ?? '';
  const client = clients(env).get(id);
  if (!client) return;
  const expected = encoder.encode(`Bearer ${client.token}`);
  const actual = encoder.encode(req.headers.get('Authorization') ?? '');
  if (actual.length === expected.length && crypto.subtle.timingSafeEqual(actual, expected)) return { id, client };
}

export function policy(env: Env, client: Client | undefined, channel: Channel) {
  if (!client?.channels.includes(channel)) return;
  const email = channel === 'email';
  const limit = email ? client.emailDaily : client.qqDaily;
  const shared = email ? env.EMAIL_DAILY : env.QQ_DAILY;
  if (!validLimit(shared) || !validLimit(limit) || (env.STAGE !== 'preview' && env.STAGE !== 'production'))
    throw new Error('Invalid environment');
  if (env.STAGE === 'production' && (email ? !env.RESEND_API_KEY : !env.QQ_APP_ID || !env.QQ_APP_SECRET))
    throw new Error('Missing credentials');
  return { limit, shared, sender: email ? client.from : env.QQ_APP_ID };
}

export async function hash(...values: unknown[]): Promise<string> {
  const digest = await crypto.subtle.digest('SHA-256', encoder.encode(JSON.stringify(values)));
  return Array.from(new Uint8Array(digest), (b) => b.toString(16).padStart(2, '0')).join('');
}

// Rebuild in fixed field order. Unknown fields (including sender overrides) are errors.
export function parsePayload(input: unknown): Payload | undefined {
  if (!input || typeof input !== 'object' || Array.isArray(input)) return;
  const { channel, to, text, subject, ttl = 3600 } = input as Record<string, unknown>;
  if (
    typeof ttl !== 'number' ||
    !Number.isInteger(ttl) ||
    ttl < 60 ||
    ttl > 21600 ||
    typeof to !== 'string' ||
    typeof text !== 'string' ||
    !text.trim() ||
    text.includes('\0')
  )
    return;
  const fields = ['channel', 'to', 'text', 'ttl'];
  if (channel === 'email') fields.push('subject');
  if (Object.keys(input).some((k) => !fields.includes(k))) return;
  if (channel === 'email') {
    if (
      to.length > 254 ||
      !mailbox.test(to) ||
      typeof subject !== 'string' ||
      !subject.trim() ||
      subject.length > 200 ||
      /[\r\n]/.test(subject) ||
      subject.includes('\0')
    )
      return;
    return { channel, to, text, subject, ttl };
  }
  if ((channel === 'qq_group' || channel === 'qq_user') && /^[A-Za-z0-9_-]{1,128}$/.test(to) && text.length <= 2000)
    return { channel, to, text, ttl };
}

export async function readPayload(req: Request): Promise<Payload | 400 | 413 | 415> {
  if (req.headers.get('content-type')?.split(';')[0]?.trim().toLowerCase() !== 'application/json') return 415;
  if (!req.body) return 400;
  const reader = req.body.getReader();
  const bytes = new Uint8Array(64 * 1024);
  let length = 0;
  try {
    while (true) {
      const { done, value } = await reader.read();
      if (done) break;
      if (length + value.length > bytes.length) {
        await reader.cancel();
        return 413;
      }
      bytes.set(value, length);
      length += value.length;
    }
    return (
      parsePayload(
        JSON.parse(new TextDecoder('utf-8', { fatal: true, ignoreBOM: false }).decode(bytes.subarray(0, length))),
      ) ?? 400
    );
  } catch {
    return 400;
  }
}
