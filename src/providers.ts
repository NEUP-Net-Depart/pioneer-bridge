import { hash, type Env, type Job } from './contract';

export type Outcome =
  | { state: 'sent' | 'simulated' | 'failed' | 'unknown' | 'expired' }
  | { state: 'retry'; uncertain?: boolean; after?: number };
const QQ = 'https://api.bot.qq.com';
let cached: { app: string; secret: string; token: string; until: number } | undefined;

async function post(url: string, body: unknown, headers: Record<string, string> = {}) {
  const response = await fetch(url, {
    method: 'POST',
    redirect: 'manual',
    signal: AbortSignal.timeout(10000),
    headers: { 'Content-Type': 'application/json', ...headers },
    body: JSON.stringify(body),
  });
  const json = await response.json<Record<string, unknown>>().catch(() => null);
  const data = json ?? {};
  const retry = Number(response.headers.get('retry-after'));
  const after = Number.isFinite(retry) && retry > 0 ? Math.ceil(retry) : 0;
  const accepted = response.ok && typeof data.id === 'string' && data.id.length > 0;
  return { status: response.status, data, after, accepted };
}

async function email(env: Env, { id, payload }: Job, from: string): Promise<Outcome> {
  if (payload.channel !== 'email' || !env.RESEND_API_KEY) return { state: 'failed' };
  try {
    const { status, data, after, accepted } = await post(
      'https://api.resend.com/emails',
      {
        from,
        to: [payload.to],
        subject: payload.subject,
        text: payload.text,
      },
      { Authorization: `Bearer ${env.RESEND_API_KEY}`, 'Idempotency-Key': id },
    );
    if (accepted) return { state: 'sent' };
    if (status === 429) return data.name === 'rate_limit_exceeded' ? { state: 'retry', after } : { state: 'failed' };
    if (status === 409)
      return data.name === 'concurrent_idempotent_requests'
        ? { state: 'retry', uncertain: true, after }
        : { state: 'unknown' };
    if (status >= 400 && status < 500 && status !== 408) return { state: 'failed' };
    return { state: 'retry', uncertain: true, after };
  } catch {
    return { state: 'retry', uncertain: true };
  }
}

async function token(app: string, secret: string) {
  const now = Date.now();
  if (cached && cached.app === app && cached.secret === secret && cached.until > now) return cached.token;
  const { status, data } = await post(`${QQ}/app/getAppAccessToken`, { appId: app, clientSecret: secret });
  if (status !== 200 || typeof data.access_token !== 'string' || !data.access_token) return;
  cached = { app, secret, token: data.access_token, until: now + (Number(data.expires_in) - 60) * 1000 };
  return cached.token;
}

export async function deliver(env: Env, job: Job, sender: string | undefined, expires: number): Promise<Outcome> {
  if (Date.now() >= expires) return { state: 'expired' };
  if (env.STAGE === 'preview') return { state: 'simulated' };
  if (env.STAGE !== 'production' || !sender) return { state: 'failed' };
  const { payload } = job;
  if (payload.channel === 'email') return email(env, job, sender);
  if (!env.QQ_APP_SECRET) return { state: 'failed' };
  const access = await token(sender, env.QQ_APP_SECRET).catch(() => undefined);
  if (!access) return { state: 'retry' };
  if (Date.now() >= expires) return { state: 'expired' };
  const to = payload.target
    ? await env.COORDINATOR.getByName('bridge').resolve(
        job.client,
        await hash(env.STAGE, sender),
        payload.channel,
        payload.target,
      )
    : payload.to;
  if (!to) return { state: 'failed' };
  if (Date.now() >= expires) return { state: 'expired' };
  const route = payload.channel === 'qq_group' ? 'groups' : 'users';
  try {
    const { status, data, accepted, after } = await post(
      `${QQ}/v2/${route}/${to}/messages`,
      { msg_type: 0, content: payload.text },
      { Authorization: `QQBot ${access}` },
    );
    if (status === 401) {
      cached = undefined;
      return { state: 'retry' };
    }
    if (status === 429) return { state: 'retry', after: Math.max(after, 60) };
    const code = Number(data.err_code ?? data.code ?? 0);
    if (status === 200 && accepted && code === 0) return { state: 'sent' };
    // Proactive messages have no documented deduplication key. Never replay an ambiguous POST.
    if (status === 408 || status >= 500 || status === 201 || status === 202 || code === 40054005)
      return { state: 'unknown' };
    if ((status >= 400 && status < 500) || (code >= 40000000 && code < 50000000)) return { state: 'failed' };
  } catch {
    return { state: 'unknown' };
  }
  return { state: 'unknown' };
}

// A missing share URL leaves private-message pairing available.
export async function shareLink(env: Env, code: string) {
  if (!env.QQ_APP_ID || !env.QQ_APP_SECRET) return;
  const access = await token(env.QQ_APP_ID, env.QQ_APP_SECRET);
  if (!access) return;
  const { status, data } = await post(
    `${QQ}/v2/generate_url_link`,
    { callback_data: code },
    { Authorization: `QQBot ${access}` },
  );
  const url = (data.data as { url?: unknown } | undefined)?.url;
  if (status !== 200 || typeof url !== 'string') return;
  const parsed = new URL(url);
  if (parsed.protocol === 'https:' && parsed.hostname.endsWith('.qq.com')) return url;
}
