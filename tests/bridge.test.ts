import { createPrivateKey, sign, verify, createPublicKey } from 'node:crypto';
import { receive } from '../src/events';
import ingress from '../src/ingress';
import { createMessageBatch, reset, runInDurableObject } from 'cloudflare:test';
import { env as bindings } from 'cloudflare:workers';
import { assert, afterEach, beforeEach, expect, it, vi } from 'vitest';
import type { Env, Job } from '../src/contract';
import worker from '../src/index';

const mail = { channel: 'email', to: 'target@example.org', subject: 'subject', text: 'private body' };
const qq = { channel: 'qq_group', to: 'GROUP_1', text: 'private body' };
const a = 'a'.repeat(32);
const b = 'b'.repeat(32);
const sendEmail = vi.fn<(job: Job) => Promise<void>>();
const sendQQ = vi.fn<(job: Job) => Promise<void>>();
const http = vi.fn<typeof fetch>();
let env: Env;
const db = () => env.COORDINATOR.getByName('bridge');

beforeEach(() => {
  vi.stubGlobal('fetch', http);
  env = {
    COORDINATOR: (bindings as unknown as Env).COORDINATOR,
    STAGE: 'preview',
    EMAIL_DAILY: 3,
    QQ_DAILY: 2,
    CLIENTS: JSON.stringify({
      alpha: {
        token: a,
        channels: ['email', 'qq_group', 'qq_user'],
        emailDaily: 2,
        qqDaily: 2,
        from: 'alpha@example.org',
      },
      beta: { token: b, channels: ['email'], emailDaily: 2, from: 'beta@example.org' },
    }),
    EMAIL: { send: sendEmail } as unknown as Queue<Job>,
    QQ: { send: sendQQ } as unknown as Queue<Job>,
  };
});
afterEach(async () => {
  vi.unstubAllGlobals();
  vi.resetAllMocks();
  await reset();
});
function call(
  body?: unknown,
  key = 'one',
  client = 'alpha',
  path = '/v1/messages',
  token = client === 'alpha' ? a : b,
  method = body ? 'POST' : 'GET',
) {
  return worker.fetch(
    new Request(`https://bridge${path}`, {
      method,
      headers: {
        'X-Client-Id': client,
        Authorization: `Bearer ${token}`,
        'Idempotency-Key': key,
        'Content-Type': 'application/json',
      },
      body: JSON.stringify(body),
    }),
    env,
  );
}
async function consume(job: Job, provider = 'email') {
  const batch = createMessageBatch(`pioneer-bridge-${env.STAGE}-${provider}`, [
    { body: job, id: 'queue-id', timestamp: Date.now(), attempts: 1 },
  ]);
  const [message] = batch.messages;
  if (!message) throw new Error('Empty queue');
  const retry = vi.spyOn(message, 'retry');
  const ack = vi.spyOn(message, 'ack');
  await worker.queue(batch, env);
  return { retry, ack };
}
function change(sql: string) {
  return runInDurableObject(db(), (_, ctx) => {
    ctx.storage.sql.exec(sql);
  });
}

it('isolates credentials, channels, sender, status and daily statistics', async () => {
  expect((await call(mail, 'one', 'alpha', undefined, b)).status).toBe(401);
  expect((await call(qq, 'one', 'beta')).status).toBe(403);
  expect((await call({ ...mail, from: 'forged@example.org' })).status).toBe(400);
  expect((await call({ ...mail, to: 'a@example.org,b@example.org' })).status).toBe(400);
  expect((await call({ ...mail, text: 'x'.repeat(65536) })).status).toBe(413);
  const reply = await call(mail);
  expect(reply.status).toBe(202);
  const { id } = await reply.json<{ id: string }>();
  expect((await call(undefined, '', 'beta', `/v1/messages/${id}`)).status).toBe(404);
  const stats = `/v1/stats/${new Date().toISOString().slice(0, 10)}`;
  expect(await (await call(undefined, '', 'beta', stats)).json()).toMatchObject({ counts: [] });
  expect((await call(mail, 'one', 'beta')).status).toBe(202);
});

it('serializes competing keys and enforces both client and shared budgets', async () => {
  const same = await Promise.all([call(mail), call(mail)]);
  expect(same.filter((r) => r.status === 202)).toHaveLength(1);
  expect(sendEmail).toHaveBeenCalledTimes(1);
  const res = await Promise.all([call(mail, 'two'), call(mail, 'three')]);
  expect(res.map((r) => r.status).sort()).toEqual([202, 429]);
  expect(sendEmail).toHaveBeenCalledTimes(2);

  expect((await call(mail, 'four')).status).toBe(429);
  expect((await call(mail, 'one', 'beta')).status).toBe(202);
  expect((await call(mail, 'two', 'beta')).status).toBe(429);
});

it('recovers ambiguous publication with the original id and accepts only one matching job', async () => {
  sendEmail.mockRejectedValueOnce(new Error('queue connection lost'));
  expect((await call(mail)).status).toBe(503);
  expect((await call(mail)).status).toBe(503);
  expect((await call({ ...mail, text: 'changed' })).status).toBe(409);
  await change('UPDATE messages SET next=0');
  expect((await call(mail)).status).toBe(202);
  const job = sendEmail.mock.calls[0]?.[0];
  assert(job);
  expect(sendEmail.mock.calls[1]?.[0].id).toBe(job.id);
  await consume({ ...job, payload: { ...job.payload, text: 'tampered' } });
  await consume(job, 'qq');
  expect(await db().status('alpha', job.id)).toMatchObject({ state: 'queued', attempts: 0 });
  await Promise.all([consume(job), consume(job)]);
  expect(http).not.toHaveBeenCalled();
  const replay = await call(mail);
  expect(replay.status).toBe(200);
  expect(await replay.json()).toMatchObject({ id: job.id, state: 'simulated', attempts: 1 });
  expect(await db().stats('alpha', new Date().toISOString().slice(0, 10))).toContainEqual({
    channel: 'email',
    event: 'reserved',
    n: 1,
  });
});

it('expires queued jobs and closes abandoned sends as unknown without replay', async () => {
  await call(qq);
  await call({ ...qq, channel: 'qq_user' }, 'two');
  await change("UPDATE messages SET expires=0 WHERE channel='qq_group'");
  await change("UPDATE messages SET state='sending',next=0,attempts=1 WHERE channel='qq_user'");
  for (const [job] of sendQQ.mock.calls) await consume(job, 'qq');
  expect(await (await call(qq)).json()).toMatchObject({ state: 'expired', attempts: 0 });
  expect(await (await call({ ...qq, channel: 'qq_user' }, 'two')).json()).toMatchObject({
    state: 'unknown',
    attempts: 1,
  });
  expect(http).not.toHaveBeenCalled();
});

it('checks shared quota again when a backlog crosses midnight', async () => {
  env.EMAIL_DAILY = 1;
  await call(mail);
  await change("UPDATE messages SET charged='2000-01-01'");
  const job = sendEmail.mock.calls[0]?.[0];
  assert(job);
  await consume(job);
  expect(await db().status('alpha', job.id)).toMatchObject({ state: 'failed', attempts: 0 });
});

it('pins Resend identity and key, respects backoff and preserves uncertainty after the attempt limit', async () => {
  env.STAGE = 'production';
  env.RESEND_API_KEY = 'mock';
  http
    .mockRejectedValueOnce(new Error('timeout'))
    .mockResolvedValueOnce(
      Response.json({ name: 'rate_limit_exceeded' }, { status: 429, headers: { 'retry-after': '90' } }),
    )
    .mockRejectedValueOnce(new Error('timeout'));
  await call(mail);
  const job = sendEmail.mock.calls[0]?.[0];
  assert(job);
  expect((await consume(job)).retry).toHaveBeenCalledWith({ delaySeconds: 10 });
  await consume(job);
  expect(http).toHaveBeenCalledTimes(1);
  await change('UPDATE messages SET next=0');
  expect((await consume(job)).retry).toHaveBeenCalledWith({ delaySeconds: 90 });
  await change('UPDATE messages SET next=0');
  expect((await consume(job)).ack).toHaveBeenCalledOnce();
  await consume(job);
  expect(http).toHaveBeenCalledTimes(3);
  for (const [url, init] of http.mock.calls) {
    expect(url).toBe('https://api.resend.com/emails');
    expect(init?.headers).toMatchObject({ 'Idempotency-Key': job.id, Authorization: 'Bearer mock' });
    expect(JSON.parse(String(init?.body))).toMatchObject({ from: 'alpha@example.org', to: [mail.to] });
  }
  expect(await db().status('alpha', job.id)).toMatchObject({ state: 'unknown', attempts: 3 });
});

it('sends proactive QQ text to the correct OpenID routes and never replays an ambiguous POST', async () => {
  env.STAGE = 'production';
  env.QQ_APP_ID = 'mock-app';
  env.QQ_APP_SECRET = 'mock-secret';
  http
    .mockResolvedValueOnce(Response.json({ access_token: 'access', expires_in: '7200' }))
    .mockRejectedValueOnce(new Error('timeout'))
    .mockResolvedValueOnce(Response.json({ id: 'msg' }));
  await call(qq);
  await call({ ...qq, channel: 'qq_user' }, 'two');
  const group = sendQQ.mock.calls[0]?.[0],
    user = sendQQ.mock.calls[1]?.[0];
  assert(group && user);
  expect((await consume(group, 'qq')).ack).toHaveBeenCalledOnce();
  await consume(group, 'qq');
  await consume(user, 'qq');
  expect(http.mock.calls.map(([url]) => url)).toEqual([
    'https://api.bot.qq.com/app/getAppAccessToken',
    'https://api.bot.qq.com/v2/groups/GROUP_1/messages',
    'https://api.bot.qq.com/v2/users/GROUP_1/messages',
  ]);
  const init = http.mock.calls[1]?.[1];
  expect(init?.headers).toMatchObject({ Authorization: 'QQBot access' });
  expect(JSON.parse(String(init?.body))).toEqual({ msg_type: 0, content: qq.text });
  expect(await db().status('alpha', group.id)).toMatchObject({ state: 'unknown' });
  expect(await db().status('alpha', user.id)).toMatchObject({ state: 'sent' });
});

it('does not deliver queued mail under a replaced sender identity', async () => {
  await call(mail);
  const job = sendEmail.mock.calls[0]?.[0];
  assert(job);
  env.CLIENTS = env.CLIENTS.replace('alpha@example.org', 'other@example.org');
  await consume(job);
  expect(await db().status('alpha', job.id)).toMatchObject({ state: 'failed', attempts: 0 });
});

const api = (path: string, method = 'GET', client = 'alpha') => call(undefined, '', client, path, undefined, method);
async function start(channel = 'qq_user') {
  const response = await call({ channel }, '', 'alpha', '/v1/bindings');
  expect(response.status).toBe(201);
  return response.json<{ bindingId: string; code: string; shareUrl?: string; state: string }>();
}
async function confirm(binding: string) {
  const res = await api(`/v1/bindings/${binding}/confirm`, 'POST');
  expect(res.status).toBe(200);
  return (await res.json<{ targetId: string }>()).targetId;
}

const secret = '12345678901234567890123456789012';
const privateKey = createPrivateKey({
  key: Buffer.concat([Buffer.from('302e020100300506032b657004220420', 'hex'), Buffer.from(secret)]),
  format: 'der',
  type: 'pkcs8',
});
function callback(payload: unknown, offset = 0, alter = false) {
  const ts = String(Math.floor(Date.now() / 1000) + offset);
  const body = JSON.stringify(payload);
  const sig = sign(null, Buffer.from(ts + body), privateKey);
  return receive(
    new Request('https://events/qq/events', {
      method: 'POST',
      body: alter ? body + ' ' : body,
      headers: { 'X-Bot-Appid': 'bot', 'X-Signature-Timestamp': ts, 'X-Signature-Ed25519': sig.toString('hex') },
    }),
    env,
  );
}
function event(t: string, d: Record<string, unknown>) {
  return callback({ op: 0, t, d: { timestamp: Math.floor(Date.now() / 1000), ...d } });
}
function production() {
  Object.assign(env, { STAGE: 'production', QQ_APP_ID: 'bot', QQ_APP_SECRET: secret });
}

it('keeps API routes private and authenticates raw callback bytes, timestamp and QQ handshake', async () => {
  production();
  const challenge = { op: 13, d: { plain_token: 'challenge', event_ts: String(Math.floor(Date.now() / 1000)) } };
  const forwarded = vi.fn();
  expect(
    (
      await ingress.fetch(new Request('https://events/v1/messages', { method: 'POST' }), {
        EVENTS: { fetch: forwarded } as unknown as Fetcher,
      })
    ).status,
  ).toBe(404);
  expect(forwarded).not.toHaveBeenCalled();
  expect((await callback(challenge, -400)).status).toBe(401);
  expect((await callback(challenge, 0, true)).status).toBe(401);
  const unsigned = (payload: unknown, headers = {}) =>
    receive(
      new Request('https://events/qq/events', {
        method: 'POST',
        headers: { 'X-Bot-Appid': 'bot', ...headers },
        body: JSON.stringify(payload),
      }),
      env,
    );
  expect((await unsigned({ op: 0, t: 'FRIEND_DEL', d: {} })).status).toBe(401);
  expect((await unsigned(challenge, { 'X-Bot-Appid': 'other' })).status).toBe(401);
  expect((await unsigned(challenge, { 'X-Signature-Ed25519': '' })).status).toBe(401);
  expect((await unsigned({ op: 13, d: { ...challenge.d, plain_token: '{"op":0}' } })).status).toBe(400);
  expect((await unsigned({ op: 13, d: { ...challenge.d, event_ts: '1000000000' } })).status).toBe(400);
  const res = await unsigned(challenge);
  expect(res.status).toBe(200);
  const data = await res.json<{ plain_token: string; signature: string }>();
  expect(await (await callback(challenge)).json()).toEqual(data);
  expect(
    verify(
      null,
      Buffer.from(challenge.d.event_ts + challenge.d.plain_token),
      createPublicKey(privateKey),
      Buffer.from(data.signature, 'hex'),
    ),
  ).toBe(true);
});

it('matches only group admins, pins the first match and rejects cross-client or revoked delivery', async () => {
  production();
  env.CLIENTS = JSON.stringify({ ...JSON.parse(env.CLIENTS), beta: { token: b, channels: ['qq_group'], qqDaily: 2 } });
  const { bindingId, code } = await start('qq_group');
  const base = `/v1/bindings/${bindingId}`;
  const mention = (role: string, id: string) =>
    event('GROUP_AT_MESSAGE_CREATE', { content: `绑定 ${code}`, group_openid: id, author: { member_role: role } });
  await mention('member', 'bad');
  expect((await api(`${base}/confirm`, 'POST')).status).toBe(409);
  expect((await api(base, 'GET', 'beta')).status).toBe(404);
  await mention('admin', 'first');
  await mention('owner', 'other');
  const [target, replay] = await Promise.all([confirm(bindingId), confirm(bindingId)]);
  expect(replay).toBe(target);
  const path = `/v1/targets/${target}`;
  expect((await api(path, 'DELETE', 'beta')).status).toBe(404);
  const body = { target, channel: 'qq_group', text: 'notice' };
  expect((await call(body, 'k', 'beta')).status).toBe(404);
  expect((await call({ ...body, channel: 'qq_user' })).status).toBe(404);
  expect((await call({ ...body, to: 'other' })).status).toBe(400);
  expect((await call(body)).status).toBe(202);
  const job = sendQQ.mock.calls[0]?.[0];
  assert(job);
  expect(JSON.stringify(job)).not.toContain('first');
  await event('GROUP_BOT_PROACTIVE_MSG_CHANGE', { group_openid: 'first', allow_proactive_msg: false });
  expect(await (await api(path)).json()).toMatchObject({ state: 'disabled' });
  await consume(job, 'qq');
  expect(await db().status('alpha', job.id)).toMatchObject({ state: 'failed', attempts: 0 });
  expect((await api(path, 'DELETE')).status).toBe(200);
  await event('GROUP_BOT_PROACTIVE_MSG_CHANGE', {
    group_openid: 'first',
    allow_proactive_msg: true,
    timestamp: Math.floor(Date.now() / 1000) + 1,
  });
  expect((await call(body, 'new')).status).toBe(404);
  expect(http).not.toHaveBeenCalled();
});

it('binds by share link or direct chat and revokes both grants when the friend is removed', async () => {
  production();
  http.mockImplementation(async (url) => {
    if (String(url).endsWith('getAppAccessToken')) return Response.json({ access_token: 'access', expires_in: '7200' });
    if (String(url).endsWith('generate_url_link')) return Response.json({ data: { url: 'https://qun.qq.com/share' } });
    return Response.json({ id: 'msg' });
  });
  const a = await start(),
    b = await start();
  expect(a.shareUrl).toBe('https://qun.qq.com/share');
  await event('FRIEND_ADD', { openid: 'recipient', scene_param: a.code });
  await event('C2C_MESSAGE_CREATE', { author: { user_openid: 'recipient' }, content: `绑定 ${b.code}` });
  const first = await confirm(a.bindingId),
    second = await confirm(b.bindingId);
  expect(first).not.toBe(second);
  const body = { target: first, channel: 'qq_user', text: 'notice' };
  await call(body);
  const job = sendQQ.mock.calls[0]?.[0];
  assert(job);
  await consume(job, 'qq');
  expect(http.mock.calls.at(-1)?.[0]).toBe('https://api.bot.qq.com/v2/users/recipient/messages');
  await event('FRIEND_DEL', { openid: 'recipient' });
  for (const id of [first, second])
    expect(await (await api(`/v1/targets/${id}`)).json()).toMatchObject({ state: 'revoked' });
});

it('simulates pairing in preview, expires confirmations and checks revocation before consumption', async () => {
  env.CLIENTS = env.CLIENTS.replace('"alpha":{', '"alpha":{"qqDirect":false,');
  expect((await call(qq)).status).toBe(403);
  const a = await start();
  expect(a.state).toBe('matched');
  await change('UPDATE bindings SET expires=0');
  expect((await api(`/v1/bindings/${a.bindingId}/confirm`, 'POST')).status).toBe(410);
  const b = await start();
  const target = await confirm(b.bindingId);
  await call({ channel: 'qq_user', target, text: 'body' });
  const job = sendQQ.mock.calls[0]?.[0];
  assert(job);
  await api(`/v1/targets/${target}`, 'DELETE');
  await consume(job, 'qq');
  expect(await db().status('alpha', job.id)).toMatchObject({ state: 'failed', attempts: 0 });
  expect(http).not.toHaveBeenCalled();
});
