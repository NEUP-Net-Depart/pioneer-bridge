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
) {
  return worker.fetch(
    new Request(`https://bridge${path}`, {
      method: body ? 'POST' : 'GET',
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
