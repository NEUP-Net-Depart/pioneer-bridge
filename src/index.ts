import { authenticate, clients, hash, parsePayload, policy, readObject, type Env, type Job } from './contract';
import { bindings, reply } from './bindings';
export { QQEvents } from './events';
import { deliver } from './providers';
export { Coordinator } from './coordinator';

const coordinator = (env: Env) => env.COORDINATOR.getByName('bridge');
async function route(req: Request, env: Env) {
  const auth = authenticate(req, env);
  if (!auth) return reply(401, { error: 'unauthorized' });
  const { id: client } = auth;
  const path = new URL(req.url).pathname;
  const db = coordinator(env);
  if (path.startsWith('/v1/bindings') || path.startsWith('/v1/targets/'))
    return bindings(req, path, env, client, auth.client);
  if (req.method === 'GET') {
    const id = /^\/v1\/messages\/([a-f0-9-]{36})$/.exec(path)?.[1];
    if (id) {
      const status = await db.status(client, id);
      return status ? reply(200, status) : reply(404, { error: 'not_found' });
    }
    const date = /^\/v1\/stats\/(\d{4}-\d{2}-\d{2})$/.exec(path)?.[1];
    if (date && Number.isFinite(Date.parse(date)) && new Date(date).toISOString().startsWith(date))
      return reply(200, { date, counts: await db.stats(client, date) });
  }
  if (req.method !== 'POST' || path !== '/v1/messages') return reply(404, { error: 'not_found' });
  const key = req.headers.get('Idempotency-Key') ?? '';
  if (!/^[A-Za-z0-9_.:-]{1,128}$/.test(key)) return reply(400, { error: 'invalid_key' });
  const body = await readObject(req);
  if (typeof body === 'number') return reply(body, { error: 'invalid_payload' });
  const payload = parsePayload(body);
  if (!payload) return reply(400, { error: 'invalid_payload' });
  const access = policy(env, auth.client, payload.channel);
  if (!access || (payload.channel !== 'email' && !payload.target && auth.client.qqDirect === false))
    return reply(403, { error: 'forbidden' });
  const digest = await hash(client, payload);
  const sender = await hash(env.STAGE, access.sender);
  const result = await db.reserve(
    {
      client,
      key: await hash(key),
      digest,
      sender,
      channel: payload.channel,
      ttl: payload.ttl,
      target: payload.target,
    },
    { limit: access.limit, shared: access.shared },
  );
  if (result.error)
    return reply(
      result.error === 'not_found' ? 404 : result.error === 'conflict' ? 409 : result.error === 'quota' ? 429 : 503,
      { error: result.error },
    );
  if (result.existing) return reply(200, result.existing);
  const id = result.publish;
  const queue = payload.channel === 'email' ? env.EMAIL : env.QQ;
  await queue.send({ id, client, payload }, { contentType: 'json' });
  await db.published(id);
  return reply(202, { id });
}

async function consume(env: Env, queue: string, job: Job) {
  const payload = parsePayload(job?.payload);
  if (!payload || typeof job.id !== 'string' || typeof job.client !== 'string') return;
  const provider = payload.channel === 'email' ? 'email' : 'qq';
  if (queue !== `pioneer-bridge-${env.STAGE}-${provider}`) return;
  const config = clients(env).get(job.client);
  const access =
    provider === 'qq' && !payload.target && config?.qqDirect === false
      ? undefined
      : policy(env, config, payload.channel);
  const digest = await hash(job.client, payload);
  const sender = await hash(env.STAGE, access?.sender);
  const db = coordinator(env);
  const claim = await db.claim(
    job.id,
    digest,
    sender,
    access ? { limit: access.limit, shared: access.shared } : null,
    payload.target,
  );
  if (!claim) return;
  if ('delay' in claim) return claim.delay;
  const outcome = await deliver(env, { ...job, payload }, access?.sender, claim.expires);
  return db.complete(job.id, claim.attempt, outcome);
}

export default {
  async fetch(req, env) {
    try {
      return await route(req, env);
    } catch {
      console.error({ event: 'request_failed' });
      return reply(503, { error: 'unavailable' });
    }
  },
  async queue(batch, env) {
    for (const message of batch.messages) {
      try {
        const delay = await consume(env, batch.queue, message.body);
        if (delay) message.retry({ delaySeconds: delay });
        else message.ack();
      } catch {
        console.error({ event: 'consumer_failed', attempt: message.attempts });
        message.retry({ delaySeconds: 60 });
      }
    }
  },
  async scheduled(_event, env) {
    await coordinator(env).sweep();
  },
} satisfies ExportedHandler<Env, Job>;
