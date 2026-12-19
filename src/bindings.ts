import { type Client, type Env, type QQChannel, hash, policy, readObject } from './contract';
import { shareLink } from './providers';

export type Scope = { client: string; sender: string; channel: QQChannel };
export type Change = { channel: QQChannel; openid: string; at: number } & (
  | { kind: 'match'; codeHash: string }
  | { kind: 'active' | 'disabled' | 'revoked' }
);

export function reply(status: number, body: unknown) {
  return Response.json(body, {
    status,
    headers: { 'Cache-Control': 'no-store', ...(status === 503 ? { 'Retry-After': '10' } : {}) },
  });
}

export async function bindings(req: Request, path: string, env: Env, client: string, config: Client) {
  const db = env.COORDINATOR.getByName('bridge');
  const sender = await hash(env.STAGE, env.QQ_APP_ID);
  const missing = () => reply(404, { error: 'not_found' });
  if (req.method === 'POST' && path === '/v1/bindings') {
    const data = await readObject(req);
    if (typeof data === 'number') return reply(data, { error: 'invalid_payload' });
    const { channel } = data;
    if (Object.keys(data).length !== 1 || (channel !== 'qq_user' && channel !== 'qq_group'))
      return reply(400, { error: 'invalid_payload' });
    const access = policy(env, config, channel);
    if (!access?.limit || !access.shared) return reply(403, { error: 'forbidden' });
    const code = Array.from(
      crypto.getRandomValues(new Uint8Array(12)),
      (n) => 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789'[n % 32],
    ).join('');
    const created = await db.createBinding({ client, sender, channel }, await hash(code), env.STAGE === 'preview');
    if (!created) return reply(429, { error: 'rate_limit' });
    const shareUrl =
      channel === 'qq_user' && env.STAGE === 'production'
        ? await shareLink(env, code).catch(() => undefined)
        : undefined;
    return reply(201, { ...created, code, shareUrl });
  }
  const binding = /^\/v1\/bindings\/(bnd_[a-f0-9-]{36})(\/confirm)?$/.exec(path);
  const target = /^\/v1\/targets\/(tgt_[a-f0-9-]{36})$/.exec(path)?.[1];
  const channels = config.channels.filter((c): c is QQChannel => c !== 'email');
  if (binding?.[1]) {
    const action = binding[2]
      ? req.method === 'POST' && 'confirm'
      : req.method === 'GET'
        ? 'get'
        : req.method === 'DELETE' && 'cancel';
    if (action) {
      const result = await db.binding(client, sender, channels, binding[1], action);
      if (!result) return missing();
      if (result.state === 'expired') return reply(410, result);
      return reply(
        (action === 'confirm' && result.state !== 'confirmed') || (action === 'cancel' && result.state === 'confirmed')
          ? 409
          : 200,
        result,
      );
    }
  }
  if (target && (req.method === 'GET' || req.method === 'DELETE')) {
    const result = await db.target(client, sender, channels, target, req.method === 'DELETE');
    return result ? reply(200, result) : missing();
  }
  return missing();
}
