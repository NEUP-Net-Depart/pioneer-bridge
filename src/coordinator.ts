import { DurableObject } from 'cloudflare:workers';
import type { Change, Scope } from './bindings';
import type { Channel, Env, QQChannel } from './contract';
import type { Outcome } from './providers';

const DAY = 86_400_000;
const day = (time: number) => new Date(time).toISOString().slice(0, 10);
type Limits = { limit: number; shared: number };
type Reservation = {
  target?: string;
  client: string;
  key: string;
  digest: string;
  sender: string;
  channel: Channel;
  ttl: number;
};
type Final = 'sent' | 'simulated' | 'failed' | 'expired' | 'unknown';
type Row = {
  id: string;
  client: string;
  channel: Channel;
  digest: string;
  sender: string;
  state: 'pending' | 'queued' | 'sending' | 'retry' | Final;
  attempts: number;
  expires: number;
  next: number;
  charged: string;
  uncertain: number;
};
function view({ id, channel, state, attempts, expires }: Row) {
  return { id, channel, state, attempts, expiresAt: new Date(expires).toISOString() };
}

// One named object per environment. No network I/O in a transaction.
export class Coordinator extends DurableObject<Env> {
  private sql = this.ctx.storage.sql;
  constructor(ctx: DurableObjectState, env: Env) {
    super(ctx, env);
    this.sql.exec(`CREATE TABLE IF NOT EXISTS messages (
      id TEXT PRIMARY KEY, client TEXT NOT NULL, key TEXT NOT NULL, digest TEXT NOT NULL, sender TEXT NOT NULL,
      channel TEXT NOT NULL, state TEXT NOT NULL, attempts INTEGER DEFAULT 0,
      expires INTEGER NOT NULL, next INTEGER NOT NULL, charged TEXT NOT NULL,
      uncertain INTEGER DEFAULT 0, UNIQUE(client, key));
      CREATE INDEX IF NOT EXISTS expiry ON messages(expires);
      CREATE INDEX IF NOT EXISTS leases ON messages(state, next);
      CREATE TABLE IF NOT EXISTS daily (
        day TEXT, client TEXT, channel TEXT, event TEXT, n INTEGER,
        PRIMARY KEY(day,client,channel,event));
      CREATE TABLE IF NOT EXISTS recent (provider TEXT, at INTEGER);
      CREATE TABLE IF NOT EXISTS bindings(
        id TEXT PRIMARY KEY, client TEXT NOT NULL, sender TEXT NOT NULL, channel TEXT NOT NULL,
        code TEXT UNIQUE, expires INTEGER NOT NULL, openid TEXT, target TEXT, matched INTEGER);
      CREATE INDEX IF NOT EXISTS binding_expiry ON bindings(expires);
      CREATE TABLE IF NOT EXISTS targets(
        id TEXT PRIMARY KEY, client TEXT NOT NULL, sender TEXT NOT NULL, channel TEXT NOT NULL,
        openid TEXT, state TEXT NOT NULL, changed INTEGER NOT NULL);
      CREATE INDEX IF NOT EXISTS recipient ON targets(sender,channel,openid);`);
  }

  createBinding(scope: Scope, code: string, simulate: boolean) {
    const now = Date.now();
    const { mine, total } = this.sql
      .exec<{ mine: number; total: number }>(
        'SELECT COUNT(*) FILTER(WHERE client=?) mine, COUNT(*) total FROM bindings WHERE expires>?',
        scope.client,
        now + 240000,
      )
      .one();
    if (mine >= 60 || total >= 120) return;
    const bindingId = `bnd_${crypto.randomUUID()}`;
    this.sql.exec(
      'INSERT INTO bindings(id,client,sender,channel,code,expires,openid,matched) VALUES (?,?,?,?,?,?,?,?)',
      bindingId,
      scope.client,
      scope.sender,
      scope.channel,
      simulate ? null : code,
      now + 300000,
      simulate ? bindingId : null,
      simulate ? now : null,
    );
    return {
      bindingId,
      channel: scope.channel,
      state: simulate ? 'matched' : 'pending',
      expiresAt: new Date(now + 300000).toISOString(),
    };
  }

  binding(
    client: string,
    sender: string,
    channels: QQChannel[],
    bindingId: string,
    action: 'get' | 'cancel' | 'confirm',
  ) {
    return this.ctx.storage.transactionSync(() => {
      const row = this.sql
        .exec<{
          channel: QQChannel;
          code: string | null;
          openid: string | null;
          expires: number;
          target: string | null;
          matched: number;
        }>('SELECT * FROM bindings WHERE id=? AND client=? AND sender=?', bindingId, client, sender)
        .toArray()[0];
      if (!row || !channels.includes(row.channel)) return;
      const base = { bindingId, channel: row.channel, expiresAt: new Date(row.expires).toISOString() };
      if (!row.target && row.expires <= Date.now()) return { ...base, state: 'expired' };
      if (action === 'cancel' && !row.target) {
        this.sql.exec('UPDATE bindings SET openid=NULL,code=NULL WHERE id=?', bindingId);
      } else if (action === 'confirm' && row.openid && !row.target) {
        row.target = `tgt_${crypto.randomUUID()}`;
        this.sql.exec(
          "INSERT INTO targets VALUES(?,?,?,?,?,'active',?)",
          row.target,
          client,
          sender,
          row.channel,
          row.openid,
          row.matched,
        );
        this.sql.exec('UPDATE bindings SET target=?,openid=NULL WHERE id=?', row.target, bindingId);
      }
      if (row.target) return { ...base, state: 'confirmed', targetId: row.target };
      return {
        ...base,
        state: action === 'cancel' || (!row.code && !row.openid) ? 'cancelled' : row.openid ? 'matched' : 'pending',
      };
    });
  }

  target(client: string, sender: string, channels: QQChannel[], targetId: string, revoke: boolean) {
    const row = this.sql
      .exec<{ channel: QQChannel; state: string }>(
        'SELECT channel,state FROM targets WHERE id=? AND client=? AND sender=?',
        targetId,
        client,
        sender,
      )
      .toArray()[0];
    if (!row || !channels.includes(row.channel)) return;
    if (revoke && row.state !== 'revoked') {
      this.sql.exec("UPDATE targets SET state='revoked',openid=NULL,changed=? WHERE id=?", Date.now(), targetId);
      row.state = 'revoked';
    }
    return { targetId, ...row };
  }

  event(sender: string, event: Change) {
    this.ctx.storage.transactionSync(() => {
      const { kind, channel, openid, at } = event;
      if (kind === 'match') {
        // A single conditional update wins even when QQ redelivers events.
        this.sql.exec(
          `UPDATE bindings SET openid=?,matched=?,code=NULL WHERE sender=? AND channel=? AND code=?
          AND expires>? AND expires<=?`,
          openid,
          at,
          sender,
          channel,
          event.codeHash,
          Date.now(),
          at + 301000,
        );
        return;
      }
      if (kind !== 'active')
        this.sql.exec(
          'UPDATE bindings SET openid=NULL WHERE sender=? AND channel=? AND openid=? AND matched<=?',
          sender,
          channel,
          openid,
          at,
        );
      this.sql.exec(
        `UPDATE targets SET state=?,changed=?,openid=? WHERE sender=? AND channel=? AND openid=?
        AND (changed<? OR (changed=? AND ?!='active'))`,
        kind,
        at,
        kind === 'revoked' ? null : openid,
        sender,
        channel,
        openid,
        at,
        at,
        kind,
      );
    });
  }

  resolve(client: string, sender: string, channel: Channel, id: string) {
    return this.sql
      .exec<{ openid: string }>(
        "SELECT openid FROM targets WHERE id=? AND client=? AND sender=? AND channel=? AND state='active'",
        id,
        client,
        sender,
        channel,
      )
      .toArray()[0]?.openid;
  }

  private count(row: Pick<Row, 'client' | 'channel'>, event: string) {
    this.sql.exec(
      `INSERT INTO daily VALUES (?,?,?,?,1) ON CONFLICT DO UPDATE SET n=n+1`,
      day(Date.now()),
      row.client,
      row.channel,
      event,
    );
  }

  private charge(row: Pick<Row, 'client' | 'channel'>, limits: Limits) {
    const usage = this.sql
      .exec<{ mine: number; total: number }>(
        `SELECT COALESCE(SUM(n) FILTER (WHERE client=?),0) mine, COALESCE(SUM(n),0) total
      FROM daily WHERE day=? AND event='reserved' AND (channel='email')=?`,
        row.client,
        day(Date.now()),
        Number(row.channel === 'email'),
      )
      .one();
    if (usage.mine >= limits.limit || usage.total >= limits.shared) return false;
    this.count(row, 'reserved');
    return true;
  }

  reserve(input: Reservation, limits: Limits) {
    return this.ctx.storage.transactionSync(() => {
      const now = Date.now();
      const row = this.sql
        .exec<Row>('SELECT * FROM messages WHERE client=? AND key=?', input.client, input.key)
        .toArray()[0];
      if (row) {
        if (row.digest !== input.digest) return { error: 'conflict' } as const;
        this.settle(row, now);
        if (row.state !== 'pending') return { existing: view(row) } as const;
        if (row.next > now) return { error: 'pending' } as const;
        this.sql.exec('UPDATE messages SET next=? WHERE id=?', now + 10000, row.id);
        return { publish: row.id } as const;
      }
      if (input.target && !this.resolve(input.client, input.sender, input.channel, input.target))
        return { error: 'not_found' } as const;
      if (!this.charge(input, limits)) {
        this.count(input, 'quota');
        return { error: 'quota' } as const;
      }
      const id = crypto.randomUUID();
      this.sql.exec(
        `INSERT INTO messages(id,client,key,digest,sender,channel,state,expires,next,charged)
        VALUES(?,?,?,?,?,?,'pending',?,?,?)`,
        id,
        input.client,
        input.key,
        input.digest,
        input.sender,
        input.channel,
        now + input.ttl * 1000,
        now + 10000,
        day(now),
      );
      return { publish: id } as const;
    });
  }

  published(id: string) {
    // The consumer can overtake the producer's confirmation, including after a lost response.
    this.sql.exec("UPDATE messages SET state='queued',next=0 WHERE id=? AND state='pending'", id);
  }

  private finish(row: Row, state: Final) {
    row.state = state;
    this.sql.exec('UPDATE messages SET state=? WHERE id=?', state, row.id);
    this.count(row, state);
    console.log({ event: 'delivery', id: row.id, channel: row.channel, state, attempts: row.attempts });
  }

  private settle(row: Row, now: number) {
    // Once a worker disappears mid-send there is no evidence that the side effect failed.
    if (row.state === 'sending' && row.next <= now) this.finish(row, 'unknown');
    if (['pending', 'queued', 'retry'].includes(row.state) && row.expires <= now)
      this.finish(row, row.uncertain ? 'unknown' : 'expired');
  }

  status(client: string, id: string) {
    const row = this.sql.exec<Row>('SELECT * FROM messages WHERE client=? AND id=?', client, id).toArray()[0];
    if (!row) return null;
    this.settle(row, Date.now());
    return view(row);
  }

  stats(client: string, date: string) {
    return this.sql
      .exec('SELECT channel,event,n FROM daily WHERE day=? AND client=? ORDER BY channel,event', date, client)
      .toArray();
  }

  claim(id: string, digest: string, sender: string, limits: Limits | null, target?: string) {
    return this.ctx.storage.transactionSync(() => {
      const row = this.sql.exec<Row>('SELECT * FROM messages WHERE id=?', id).toArray()[0];
      if (!row || row.digest !== digest) return null;
      const now = Date.now();
      this.settle(row, now);
      if (!['pending', 'queued', 'retry'].includes(row.state)) return null;
      if (
        !limits?.limit ||
        !limits.shared ||
        sender !== row.sender ||
        (target && !this.resolve(row.client, sender, row.channel, target))
      ) {
        this.finish(row, row.uncertain ? 'unknown' : 'failed');
        return null;
      }
      if (row.state === 'retry' && row.next > now) return { delay: Math.ceil((row.next - now) / 1000) };
      if (row.charged !== day(now) && !this.charge(row, limits)) {
        this.finish(row, row.uncertain ? 'unknown' : 'failed');
        return null;
      }
      this.sql.exec('UPDATE messages SET charged=? WHERE id=?', day(now), id);
      // Small shared rolling windows, including retries, across both QQ routes and all clients.
      const email = row.channel === 'email';
      const provider = email ? 'email' : 'qq';
      const windowMs = email ? 1000 : 60000;
      this.sql.exec('DELETE FROM recent WHERE provider=? AND at<=?', provider, now - windowMs);
      const { n, first, burst } = this.sql
        .exec<{ n: number; first: number; burst: number }>(
          'SELECT COUNT(*) n, MIN(at) first, COUNT(*) FILTER (WHERE at>?) burst FROM recent WHERE provider=?',
          now - 1000,
          provider,
        )
        .one();
      if (burst >= 5 || n >= 20) {
        this.published(id);
        return { delay: n >= 20 ? Math.ceil((first + windowMs - now) / 1000) : 1 };
      }
      this.sql.exec('INSERT INTO recent VALUES(?,?)', provider, now);
      this.sql.exec("UPDATE messages SET state='sending',attempts=attempts+1,next=? WHERE id=?", now + 60000, id);
      this.count(row, 'attempt');
      return { attempt: row.attempts + 1, expires: row.expires };
    });
  }

  complete(id: string, attempt: number, result: Outcome) {
    return this.ctx.storage.transactionSync(() => {
      const row = this.sql
        .exec<Row>("SELECT * FROM messages WHERE id=? AND state='sending' AND attempts=?", id, attempt)
        .toArray()[0];
      if (!row) return 0;
      if (result.state === 'sent' || result.state === 'simulated') {
        this.finish(row, result.state);
        return 0;
      }
      const uncertain = row.uncertain || result.state === 'unknown' || (result.state === 'retry' && result.uncertain);
      if (result.state === 'retry' && attempt < 3) {
        const delay = Math.max(attempt === 1 ? 10 : 60, result.after ?? 0);
        const next = Date.now() + delay * 1000;
        if (next < row.expires) {
          this.sql.exec(
            "UPDATE messages SET state='retry',next=?,uncertain=? WHERE id=?",
            next,
            Number(!!uncertain),
            id,
          );
          this.count(row, 'retry');
          console.warn({ event: 'retry', id, channel: row.channel, attempt, delay });
          return delay;
        }
      }
      this.finish(row, uncertain ? 'unknown' : result.state === 'expired' ? 'expired' : 'failed');
      return 0;
    });
  }

  sweep() {
    const now = Date.now();
    const rows = this.sql
      .exec<Row>(
        `SELECT * FROM messages WHERE (state='sending' AND next<=?) OR
      (state IN ('pending','queued','retry') AND expires<=?) LIMIT 500`,
        now,
        now,
      )
      .toArray();
    for (const row of rows) this.settle(row, now);
    this.sql.exec(
      "DELETE FROM messages WHERE expires<? AND state IN ('sent','simulated','failed','expired','unknown')",
      now - 2 * DAY,
    );
    this.sql.exec('DELETE FROM bindings WHERE expires<?', now);
    this.sql.exec("DELETE FROM targets WHERE state='revoked' AND changed<?", now - 2 * DAY);
    this.sql.exec('DELETE FROM daily WHERE day<?', day(now - 30 * DAY));
  }
}
