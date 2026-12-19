# Pioneer Bridge

内部纯文本消息网关。调用方通过 Cloudflare Service Binding 提交单条消息，Bridge 用两个独立的 Queue 投递到 Resend 和官方 QQ Bot。每个环境只有一个名为 `bridge` 的 SQLite Durable Object。Bridge 不读取调用方数据库，不保存业务身份或模板。仅生产环境通过独立入口接收 QQ 配对和授权变更事件。

## 接入

在调用方对应的 Wrangler 环境中配置绑定。生产环境将 `service` 换为 `pioneer-bridge-production`。Bridge 关闭了 `workers.dev` 和 Preview URLs，未配置公网路由。

```json
{ "services": [{ "binding": "BRIDGE", "service": "pioneer-bridge-preview" }] }
```

为调用方单独设置 `BRIDGE_TOKEN` Secret。每条逻辑消息生成一个稳定的 `key`，超时重试时保留原值和请求内容。示例中的主机名仅供绑定构造 URL。

```ts
const response = await env.BRIDGE.fetch('https://bridge/v1/messages', {
  method: 'POST',
  headers: {
    'X-Client-Id': 'example',
    Authorization: `Bearer ${env.BRIDGE_TOKEN}`,
    'Idempotency-Key': key,
    'Content-Type': 'application/json',
  },
  body: JSON.stringify({ channel: 'email', to: 'user@example.org', subject: '通知', text: '内容', ttl: 900 }),
});
```

`POST /v1/messages` 接收最多 64 KiB 的 UTF-8 JSON，拒绝未知字段。`Idempotency-Key` 为 1–128 位字母、数字或 `_.:-`。`text` 必填且非空。`ttl` 从第一次预留起算，单位为秒，可选 60–21600 的整数，默认 3600。

| channel | to | 附加约束 |
| --- | --- | --- |
| `email` | 单个常用 ASCII 邮箱地址 | 必填 `subject`，最多 200 个 UTF-16 码元，无换行。发件地址由网关指定 |
| `qq_group` | 当前机器人的 `group_openid` | `text` 最多 2000 个 UTF-16 码元 |
| `qq_user` | 当前机器人的 `user_openid` | 同上。使用好友单聊 OpenID，不传 QQ 号或群成员 ID |

- `202 {"id":"…"}` 表示队列已确认写入。相同客户端、相同键和内容重放返回 `200` 与现有状态，换内容返回 `409`。
- `400/413/415` 表示请求无效、过大或格式错误，`401/403` 表示身份或渠道权限错误，`429` 表示日预算不足。`503` 或网络异常可能已经入队，至少等 10 秒后用原键重试，别换键。如果尚未写入队列，只有调用方重试才能补交正文。
- `GET /v1/messages/{id}` 和 `GET /v1/stats/YYYY-MM-DD` 只需相同的身份头，仅返回本客户端的数据。未知或越权 ID 返回 `404`。状态包含 `id, channel, state, attempts, expiresAt`，统计返回 `{date, counts: [{channel, event, n}]}`，按事件发生的 UTC 日汇总 `reserved`、`quota`、`attempt`、`retry` 和各终态。

## QQ 绑定

调用方后端使用相同的客户端身份头和 Service Binding。调用方负责验证预约凭证、登录态或管理权限，并将绑定请求关联到发起者。每笔授权互相独立，别名和使用期限由调用方维护。客户端令牌及 OpenID 不下发到浏览器。

1. 后端 `POST /v1/bindings`，JSON 仅传 `{"channel":"qq_user"}` 或 `{"channel":"qq_group"}`。返回 201，含 `bindingId, channel, state, expiresAt, code`。有效期 5 分钟，每分钟每客户端最多创建 60 次，全局 120 次。Preview 直接模拟 `matched`，不会访问 QQ。
2. 单聊优先展示 `shareUrl`（如有），电脑端将链接生成为二维码，手机端直接打开。用户通过[分享链接](https://bot.q.qq.com/wiki/develop/api-v2/autogen/api/v2_generate_url_link.post.html)加好友时，[FRIEND_ADD](https://bot.q.qq.com/wiki/develop/api-v2/autogen/event/friend_add.html) 的 `scene_param` 会带回配对码。已是好友或无链接时私聊发送 `绑定 <code>`。群聊由群主或管理员在目标群真正 @ 机器人并发送 `绑定 <code>`。不处理普通聊天，不自动回复。
3. 后端 `GET /v1/bindings/{bindingId}` 查询 `pending` 或 `matched`。首个有效事件锁定目标。原发起方确认是自己的操作后，后端 `POST /v1/bindings/{bindingId}/confirm`，得到 `confirmed` 与 `targetId`，重复确认返回同一 ID。未匹配确认返回 409。可用 `DELETE /v1/bindings/{bindingId}` 取消未确认的请求。过期返回 410，定时清理后返回 404。不要记录或公开分享链接、配对码及绑定标识。
4. 将 `targetId` 与业务对象关联。投递时使用 `{"channel":"qq_user","target":"tgt_…","text":"通知"}` 以及消息幂等键。QQ 的 `target` 和原始 `to` 二选一。建议新客户端配置 `"qqDirect":false` 禁止直发 OpenID，省略时兼容历史调用。不存在、未启用、跨客户端或机器人身份不符的目标不可用于新消息。
5. `GET /v1/targets/{targetId}` 查询 `active`、`disabled` 或 `revoked`。主动消息开关事件更新授权可用状态，删除好友、退群或 `DELETE /v1/targets/{targetId}` 撤销授权并清除 OpenID。撤销记录保留约 48 小时。业务用途结束时调用方应主动解绑。换绑新建授权，旧消息不转投。消费和向 QQ 发送前复核授权，已发出的请求不可拦截。

## 语义及运维

- 预留幂等键与日配额在一次 SQLite 事务内完成。入队确认丢失时，消费者可直接认领 `pending`。队列重复投递需通过内容摘要、当前权限、发送身份和状态检查。`queued`、`sending`、`retry` 表示排队、已认领和退避中。
- `sent` 只表示上游已受理。其余终态为 `simulated`、`failed`、`expired` 和 `unknown`。发送中断且 60 秒内没有结果时按 `unknown` 处理。先核对上游记录，避免手动重复发送。状态与幂等键保留到过期后 48 小时，过后应避免再提交旧请求。每 10 分钟清理过期记录，统计保留当日及此前 30 个 UTC 日。
- 每条最多认领 3 次，退避至少 10 秒、60 秒。Resend 使用网关消息 ID 作 [24 小时幂等键](https://resend.com/docs/dashboard/emails/idempotency-keys)，限流尊重 `Retry-After`，超时或 5xx 可以在 TTL 内重试。QQ [主动消息](https://bot.q.qq.com/wiki/develop/api-v2/server-inter/message/overview.html)不带被动回复参数。获取令牌失败或发送遇到 401/429 可重试，发送超时、5xx 或无法确认受理时停止并标记 `unknown`。
- 两个渠道分别限制每秒 5 次认领，QQ 群聊和私聊合计每分钟 20 次。队列最多重试 20 次，包含本地限流等待和基础设施故障。已过期的任务不会发起新投递。队列耗尽重试且未能回写时，由状态查询或定时清理收敛到期状态。
- `EMAIL_DAILY` 和 `QQ_DAILY` 默认分别为 80、200，按实际账户用量预留余量。配额按 UTC 日、客户端及共享渠道同时检查，失败不返还，同日重试不重复扣减，跨日消费重新检查并预留。上游另有账户、关系、月度等限制，需单独监控。
- 在 Cloudflare 查看 Queues 积压、重试、Workers 错误和 Durable Object 指标。结构化日志可按 `event`、`id`、`state` 排查。关闭自动请求日志和追踪。队列含正文和投递地址或目标 ID，应限制读取权限。消息表和日志不保存正文、收件地址、原始幂等键或凭证。绑定表存配对码摘要，配对成功后仅待确认记录和有效或暂停的授权保留所需 OpenID。

## 本地开发

使用 Node.js 24 和 npm。运行 `npm ci`、`npm run verify`，依次检查严格类型、Biome、Workers Vitest 和两套环境和回调入口的 Wrangler dry-run。测试拦截上游请求。`npm run dev` 默认使用本地 Preview，强制模拟所有渠道。

在被忽略的 `.dev.vars.preview` 中填写 `CLIENTS`。下例仅用于本地，部署时分别生成随机令牌，例如 `openssl rand -hex 32`。

```dotenv
CLIENTS='{"example":{"token":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","channels":["email","qq_group","qq_user"],"from":"notify@example.org","emailDaily":20,"qqDaily":40}}'
```

`CLIENTS` 是以客户端 ID 为键的 JSON 对象。ID 使用 1–48 位小写字母、数字、`_` 或 `-`。令牌必须互不相同，使用 32–128 位字母、数字、`_` 或 `-`。只开放所需 `channels`。邮件需要 `from` 和 `emailDaily`，两种 QQ 权限共用 `qqDaily` 和当前环境的机器人。配额须为非负整数，设为 0 可暂停。更换发件地址或机器人、撤销权限会阻止旧任务发出。

## 部署

1. 每个环境在对应 Cloudflare 账户中创建两个队列。以下命令使用 Preview，生产环境获授权后将 `preview` 替换为 `production`。首次部署会应用 SQLite 迁移。

   ```sh
   npx wrangler queues create pioneer-bridge-preview-email
   npx wrangler queues create pioneer-bridge-preview-qq
   ```

2. 在 GitHub 建立 `preview`、`production` 两个 Environment，分别配置 `CLOUDFLARE_ACCOUNT_ID`、`CLOUDFLARE_API_TOKEN` 和 `CLIENTS` Secrets。Cloudflare 令牌需能部署 Worker、管理队列绑定和定时触发器。`CLIENTS` 只填 JSON 值。为生产环境启用审核和 `main` 分支限制，隔离各环境的令牌。
3. 生产环境另配 `RESEND_API_KEY`、`QQ_APP_ID`、`QQ_APP_SECRET` Secrets。确认 Resend 发件域已验证，QQ Bot 具备主动发送权限、目标关系和接口访问条件。工作流通过 `--secrets-file` 将应用凭证随版本写入 Worker Secrets，轮换时更新对应 GitHub Environment 后重新发布。
4. Push 和 PR 只执行检查。通过 **Actions → Pioneer Bridge → Run workflow** 从 `main` 选择目标环境，默认 `preview`。先用 Preview 验证绑定和 `simulated` 终态。Production 会真实发送。
5. Production 工作流同时发布私有 Worker `pioneer-bridge-qq-events`，仅转发 `POST /qq/events` 到 Bridge 的 `QQEvents` 命名入口。QQ 校验时未能访问 `workers.dev`，因此用同账户的 Cloudflare Pages 提供 HTTPS 地址。Pages 只绑定这个私有 Worker，不配置密钥。每次生产发布检查实际回调地址的访问边界。
6. 首次搭建时，待两个生产 Worker 发布后，用有 Pages 权限的账号执行以下命令。若使用其他项目名，先同步修改 `pages/wrangler.jsonc`。首次发布遇到入口检查失败时，在 Pages 就绪后重新运行。只有入口路径或 Pages 绑定更改时才需重新上传，日常发布不需要给 Actions 增加 Pages 权限。

   ```sh
   npx wrangler pages project create pioneer-bridge-qq-events --production-branch main
   npm run build
   mkdir -p dist/pages
   cp dist/ingress/ingress.js dist/pages/_worker.js
   (cd pages && npx wrangler pages deploy --branch main --no-bundle)
   ```

7. 在 QQ 开放平台配置 `https://pioneer-bridge-qq-events.pages.dev/qq/events`，选择部分接收，订阅 `C2C_MESSAGE_CREATE`、`FRIEND_ADD`、`FRIEND_DEL`、`C2C_MSG_RECEIVE`、`C2C_MSG_REJECT`、`GROUP_AT_MESSAGE_CREATE`、`GROUP_DEL_ROBOT`、`GROUP_BOT_PROACTIVE_MSG_CHANGE`。按[官方签名规范](https://bot.q.qq.com/wiki/develop/api-v2/dev-prepare/interface-framework/sign.html)校验 AppID、时间戳和原始请求签名。仅 [URL 验证](https://bot.q.qq.com/wiki/develop/api-v2/dev-prepare/event-emit/webhook.html)（`op=13`）可省略两个签名头，仅签署时间差不超过 5 分钟且字符集受限的短令牌，不写入状态。确认 QQ 后台验证通过，并核实机器人可添加范围。绑定不证明真实 QQ 号，也不保证用户已开启主动消息。
