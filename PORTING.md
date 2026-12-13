# 移植记录：dsh-cmdgo-provider 0.9.9（DSH 0.2.2）

## 目标与基线

| 项 | 值 |
| --- | --- |
| 上游 | [Ajwyunsx/dsh-cmdgo-provider](https://github.com/Ajwyunsx/dsh-cmdgo-provider) `9cc55bf`（0.9.4，2026-10-15） |
| 本机 DSH 运行时 | `@deepseek-ai/dsh` 0.2.2-rc.1（App 启动的 `dsh web`） |
| 类型面校验 | 0.2.2-rc.5（npm `latest`）与 0.2.2-rc.1 均 `tsc --noEmit` 通过 |
| 插件版本 | 0.9.9 |

## 改了什么

只有一处真正的破坏性变化，其余为打包与文档：

1. **`LlmError` 的失败码收紧**（0.2.2-rc.5）。rc.5 把构造函数第二参数从
   `string` 改成 `BuiltinLlmFailureCode = keyof LLM_FAILURE_CODES | HTTP_${number}`，
   而插件原来返回自由字符串 `PERMISSION`。
   - `src/adapter.ts`、`src/protocol.ts` 新增
     `type LlmFailureCode = ConstructorParameters<typeof LlmError>[1]`：
     在 rc.1 上解析为 `string`，在 rc.5 上解析为内置码联合，一份源码兼容两代。
   - 网关的 `MODEL_NOT_IN_PLAN`（403）改映射为 **`MODEL_UNSUPPORTED`**。
     它不在 `FAILOVER_CODES` 里，所以不会拿一个必然失败的请求去烧别的账号额度；
     同时它也不在宿主默认可重试集合里，语义与「当前套餐不含该模型」一致。
   - `httpErrorCode()` / `streamErrorCode()` 的返回类型改为 `LlmFailureCode`。
2. `package.json` 版本 0.9.7；README 顶部加移植说明；新增本文件。
3. 无其它逻辑改动：协议、账号池、额度、HUD、图像、工具双射、自愈全部沿用上游。

## 0.9.7：INVALID_REQUEST「Tool result is missing」根因修复

本机实测（真实网关，2026-12-06）定位到**两个叠加缺陷**，均与上游 0.9.4 一致：

1. **结果段被图片消息打断**（`src/protocol.ts`）。旧 `serializeUser` 每条结果消息
   产出一条 `tool` + 紧跟一条带图片的 `user`。当一步里同时有「图片工具」和「另一个
   工具」时，线缆上是 `tool(call_img) → user(image) → tool(call_bash)`，第二条结果
   被隔开，网关判 `Tool result is missing for tool call call_bash.`。
   修复：连续结果累积成一段统一发出（多条 `tool` 消息合并成一条），文字与图片
   延后到整段之后。
2. **自愈点名的解析把句点算进 id**（`src/adapter.ts`）。`MISSING_TOOL_RESULT_PATTERN`
   的字符类含 `.`，网关原文 `… for tool call call_x. [model=…]` 被读成 `call_x.`，
   与请求里的 `call_x` 不匹配 → `declared.has(id)` 恒 false，自愈从未真正触发。
   修复：单数和复数（`Tool results are missing for tool calls a, b.`）都认，只在
   尾部剥离标点；id 内部的点号保留。

回归测试：`smoke-protocol` 新增 `[A2]`（结果段连续性 / 合并 / 尾随闲聊不被并吞），
`smoke-repair` 新增 `[4b]`（无句点、句末句点 + 模型后缀、复数三种措辞）。

## 0.9.8：STREAM_CLOSED 截断处置

现场（2026-12-06 连续 3 次）：`Command Code stream ended without finish-step or finish
(341/501/617 event(s) received)`。会话记录里能算出来：最后一条 `reasoning-delta`
之后**静默 11–16 秒**，然后连接直接 EOF，没有任何终态事件——是对端掐断，不是解析问题。

旧行为有两个问题：

1. 整轮直接失败，已经流给用户的正文/工具调用一并作废；
2. `STREAM_CLOSED` 不在宿主默认 `retryableCodes`
   （`EMPTY_RESPONSE`/`RATE_LIMIT`/`SERVER`/`TIMEOUT`/`TRANSPORT`，见
   `dsh-llm/lib/types/retry-policy.js`）里，因此也不会被 `dsh-llm-retry` 重试。

改动：

- `src/adapter.ts`：流结束没有终态时，若**已交付可见内容**（正文或工具调用）则补一个
  `{kind:'stop'}` 终态按部分内容收束，并通过 `onTruncated` 让宿主记一条 warn；
  只有 reasoning 时仍抛 `STREAM_CLOSED`（这一轮交付不了任何内容）。
- `src/adapter.ts`：`providerRetryPolicy()` 在非 `always` 模式下把 `STREAM_CLOSED`
  并入 `retryableCodes`（去重、保留其它字段），让截断能自动重试。
- `src/index.ts`：接上 `onTruncated` → `[cmdgo] 流被对端截断…` 日志。

回归测试：`smoke-empty-turn` 新增 `[8]`（截断有三种状态：正文 / 工具调用 / 只有推理）
与 `[9]`（可重试码合并、去重、`always` 模式不改写、退避参数原样保留）。

## 0.9.9：单账号内部重试 + 空闲超时收紧

现场（2026-12-07）：`stream ended without finish-step or finish (1 event(s) received)`，
同一份会话日志里还夹着数十次 `TRANSPORT`（fetch 直接失败）与三次
`idle timeout after 300000ms`。0.9.8 已让 `STREAM_CLOSED` 可被宿主重试
（`policyKey` 里能看到 `STREAM_CLOSED`），但暴露了两个新问题：

1. **适配器内部一次都不重试**：`attempts = min(poolSize, 4)`，单账号恒为 1，
   任何瞬时断连都只能靠宿主步骤级重试（每轮可见失败 + 退避）。
2. **空闲超时 300s**：连接已死却干等五分钟。

改动（`src/adapter.ts`）：

- 新增 `SAME_ACCOUNT_RETRIES = 2`：轮转预算用完后，同一账号再试两次，
  只对连接层失败码（`TRANSPORT`/`SERVER`/`TIMEOUT`/`STREAM_CLOSED`），
  退避 400/800ms，可被 `options.signal` 打断。
- **同账号重试不调用 `onKeyFailure`**：否则唯一账号会被打进冷却，重试越多越糟。
  只有真的换到另一个账号时才记失败。
- `DEFAULT_STREAM_IDLE_TIMEOUT_MS` 300_000 → 90_000（正常流是连续增量推送，
  实测断流前只静默 11–16 秒）。

回归测试：新增 `scripts/smoke-retry.mjs`（单账号断流自动重试、重试用尽仍抛原始码、
不记账号失败、已流出内容不重放、池化换号语义、超时值），已并入 `npm run smoke`
（11 个套件）。

> `dsh.client.inject` 里的 `@deepseek-ai/dsh-client-ui-slots` 在 0.2.2 已不是独立
> 包（slots 服务由 renderer bundle 提供）。宿主客户端加载器对「inject 的包不在
> 模块图里」是**跳过**而不是报错（`dsh-client-modules/lib/client.js` 的
> `arriveGraphRow`），因此保留该声明不会阻断加载；真正的服务等待由
> `exports.inject = ['slots']` 负责。

## 构建

```sh
DSH_CHECKOUT=/opt/dsh bash scripts/build.sh
```

`tsc` 从 `node_modules/` 的 dev 类型链接解析（本次用 npm 安装的
`@deepseek-ai/*@0.2.2-rc.1` / `rc.5`），产物写入 `lib/`。
`lib/client.js` 是上游手写 bundle，不经 tsc，原样保留。

## 验证

```sh
# 类型（两套宿主类型面各跑一次）
tsc -p tsconfig.json --noEmit          # 0.2.2-rc.1 → exit 0
tsc -p tsconfig.json --noEmit          # 0.2.2-rc.5 → exit 0

# 冒烟（lib/ 产物，10 个脚本）
DSH_HOST_MODULES=/opt/dsh/node_modules npm run smoke
```

结果：10/10 通过（protocol / repair / go-plan / request-stats / meter / client /
empty-turn / settings / settings-projection / image-target）。

隔离 `DSH_HOME` 起了一个真实 `dsh web`（副本 profile，端口 3182）做装配验证：

- 启动无报错，`/api/cmdgo/status` 返回 `ok: true`、`modelCount: 62`
  （模型目录已从 `api.commandcode.ai` 拉取成功）；
- `__DSH_BOOT__` 图里出现 `dsh-cmdgo-provider` 行，`client.js` 以
  `text/javascript` 正常返回（51 KB，包含 `settings.section`、HUD 注册代码）；
- `POST /api/cmdgo/login` 生成 `https://commandcode.ai/studio/auth/cli?...`，
  本机回调服务器在 `127.0.0.1:5959` 监听；
- `Content-Type: text/plain` 的跨站 POST 被 415 拒绝（0.6.2+ 的 CSRF 闸门生效）。

**未验证**：真实账号的 OAuth 回调、真实网关流式对话、浏览器里设置页的实际渲染
（需要账号与浏览器；客户端注册逻辑由 `smoke-client` 的 React/DOM 桩覆盖）。

## 安装与启用

已安装进 `~/.dsh/profiles/web`（依赖 + `dsh.profile.bundles`）：

```sh
dsh plugin --profile web add /root/.dsh/plugins/dsh-cmdgo-provider-0.9.9.tgz
```

运行中的引擎只在启动时装配 bundle，因此需要**重启 DSH 引擎 / App**。重启后：

1. 「设置 → CommandCode Go」→「生成登录地址」→「打开登录页」，浏览器授权后
   回调自动写入凭据（`COMMANDCODE_API_KEY`，多账号时按账号分 ref）；
2. 「Models」页选择 **Command Code Go** 及模型；
3. 会话头部右侧出现额度胶囊，点开是账号池面板。

## 回滚

```sh
dsh plugin --profile web remove dsh-cmdgo-provider
```

若 profile 的 `cordis.patch.yml` 里残留同 id 的 `disabled: true`，需要一并删除，
否则重装后不会自装配。