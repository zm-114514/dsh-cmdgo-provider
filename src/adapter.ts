/**
 * Command Code Go adapter: a harness `LlmAdapter` whose stream transport is
 * Command Code's private `/alpha/generate` gateway, which is the only
 * endpoint a Go-plan subscription can call (the OpenAI-compatible Provider
 * API answers 403 for Go).
 *
 * The adapter is transport-only: connection facts (base URL, catalog,
 * reasoning defaults) arrive through a thunk resolved once per operation and
 * the bearer key through a per-request resolver, so the registering plugin
 * owns validation, layering, and credential policy. Model metadata — the
 * scanned Go catalog — flows through `listModels()` / `resolveModel()`.
 *
 * @module commandcode-go/adapter
 */

import {
  attributionHeaders,
  CONTEXT_WINDOW_EXCEEDED_CODE,
  isContextWindowExceededError,
  LlmAdapter,
  LlmError,
  ReasoningEffortId,
} from '@deepseek-ai/dsh-llm'
import type {
  GenerateOptions,
  LlmModelInfo,
  LlmModelReasoningInfo,
  LlmProviderInfo,
  LlmResolvedModelInfo,
  ResolvedRetryPolicy,
  StreamChunk,
} from '@deepseek-ai/dsh-llm'
import type { CredentialRef } from '@deepseek-ai/dsh-credentials'

/**
 * Failure code accepted by this host's `LlmError`. dsh 0.2.2-rc.5 tightened the
 * constructor from `string` to the built-in code union (plus `HTTP_<status>`),
 * while rc.1 still accepts any string; deriving it from the constructor keeps
 * one source compatible with both.
 */
type LlmFailureCode = ConstructorParameters<typeof LlmError>[1]
import { createHash, randomUUID } from 'node:crypto'
import { idleWatchdog, timeoutOf } from '@deepseek-ai/dsh-timeout'
import { buildRequest, CC_VERSION, DEFAULT_MAX_TOKENS, eventToChunks, gatewayErrorMessage, gatewayEventHasVisibleOutput, parseEventStream, streamErrorCode, streamErrorText, usageSummary } from './protocol.js'
import type { CcStreamState, CcUsageSummary, ImageResolver, RequestRepair, CompatibleContentBlock as ContentBlock, CompatibleMessage as Message } from './protocol.js'
import type { ModelInputModality } from './models.js'

/** One catalog model advertised by the adapter. */
export interface CommandCodeGoModel {
  /** Wire model id accepted by the gateway. */
  id: string
  /** Selector label; defaults to {@link id}. */
  name?: string
  /** Known combined request/response context capacity, when disclosed. */
  contextWindow?: number
  /** Per-request output cap. */
  maxTokens?: number
  /** Reasoning-effort ids the gateway accepts for this model, in display order. */
  efforts?: string[]
  /** Input modalities the model accepts; defaults to text-only. */
  inputModalities?: readonly ModelInputModality[]
}

/** Validated connection facts for one operation. */
export interface CommandCodeGoConnectionOptions {
  /** Credential reference resolved per request. */
  apiKeyEnv: CredentialRef
  /** Gateway base URL; `/alpha/generate` is appended. */
  baseURL: string
  /** Default per-request output cap. */
  maxTokens: number
  /** Positive context capacity used when the selected model has no exact value. */
  defaultContextWindow: number
  /** Scanned Go catalog; requests remain unrestricted. */
  models: readonly CommandCodeGoModel[]
  /** Provider-owned model-request retry policy, already resolved. */
  retryPolicy: ResolvedRetryPolicy
}

/** Constructor options for {@link CommandCodeGoAdapter}. */
export interface CommandCodeGoAdapterOptions {
  /** Current validated connection facts; called once per operation. */
  options: () => CommandCodeGoConnectionOptions
  /** Resolve the bearer token for one request; throws `MISSING_CREDENTIAL` when unavailable. */
  resolveApiKey: () => Promise<string>
  /** Account-pool size; bounds per-request failover attempts (default 1). */
  poolSize?: () => number
  /** The gateway accepted a request under this key — clear its failure bookkeeping. */
  onKeySuccess?: (apiKey: string) => void | Promise<void>
  /** A request failed on this key before the first byte — cool the account down. */
  onKeyFailure?: (apiKey: string, message: string) => void | Promise<void>
  /**
   * Resolve harness image attachments into gateway data URLs. Absent when the
   * host has no attachment service: images then degrade to a placeholder
   * instead of vanishing.
   */
  resolveImage?: ImageResolver
  /** Report one completed request's token usage (cache reads/writes included). */
  onRequestUsage?: (usage: CommandCodeGoRequestUsage) => void
  /**
   * A request was rejected for a broken tool-call/tool-result shape and is being
   * retried with the offending call dropped (self-heal). Reported once per heal.
   */
  onRepair?: (info: CommandCodeGoRepairInfo) => void
  /**
   * 流被对端截断（没有 finish-step / finish）但已交付可见内容，于是按部分内容收束。
   * 只是为了让这类事件在日志里可见——失败已经被兜住，不影响调用方。
   */
  onTruncated?: (info: CommandCodeGoTruncatedInfo) => void
}

/** One completed request's token usage, attributed to its conversation. */
export interface CommandCodeGoRequestUsage extends CcUsageSummary {
  /** Harness model id the request was addressed to. */
  model: string
  /** Harness session identity, when the loop stamped one. */
  sessionId?: string
  /** When the gateway finished reporting this request. */
  at: number
}

/** One self-heal decision: the gateway named these tool-call ids as missing results. */
export interface CommandCodeGoRepairInfo {
  /** Tool-call ids dropped from the retried request. */
  toolCallIds: readonly string[]
  /** The gateway's own error text (verbatim, for logs). */
  message: string
  /** Harness model id the failed request was addressed to. */
  model: string
}

/** 一条被对端截断但仍有可用内容的流（已按部分内容收束）。 */
export interface CommandCodeGoTruncatedInfo {
  /** Harness model id the truncated request was addressed to. */
  model: string
  /** 截断前收到的事件数（排查用）。 */
  events: number
  /** Harness session identity, when the loop stamped one. */
  sessionId?: string
}

/**
 * 本供应商**必须**可重试的失败码。
 *
 * `STREAM_CLOSED` 是连接被对端掐断（实测：推理流到一半静默 11–16 秒后 EOF）。
 * 它不在宿主默认集合（EMPTY_RESPONSE / RATE_LIMIT / SERVER / TIMEOUT / TRANSPORT）里，
 * 于是同一件事在别的供应商那儿会重试、在这儿却直接判死——会话就卡在一条
 * 无法自行恢复的失败上。重试是这类瞬时中断唯一正确的处置。
 */
const REQUIRED_RETRYABLE_CODES = ['STREAM_CLOSED'] as const

/** Hard cap on same-request key failovers, even for very large pools. */
const MAX_FAILOVER_ATTEMPTS = 4

/** Hard cap on history self-heals (drop a gateway-named tool call and retry). */
const MAX_REPAIR_ATTEMPTS = 4

/**
 * Official CLI session-id shape: `sess_<16 lowercase hex>`, minted once per CLI
 * process by `generateSessionId()` (`sess_${randomUUID().replace(/-/g,'').substring(0,16)}`).
 *
 * 早先这里发的是 `cli-<ISO 时间戳>`：既没有 `sess_` 字头、形状也和 CLI 不同，
 * 而上游网关对 `x-session-id` 是做格式识别/会话级缓存亲和的（同类适配器的社区
 * 先例里，缺会话头会直接 400 MissingSessionID）。issue #6 报告了这一点。
 *
 * 额外的语义修正：CLI 是**一会话一 id**（同一次进程里所有请求复用），所以本
 * 适配器按 harness 的会话身份派生成稳定 id —— 同一个对话的续写/重试复用同一个
 * id（保住缓存亲和），不同对话互不串味（旧实现整进程共用一个 id）。harness 没
 * 盖会话身份时（一次性调用）退回进程级常量，保持 CLI 的行为。
 */
const PROCESS_SESSION_ID = `sess_${randomUUID().replace(/-/g, '').slice(0, 16)}`

/** 会话身份 → 官方形状的稳定 session id（16 位小写十六进制）。 */
export function cliSessionIdFor(sessionId: string | undefined): string {
  if (sessionId === undefined || sessionId.length === 0) return PROCESS_SESSION_ID
  return `sess_${createHash('sha256').update(sessionId).digest('hex').slice(0, 16)}`
}

/**
 * CLI-shaped project slug: the official CLI derives `x-project-slug` from the
 * current working directory name (CommandCode CLI convention, e.g. `cc-proxy`).
 * Ours is a stable per-install slug so the gateway sees one consistent client.
 */
const PROJECT_SLUG = 'dsh-cmdgo'

function buildCliSessionId(sessionId: string | undefined): string {
  return cliSessionIdFor(sessionId)
}

function buildProjectSlug(): string {
  return PROJECT_SLUG
}

/** Error codes that justify switching to another account within one request. */
const FAILOVER_CODES = new Set(['AUTH', 'RATE_LIMIT', 'SERVER', 'TRANSPORT'])

function isFailoverError(error: unknown): boolean {
  return error instanceof LlmError && FAILOVER_CODES.has(error.failure.code)
}

/**
 * 错误码 → 「同一个账号再试一次」也值得。
 *
 * 这些全是**连接层**的瞬时故障，换账号并不能改变什么：现场日志里最常见的是
 * `STREAM_CLOSED`（收到 1 个 `start` 就 EOF）和 `TRANSPORT`（fetch 直接失败），
 * 再试一次通常就成功了。`AUTH` / `RATE_LIMIT` 不在此列——同一个 key 重试只会
 * 继续被拒。
 */
const SAME_ACCOUNT_RETRY_CODES = new Set(['TRANSPORT', 'SERVER', 'TIMEOUT', 'STREAM_CLOSED'])

function isSameAccountRetryable(error: unknown): boolean {
  return error instanceof LlmError && SAME_ACCOUNT_RETRY_CODES.has(error.failure.code)
}

/**
 * 单账号部署的额外重试次数。
 *
 * 旧实现 `attempts` 恒等于账号数，单账号就是 **1 次**：任何瞬时断连都只能靠宿主
 * 的步骤级重试兜底，而宿主每次都要走一轮可见的失败 + 退避。这里允许适配器自己在
 * 同一个账号上补两次（不记账号失败，避免把唯一账号打进冷却），把「1 个事件就 EOF」
 * 这类抖动消化在请求内部。
 */
const SAME_ACCOUNT_RETRIES = 2

/** 同账号重试前的退避基数（第 n 次重试等待 base × n）。 */
const SAME_ACCOUNT_RETRY_DELAY_MS = 400

/** 可被中止信号打断的等待；中止后立刻返回，不再重试。 */
function delay(ms: number, signal?: AbortSignal): Promise<void> {
  return new Promise<void>((resolve) => {
    if (signal?.aborted === true) {
      resolve()
      return
    }
    const done = (): void => {
      clearTimeout(timer)
      signal?.removeEventListener('abort', done)
      resolve()
    }
    const timer = setTimeout(done, ms)
    signal?.addEventListener('abort', done, { once: true })
  })
}

/**
 * Default maximum idle interval while an adapter stream read is outstanding.
 *
 * 从 300s 收到 90s（0.9.9）。现场日志里有三次「idle timeout after 300000ms」：
 * 连接其实早就死了，界面上却干等五分钟。实测这个网关正常时 reasoning / text
 * 增量是连续推送的，最后一条增量到连接断开也只有 11–16 秒——90 秒的静默已经
 * 可以断定这条流不会再有数据，早点失败才能早点重试。
 */
export const DEFAULT_STREAM_IDLE_TIMEOUT_MS = 90_000
/** Default combined request/response context capacity. */
export const DEFAULT_CONTEXT_WINDOW = 1_000_000
export { DEFAULT_MAX_TOKENS }

const STREAM_IDLE_TIMEOUT_CODE = 'LLM_STREAM_IDLE_TIMEOUT'
const OFF_REASONING_EFFORT = ReasoningEffortId('off')

/**
 * Effort labels in the gateway's own vocabulary, for selector display.
 *
 * `off` is NOT a level the gateway accepts — it is the CLI's own sentinel for
 * "name no effort and let the provider decide" (the bundled CLI does
 * `if (!n || "off" === n) return;` before building the request). It is labelled
 * `Auto` rather than `Off` on purpose: omitting the field does not disable
 * reasoning on this gateway, it selects the provider default, which measured
 * *heavier* than `max` on one model (121 vs 47 reasoning tokens).
 */
const EFFORT_LABELS: Readonly<Record<string, string>> = {
  off: 'Auto',
  low: 'Low',
  medium: 'Medium',
  high: 'High',
  xhigh: 'X-High',
  max: 'Max',
}

/**
 * The ladder used when a model's own effort list is unknown.
 *
 * Exactly the vocabulary the bundled CLI accepts (`Cw = ["low","medium",
 * "high","xhigh","max"]`). `minimal` is deliberately absent: it is NOT in that
 * set, and the gateway answers HTTP 400 `invalid_reasoning_effort` for it
 * (verified on two models) — offering it would only produce guaranteed
 * failures.
 */
const FULL_EFFORT_LADDER = ['low', 'medium', 'high', 'xhigh', 'max']

/** Values the gateway accepts; anything else is filtered out of the selector. */
const GATEWAY_EFFORTS: ReadonlySet<string> = new Set(FULL_EFFORT_LADDER)

function effortInfo(effort: string): { id: ReturnType<typeof ReasoningEffortId>, name: string } {
  return { id: ReasoningEffortId(effort), name: EFFORT_LABELS[effort] ?? effort }
}

function modelInfo(provider: string, model: CommandCodeGoModel): LlmModelInfo {
  return {
    provider,
    id: model.id,
    name: model.name ?? model.id,
    // 声明该模型真实接受的模态：漏报会让 harness 把图片换成占位文字
    // （`projectImagesForTextModel`），误报则会让适配器收到它无法发送的图片。
    inputModalities: [...(model.inputModalities ?? ['text'])],
  }
}

/**
 * Build the reasoning-effort selector for one model.
 *
 * Models with a known effort list expose exactly those levels; models whose
 * catalog entry is `—` expose the gateway's accepted ladder. In both cases
 * `Auto` is offered first, meaning "send no effort and let the provider
 * decide" — the same sentinel the bundled CLI uses. No default effort is
 * pinned, so a request that names none stays exactly that.
 *
 * Only values the gateway accepts may appear here: the harness rejects a
 * selection outside this list with `UNSUPPORTED_REASONING_EFFORT`, and the
 * gateway answers HTTP 400 for anything outside its own set.
 */
function reasoningFor(model: CommandCodeGoModel | undefined): LlmModelReasoningInfo {
  const declared = model?.efforts
  // 声明了档位就只给网关接受的子集；声明了却全是非法值时只留 Auto。
  // 未声明（`—`）时给网关的通用梯子。
  const levels = declared !== undefined && declared.length > 0
    ? declared.filter(effort => GATEWAY_EFFORTS.has(effort))
    : FULL_EFFORT_LADDER
  return {
    efforts: [
      { id: OFF_REASONING_EFFORT, name: EFFORT_LABELS.off! },
      ...levels.map(effortInfo),
    ],
  }
}

/**
 * Command Code Go adapter. One instance serves every model in the scanned Go
 * catalog; the harness model id IS the gateway wire model id.
 */
export class CommandCodeGoAdapter extends LlmAdapter {
  private readonly config: CommandCodeGoAdapterOptions

  constructor(config: CommandCodeGoAdapterOptions) {
    super()
    this.config = config
  }

  override providerInfo(provider: string): LlmProviderInfo {
    return { id: provider, name: 'Command Code Go' }
  }

  override providerRetryPolicy(_provider: string): ResolvedRetryPolicy {
    const policy = this.config.options().retryPolicy
    // `always` 模式本来就重试一切；其余（normal，或宿主没给 mode 的极简策略）
    // 补上本供应商必需的码。
    if (policy.mode === 'always') return policy
    const current = policy.retryableCodes ?? []
    const missing = REQUIRED_RETRYABLE_CODES.filter(code => !current.includes(code))
    if (missing.length === 0) return policy
    return {
      ...policy,
      retryableCodes: Object.freeze([...current, ...missing]),
    }
  }

  override listModels(provider: string): Promise<readonly LlmModelInfo[]> {
    return Promise.resolve(this.config.options().models.map(model => modelInfo(provider, model)))
  }

  override resolveModel(
    provider: string,
    model: string,
    _signal?: AbortSignal,
  ): Promise<LlmResolvedModelInfo> {
    const connection = this.config.options()
    const configured = connection.models.find(entry => entry.id === model)
    const info = configured === undefined
      ? modelInfo(provider, { id: model, name: model })
      : modelInfo(provider, configured)
    return Promise.resolve({
      ...info,
      context: { contextWindow: configured?.contextWindow ?? connection.defaultContextWindow },
      defaultMaxTokens: configured?.maxTokens ?? connection.maxTokens,
      reasoning: reasoningFor(configured),
    })
  }

  /**
   * Stream one completion. With a pooled key resolver each attempt takes the
   * next account; failures that occur before the first emitted chunk (auth,
   * rate limit, server, transport) fail over to another account inside the
   * same request. Once streaming has started, errors propagate unchanged —
   * a half-delivered answer must never be silently replayed.
   *
   * 另一条独立的容错路径是**历史自愈**：网关判请求形状不合法（点名某个
   * tool-call 缺结果）时，历史里的坏形状会被每一轮重发，会话永久卡死
   * （issue #5）。这里把网关点名的调用丢掉后用**同一个账号**重发一次——
   * 不切账号，所以不会烧别的账号额度，只是让这个会话能继续。
   */
  async * stream(options: GenerateOptions): AsyncIterable<StreamChunk> {
    const connection = this.config.options()
    const poolSize = this.config.poolSize?.() ?? 1
    // 账号轮转的预算：池里有几个号就最多换几次。
    const failoverAttempts = Math.max(1, Math.min(poolSize, MAX_FAILOVER_ATTEMPTS))
    // 轮转预算用完后再给同账号补几次（单账号部署只有这一条路）。
    const totalAttempts = failoverAttempts + SAME_ACCOUNT_RETRIES
    const dropped = new Set<string>()
    // 只修「这一轮真的发出去的调用」：网关点名的 id 不在请求里时，删掉它什么也
    // 改变不了，重发纯属浪费额度（现场见 issue #5 的 id 就是我们发出去的那个）。
    const declared = declaredToolCallIds(options.messages)
    let repairs = 0
    // key 在循环外解析，**自愈重试因此复用同一个账号**（池化时 resolveApiKey 每次
    // 调用都会轮询到下一个账号，不能靠"再解析一次"来保持同号）。
    let apiKey = await this.config.resolveApiKey()
    for (let attempt = 0; attempt < totalAttempts; attempt++) {
      const mayRetry = attempt < totalAttempts - 1
      let yielded = false
      try {
        for await (const chunk of this.open(options, connection, apiKey, dropped)) {
          yielded = true
          yield chunk
        }
        return
      } catch (error: unknown) {
        // 只修「一个字都没发出去」的请求：已经流出的内容不能悄悄重放。
        const named = yielded ? [] : missingToolCallIds(error)
        const fresh = named.filter(id => declared.has(id) && !dropped.has(id))
        if (fresh.length > 0 && repairs < MAX_REPAIR_ATTEMPTS) {
          for (const id of fresh) dropped.add(id)
          repairs += 1
          this.fireRepair({ toolCallIds: fresh, message: messageOf(error), model: options.model })
          // 自愈重试不消耗故障转移预算：attempt-- 与循环自增相抵，apiKey 不变。
          attempt -= 1
          continue
        }
        if (yielded || !mayRetry) throw error
        // ① 还有没试过的账号：换号重试，并记一次失败（冷却 / 计数都该知道）。
        if (attempt < failoverAttempts - 1 && isFailoverError(error)) {
          this.fireKeyFailure(apiKey, messageOf(error))
          const next = await this.config.resolveApiKey()
          if (next !== apiKey) {
            apiKey = next
            continue
          }
        }
        // ② 没有别的号可换（或换号解决不了）：同一个账号再试。
        //    这里**不**记失败——单账号部署把它打进冷却只会让后续请求也连着失败。
        if (isSameAccountRetryable(error)) {
          if (options.signal?.aborted === true) throw error
          await delay(SAME_ACCOUNT_RETRY_DELAY_MS * (attempt + 1), options.signal)
          continue
        }
        throw error
      }
    }
  }

  /** One guarded upstream exchange: idle watchdog + request + event parse. */
  private async * open(
    options: GenerateOptions,
    connection: CommandCodeGoConnectionOptions,
    apiKey: string,
    dropToolCallIds?: ReadonlySet<string>,
  ): AsyncIterable<StreamChunk> {
    const consumer = new AbortController()
    const upstream = options.signal === undefined
      ? consumer.signal
      : AbortSignal.any([options.signal, consumer.signal])
    using watchdog = idleWatchdog(upstream, DEFAULT_STREAM_IDLE_TIMEOUT_MS, STREAM_IDLE_TIMEOUT_CODE)
    const repair: RequestRepair | undefined = dropToolCallIds === undefined || dropToolCallIds.size === 0
      ? undefined
      : { dropToolCallIds }
    const iterator = this.request(
      options,
      watchdog.signal,
      connection,
      apiKey,
      repair,
    )[Symbol.asyncIterator]()
    let exhausted = false
    try {
      while (true) {
        const result = await watchdog.next(iterator)
        if (result.done) {
          exhausted = true
          return
        }
        yield result.value
      }
    } catch (error: unknown) {
      if (timeoutOf(watchdog.signal, STREAM_IDLE_TIMEOUT_CODE) !== undefined) {
        throw new LlmError(
          `Command Code stream idle timeout after ${DEFAULT_STREAM_IDLE_TIMEOUT_MS}ms`,
          'TIMEOUT',
          { cause: error },
        )
      }
      if (options.signal?.aborted) {
        throw new LlmError('Command Code request aborted by caller', 'ABORTED', { cause: error })
      }
      if (error instanceof LlmError) throw error
      throw new LlmError('Command Code /alpha/generate stream failed', 'TRANSPORT', { cause: error })
    } finally {
      consumer.abort('Command Code stream consumer stopped')
      if (!exhausted && iterator.return !== undefined) {
        try {
          await iterator.return()
        } catch (_abortedTransportTeardown) {
          // The consumer controller already owns termination; a return-time abort cannot add a second outcome.
        }
      }
    }
  }

  private fireKeyFailure(apiKey: string, message: string): void {
    void Promise.resolve(this.config.onKeyFailure?.(apiKey, message)).catch(() => {})
  }

  private fireRepair(info: CommandCodeGoRepairInfo): void {
    try {
      this.config.onRepair?.(info)
    } catch (_repairObserverFailure) {
      // 观测回调不影响重试本身。
    }
  }

  private fireTruncated(info: CommandCodeGoTruncatedInfo): void {
    try {
      this.config.onTruncated?.(info)
    } catch (_truncationObserverFailure) {
      // 观测回调不影响已经交付的部分内容。
    }
  }

  /** 上报一次请求的用量（缓存读写一并带上），供宿主做缓存展示。 */
  private fireUsage(usage: CcUsageSummary, options: GenerateOptions): void {
    const sessionId = options.sessionId === undefined ? undefined : String(options.sessionId)
    try {
      this.config.onRequestUsage?.({
        ...usage,
        model: options.model,
        ...sessionId === undefined || sessionId.length === 0 ? {} : { sessionId },
        at: Date.now(),
      })
    } catch (_usageObserverFailure) {
      // 观测回调不影响流本身。
    }
  }

  private async * request(
    options: GenerateOptions,
    signal: AbortSignal,
    connection: CommandCodeGoConnectionOptions,
    apiKey: string,
    repair?: RequestRepair,
  ): AsyncIterable<StreamChunk> {
    const body = await buildRequest(options, this.config.resolveImage, repair)
    const payload = JSON.stringify(body)
    const headers: Record<string, string> = {
      'content-type': 'application/json',
      // 请求指纹对齐官方 cmd CLI（v1.31.0 实测还原）：
      // UA 是 commandcode/<版本>，配合 x-command-code-version / x-cli-environment /
      // x-taste-learning / x-session-id / x-project-slug，反代流量与 CLI 本体不可区分。
      // x-session-id 用官方的 `sess_<16 hex>` 形状，并按 harness 会话身份派生（见 cliSessionIdFor）。
      'user-agent': `commandcode/${CC_VERSION}`,
      'x-command-code-version': CC_VERSION,
      'x-cli-environment': 'production',
      'x-taste-learning': 'false',
      'x-session-id': buildCliSessionId(options.sessionId === undefined ? undefined : String(options.sessionId)),
      'x-project-slug': buildProjectSlug(),
      'authorization': `Bearer ${apiKey}`,
      ...attributionHeaders(),
    }

    let response: Response
    try {
      response = await fetch(`${connection.baseURL}/alpha/generate`, {
        method: 'POST',
        headers,
        body: payload,
        signal,
      })
    } catch (error: unknown) {
      if (signal.aborted) throw error
      throw new LlmError(
        `Command Code request to ${connection.baseURL} failed`,
        'TRANSPORT',
        { cause: error },
      )
    }

    if (!response.ok) {
      const raw = await response.text().catch(() => '')
      const message = gatewayErrorMessage(raw) ?? `Command Code API error (HTTP ${response.status})`
      throw new LlmError(
        `${message} [model=${options.model}]`,
        httpErrorCode(response.status, raw),
        { status: response.status },
      )
    }
    // 网关已接受该 key：清掉账号上的失败记账。
    void Promise.resolve(this.config.onKeySuccess?.(apiKey)).catch(() => {})
    if (!response.body) {
      throw new LlmError('Command Code returned no response body', 'EMPTY_RESPONSE')
    }

    const state: CcStreamState = { blockIndex: 0 }
    let eventCount = 0
    let sawError = false
    // 整轮是否产出过可用内容（正文或工具调用）：终态到达时用它挡住「空回合」
    // ——HTTP 200、流正常以 finish 结束，但没有任何可见输出。宿主会当成功收下，
    // `dsh-llm-retry` 也就没有介入的机会（它只对失败码重试）；用户看到的是
    // 「模型什么都没说，这一轮就结束了」（issue #9）。
    let hasVisibleOutput = false
    for await (const event of parseEventStream(response.body)) {
      eventCount += 1
      // 网关的 error / abort 是流的真实终止原因。此前它们被忽略，于是流一结束就
      // 报「stream ended without finish-step」，把真正的错误（例如
      // "Tool result is missing for tool call …"）盖掉了。
      if (event.type === 'error') {
        sawError = true
        const message = streamErrorText(event) ?? 'unknown gateway error'
        throw new LlmError(
          `Command Code gateway error: ${message} [model=${options.model}]`,
          streamErrorCode(event, message),
        )
      }
      if (event.type === 'abort') {
        sawError = true
        throw new LlmError('Command Code gateway aborted the stream', 'ABORTED')
      }
      // Each distinct content stream (text / reasoning / tool-call) opens its
      // own block index in arrival order.
      if (event.type === 'text-start' || event.type === 'reasoning-start' || event.type === 'tool-call') {
        state.blockIndex += 1
      }
      if (gatewayEventHasVisibleOutput(event)) hasVisibleOutput = true
      // 用量在事件转 chunk 之前先取一份给宿主（缓存读写要能显示出来，issue #6）。
      if (event.type === 'finish-step' || event.type === 'finish') {
        const usage = usageSummary(event)
        if (usage !== undefined) this.fireUsage(usage, options)
      }
      const chunks = eventToChunks(event, state)
      // `state.finished` 只有 eventToChunks 才会置位，所以判定必须排在它后面；
      // 判定失败时这几个 chunk（usage/finish）一并丢掉——这一轮本来就不算成功。
      if (state.finished === true && !hasVisibleOutput) {
        throw new LlmError(
          `Command Code completed without visible output (${eventCount} event(s), model=${options.model})`,
          'EMPTY_RESPONSE',
        )
      }
      yield* chunks
      // finish-step 或 finish 任一到达都表示本轮已正常结束。
      if (state.finished === true) return
    }
    // Stream ended with no terminal marker at all. Two very different cases:
    //
    // 1. 已经交付了可见内容（正文或工具调用）——连接被对端掐断（实测：静默
    //    11–16 秒后 EOF）。以前这里整轮报 STREAM_CLOSED，用户已经看到的内容
    //    连同这一轮全部作废；而 STREAM_CLOSED 又不在宿主默认可重试集合里，
    //    连自动重试都没有。现在按「拿到多少算多少」收束：补一个 stop 终态，
    //    宿主当作正常一轮继续走（有工具调用的下一步照常执行），并留一条 warn
    //    日志说明它是截断的，不让它假装成一次干净的回答。
    // 2. 只有 reasoning、没有任何可用输出——这一轮交付不了东西，照旧失败；
    //    STREAM_CLOSED 已加入本供应商的可重试码（见 providerRetryPolicy），
    //    宿主会带退避重试，而不是直接判死。
    if (hasVisibleOutput) {
      this.fireTruncated({
        model: options.model,
        events: eventCount,
        ...options.sessionId === undefined ? {} : { sessionId: String(options.sessionId) },
      })
      yield { type: 'finish', reason: { kind: 'stop' } }
      return
    }
    throw new LlmError(
      sawError
        ? 'Command Code stream ended right after an error event'
        : `Command Code stream ended without finish-step or finish (${eventCount} event(s) received)`,
      'STREAM_CLOSED',
    )
  }
}

function messageOf(error: unknown): string {
  return error instanceof Error ? error.message : String(error)
}

/** 本轮请求里 assistant 声明过的工具调用 id（自愈只针对这些 id）。 */
function declaredToolCallIds(messages: readonly Message[]): Set<string> {
  const ids = new Set<string>()
  const walk = (blocks: readonly ContentBlock[]): void => {
    for (const block of blocks) {
      if (block.type === 'tool-call') ids.add(block.id)
      else if (block.type === 'tool-result') walk(block.content)
    }
  }
  for (const message of messages) walk(message.content)
  return ids
}

/**
 * 网关在请求形状校验失败时会点名「哪个 tool-call 缺结果」，例如
 * `Tool result is missing for tool call call_01.`。这里把点名的 id 抠出来，
 * 供自愈重试把它们两侧一起丢掉（见 `stream()`）。
 *
 * 两种排版都要认，且都不许把句末标点带进 id：
 *
 * - 单数：`Tool result is missing for tool call call_x.`
 * - 复数：`Tool results are missing for tool calls call_a, call_b.`
 *
 * 旧实现只认单数、且用了 `[A-Za-z0-9_.:@-]+` 这个**包含 `.` 的字符类**，
 * 于是 id 被读成 `call_x.`（带句点），与请求里真实的 `call_x` 对不上，
 * `declared.has(id)` 恒为 false —— 自愈一次都没真的触发过（2026-12-06 现场）。
 */
const MISSING_TOOL_RESULT_PATTERN =
  /tool results? (?:is|are) missing for (?:the )?tool calls?[:\s]+([^\n]*)/gi

/** 一个工具调用 id 的合法字符集（网关的 id 里可能出现 `.` `:` `@` `-`）。 */
const TOOL_CALL_ID_PATTERN = /^[A-Za-z0-9][A-Za-z0-9_.:@-]*$/

function missingToolCallIds(error: unknown): string[] {
  const message = messageOf(error)
  if (!/tool results? (?:is|are) missing/i.test(message)) return []
  const ids: string[] = []
  for (const match of message.matchAll(MISSING_TOOL_RESULT_PATTERN)) {
    // 尾部形如 `call_a, call_b. [model=…]`：按分隔符切开，逐段去掉句末标点。
    // 句点只在**结尾**剥离，`call_a.b` 这种 id 内部的点保留。
    for (const raw of (match[1] ?? '').split(/[,;\s]+/)) {
      const id = raw.replace(/[.,;:!?]+$/u, '').replace(/^[^\w]+/u, '')
      if (id.length === 0 || !TOOL_CALL_ID_PATTERN.test(id)) continue
      if (!ids.includes(id)) ids.push(id)
    }
  }
  return ids
}

/** Map a gateway HTTP status / error body to a stable harness LlmError code. */
function httpErrorCode(status: number, body: string): LlmFailureCode {
  if (status === 401 || status === 403) {
    // MODEL_NOT_IN_PLAN is a plan/permission failure, not a credential one:
    // the key is fine, the selected model is above the Go tier. dsh 0.2.2-rc.5
    // removed the free-form `PERMISSION` code; MODEL_UNSUPPORTED is the closest
    // built-in non-retryable code and stays outside FAILOVER_CODES.
    if (body.includes('MODEL_NOT_IN_PLAN')) return 'MODEL_UNSUPPORTED'
    return 'AUTH'
  }
  if (status === 429) return 'RATE_LIMIT'
  if (status === 400) {
    if (isContextWindowExceededError(body)) return CONTEXT_WINDOW_EXCEEDED_CODE
    return 'INVALID_REQUEST'
  }
  if (status >= 500) return 'SERVER'
  return `HTTP_${status}`
}
