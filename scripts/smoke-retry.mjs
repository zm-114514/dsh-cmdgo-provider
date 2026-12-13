/**
 * 瞬时断连的请求内重试（0.9.9）。
 *
 * 现场（2026-12-07）：`STREAM_CLOSED ... (1 event(s) received)` —— 网关只发出
 * 一个 `start` 就把连接关了；同一段时间里还有大量 `TRANSPORT`（fetch 直接失败）
 * 和 300s 的空闲超时。账号池只有一个号，而旧实现的 `attempts` 恒等于账号数，
 * 于是适配器**一次都不重试**，全靠宿主的步骤级重试兜底（每轮都要可见地失败一次）。
 *
 * 这里钉住：
 *   [1] 单账号：断流（1 个事件）→ 同账号自动重试 → 第二次成功，调用方无感；
 *   [2] 单账号：重试用尽才抛错，且抛的是原始码；
 *   [3] 同账号重试**不**记账号失败（否则唯一账号会被打进冷却）；
 *   [4] 已经流出内容后断流 → 不重试（不重放半截回答）；
 *   [5] 池化时仍然优先换号（换号才记失败）；
 *   [6] 空闲超时从 300s 收到 90s。
 *
 * 用法：node scripts/smoke-retry.mjs
 */

import { CommandCodeGoAdapter, DEFAULT_STREAM_IDLE_TIMEOUT_MS } from '../lib/adapter.js'

const failures = []
const check = (label, ok, extra) => {
  if (ok) console.log('  ok  ' + label)
  else { failures.push(label); console.log('  FAIL ' + label + (extra === undefined ? '' : ' → ' + extra)) }
}

const encoder = new TextEncoder()
const ndjson = (lines) => ({
  ok: true,
  status: 200,
  body: new ReadableStream({
    start(controller) {
      for (const line of lines) controller.enqueue(encoder.encode(line + '\n'))
      controller.close()
    },
  }),
  text: async () => '',
})

/** 复刻「1 个事件就 EOF」：只有 start，没有任何终态。 */
const diedAtStart = () => ndjson(['{"type":"start"}'])
/** 正常一轮。 */
const okTurn = () => ndjson([
  '{"type":"start"}',
  '{"type":"start-step"}',
  '{"type":"text-start"}',
  '{"type":"text-delta","text":"ok"}',
  '{"type":"text-end"}',
  '{"type":"finish-step","finishReason":"stop"}',
  '{"type":"finish","finishReason":"stop"}',
])

const connection = {
  apiKeyEnv: 'COMMANDCODE_API_KEY',
  baseURL: 'https://api.commandcode.ai',
  maxTokens: 64000,
  defaultContextWindow: 1000000,
  models: [],
  retryPolicy: {},
}

const makeAdapter = (hooks = {}, keys) => {
  let i = 0
  return new CommandCodeGoAdapter({
    options: () => connection,
    resolveApiKey: async () => {
      const pool = keys ?? ['sk-test']
      return pool[Math.min(i++, pool.length - 1)]
    },
    poolSize: () => (keys === undefined ? 1 : keys.length),
    onRepair: () => {},
    onRequestUsage: () => {},
    ...hooks,
  })
}

const realFetch = globalThis.fetch
let requests = 0
let queue = []
globalThis.fetch = async () => {
  requests += 1
  const next = queue.shift()
  if (next === undefined) throw new Error('unexpected extra request')
  if (next instanceof Error) throw next
  return next
}

const options = {
  provider: 'commandcode',
  model: 'deepseek-v4.1-flash',
  messages: [{ role: 'user', content: [{ type: 'text', text: 'hi' }] }],
  tools: [],
  sessionId: 'sess_retry_test',
}

const collect = async (adapter) => {
  const chunks = []
  let error
  try {
    for await (const chunk of adapter.stream(options)) chunks.push(chunk)
  } catch (caught) {
    error = caught
  }
  return { chunks, error }
}

/* ---------- [1] 单账号：断流一次后自动重试并成功 ---------- */
console.log('[1] 单账号：1 个事件就 EOF → 同账号自动重试')
requests = 0
queue = [diedAtStart(), okTurn()]
const healed = await collect(makeAdapter())
check('适配器自己重发了请求', requests === 2, 'requests=' + requests)
check('调用方拿到的是成功结果（无错误）', healed.error === undefined, String(healed.error))
check('正文正常产出', healed.chunks.some((c) => c.type === 'text-delta' && c.text === 'ok'))
check('终态是正常 finish', healed.chunks.some((c) => c.type === 'finish' && c.reason?.kind === 'stop'))

/* ---------- [2] 重试用尽才抛错 ---------- */
console.log('[2] 连续断流：内部重试用尽后抛原始错误')
requests = 0
queue = [diedAtStart(), diedAtStart(), diedAtStart(), diedAtStart(), diedAtStart(), diedAtStart()]
const exhausted = await collect(makeAdapter())
check('单账号共尝试 3 次（1 次原有 + 2 次同账号重试）', requests === 3, 'requests=' + requests)
check('最终抛错', exhausted.error !== undefined)
check('抛的是 STREAM_CLOSED（不被改写成别的码）', exhausted.error?.failure?.code === 'STREAM_CLOSED',
  JSON.stringify(exhausted.error?.failure))

/* ---------- [3] 同账号重试不记账号失败 ---------- */
console.log('[3] 同账号重试不把唯一账号打进冷却')
requests = 0
queue = [diedAtStart(), okTurn()]
const failuresSeen = []
await collect(makeAdapter({ onKeyFailure: (key, message) => failuresSeen.push({ key, message }) }))
check('没有上报账号失败', failuresSeen.length === 0, JSON.stringify(failuresSeen))

/* ---------- [4] 已流出内容后断流：不重试 ---------- */
console.log('[4] 已经流出内容后断流：不重放')
requests = 0
queue = [ndjson([
  '{"type":"text-start"}',
  '{"type":"text-delta","text":"半截"}',
  // 没有终态
])]
const partial = await collect(makeAdapter())
check('只发了一次请求', requests === 1, 'requests=' + requests)
check('不抛错（按部分内容收束）', partial.error === undefined, String(partial.error))
check('半截正文保留', partial.chunks.some((c) => c.type === 'text-delta' && c.text === '半截'))

/* ---------- [5] 池化时优先换号，并且换号才记失败 ---------- */
console.log('[5] 两个账号：传输层失败时换到另一个号并记失败')
requests = 0
// fetch 直接抛错 = TRANSPORT，属于「换号可能有用」的那一类。
queue = [new Error('socket hang up'), okTurn()]
const failedKeys = []
let picked = 0
const keys = ['sk-A', 'sk-B']
const pooled = new CommandCodeGoAdapter({
  options: () => connection,
  // 复刻池的 round-robin：每次解析取下一个账号。
  resolveApiKey: async () => keys[picked++ % 2],
  poolSize: () => 2,
  onRepair: () => {},
  onRequestUsage: () => {},
  onKeyFailure: (key) => failedKeys.push(key),
})
const pooledResult = await collect(pooled)
check('换号后成功', pooledResult.error === undefined, String(pooledResult.error))
check('确实换了号（解析了两次 key）', picked === 2, 'resolveApiKey 调用 ' + picked + ' 次')
check('换号前记了一次账号失败', failedKeys.length === 1 && failedKeys[0] === 'sk-A', JSON.stringify(failedKeys))

console.log('[5b] 断流属于连接层问题：不换号，同账号重试')
requests = 0
queue = [diedAtStart(), okTurn()]
let pickedSameAccount = 0
const noSwitch = new CommandCodeGoAdapter({
  options: () => connection,
  resolveApiKey: async () => { pickedSameAccount += 1; return 'sk-A' },
  poolSize: () => 2,
  onRepair: () => {},
  onRequestUsage: () => {},
})
const noSwitchResult = await collect(noSwitch)
check('断流后重试成功', noSwitchResult.error === undefined, String(noSwitchResult.error))
check('没有切到第二个账号', pickedSameAccount === 1, 'resolveApiKey 调用 ' + pickedSameAccount + ' 次')

/* ---------- [6] 空闲超时收紧 ---------- */
console.log('[6] 空闲超时')
check('从 300s 收到 90s', DEFAULT_STREAM_IDLE_TIMEOUT_MS === 90_000, String(DEFAULT_STREAM_IDLE_TIMEOUT_MS))

globalThis.fetch = realFetch

if (failures.length > 0) {
  console.error('\n重试测试失败 ' + failures.length + ' 项：\n - ' + failures.join('\n - '))
  process.exit(1)
}
console.log('\n重试测试全部通过。')
