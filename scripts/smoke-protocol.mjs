/**
 * 协议层的本地单元测试（直接跑编译产物 lib/protocol.js + lib/adapter.js，无宿主依赖）。
 *
 * 这里钉的是 issue #5 / #6 的两条不变量：
 *
 * [A] 工具调用双射（issue #5 —— 网关判「Tool result is missing」把会话卡死）：
 *     1. 孤儿调用（有 tool-call 没结果）→ 丢掉；
 *     2. 孤儿结果（有结果没调用）→ 也丢掉（反向孤儿同样破坏形状）；
 *     3. 同 id 重复 → 两侧各只发一次；
 *     4. 自愈点名（repair.dropToolCallIds）→ 两侧一起丢；
 *     5. 被丢掉的结果里嵌的图片不许单独发出去。
 *
 * [B] 流事件 → chunk：
 *     6. 缺 id 的 tool-call 按块下标合成唯一 id；
 *     7. 同一个调用的重复投递（id + 载荷相同）→ 丢掉，不让工具被执行两次；
 *     8. 同 id 但载荷不同 → 加后缀区分，保住这次真实调用；
 *     9. usage 的缓存读 / 写如实透传（缺失时省略，不编 0）。
 *
 * [C] x-session-id（issue #6）：
 *    10. 官方形状 `sess_<16 位小写十六进制>`；
 *    11. 同一会话稳定（续写 / 重试复用同一个 id），不同会话不同；
 *    12. 没有会话身份时退回进程级常量（CLI 语义），且同样是官方形状。
 *
 * 用法：node scripts/smoke-protocol.mjs
 */

import { buildRequest, eventToChunks, usageSummary } from '../lib/protocol.js'
import { cliSessionIdFor } from '../lib/adapter.js'

const failures = []
const check = (label, ok, extra) => {
  if (ok) console.log('  ok  ' + label)
  else { failures.push(label); console.log('  FAIL ' + label + (extra === undefined ? '' : ' → ' + extra)) }
}

const call = (id) => ({ type: 'tool-call', id, name: 'read_image', arguments: '{"path":"a.png"}' })
const result = (id, text = 'ok') => ({ type: 'tool-result', toolCallId: id, toolName: 'unknown', isError: false, content: [{ type: 'text', text }] })
const image = (attachmentId) => ({ type: 'image', attachment: { attachmentId, mediaType: 'image/png', bytes: 10, width: 2, height: 2 } })

const request = (messages, resolveImage, repair) => buildRequest(
  { provider: 'commandcode', model: 'deepseek-v4.1-flash', messages },
  resolveImage,
  repair,
)

/** 请求里的 assistant / tool 两侧 id。 */
function pairingOf(body) {
  const calls = []
  const results = []
  for (const message of body.params.messages) {
    if (message.role === 'assistant') {
      for (const part of message.content) if (part.type === 'tool-call') calls.push(part.toolCallId)
    } else if (message.role === 'tool') {
      for (const part of message.content) results.push(part.toolCallId)
    }
  }
  return { calls, results }
}

const rounds = (list) => list.join(',')

/* Current DSH uses standalone tool messages rather than nested result blocks. */
console.log('[A0] 独立工具消息兼容')
const standalone = (id, text = 'ok', isError = false) => ({
  role: 'tool', toolCallId: id, isError, content: [{ type: 'text', text }],
})
const nativeHistory = [
  { role: 'assistant', content: [{ type: 'text', text: '读取下一行。' }, call('native')] },
  standalone('native', 'line 19'),
]
const snapshot = JSON.stringify(nativeHistory)
const native = await request(nativeHistory)
const legacy = await request([nativeHistory[0], { role: 'user', content: [result('native', 'line 19')] }])
check('独立结果和旧嵌套结果序列化一致', JSON.stringify(native.params) === JSON.stringify(legacy.params))
check('说明之后的历史调用保留', native.params.messages[0].content.some(part => part.type === 'tool-call'))
check('结果保持 tool 身份而非普通 user 文本', native.params.messages[1].role === 'tool' && native.params.messages[1].content[0].output.value === 'line 19')
check('不修改调用方历史', JSON.stringify(nativeHistory) === snapshot)
const failedNative = await request([nativeHistory[0], standalone('native', 'denied', true)])
check('独立工具错误保留 error-text', failedNative.params.messages[1].content[0].output.type === 'error-text')
const duplicatesNative = await request([...nativeHistory, { role: 'user', content: [result('native')] }])
check('两种格式混合时结果只发一次', pairingOf(duplicatesNative).results.length === 1)
const removedNative = await request(nativeHistory, undefined, { dropToolCallIds: new Set(['native']) })
check('修复过滤仍删除独立消息两侧', pairingOf(removedNative).calls.length === 0 && pairingOf(removedNative).results.length === 0)
let imageResolutions = 0
const nativeImage = { role: 'tool', toolCallId: 'native', content: [image('native-image')] }
const resolveNativeImage = async () => { imageResolutions++; return 'data:image/png;base64,AAAA' }
const imageBody = await request([nativeHistory[0], nativeImage], resolveNativeImage)
check('独立结果里的图片仍发送', imageResolutions === 1 && JSON.stringify(imageBody.params.messages).includes('data:image/png;base64,AAAA'))
imageResolutions = 0
const orphanNative = await request([nativeImage], resolveNativeImage)
check('孤儿独立结果及其图片不泄漏', pairingOf(orphanNative).results.length === 0 && imageResolutions === 0)

const multiNative = await request([
  { role: 'assistant', content: [call('first')] }, standalone('first', 'first result'),
  { role: 'assistant', content: [{ type: 'text', text: '继续读取。' }, call('second')] }, standalone('second', 'second result'),
])
check('连续步骤的历史调用和结果完整配对', rounds(pairingOf(multiNative).calls) === 'first,second' && rounds(pairingOf(multiNative).results) === 'first,second')

/* ---------- [A] 工具调用双射 ---------- */
console.log('[A] 工具调用双射（issue #5）')

const both = await request([
  { role: 'assistant', content: [call('call_01'), call('call_02')] },
  { role: 'user', content: [result('call_01'), result('call_02')] },
])
let p = pairingOf(both)
check('两个调用 + 两个结果都在', rounds(p.calls) === 'call_01,call_02' && rounds(p.results) === 'call_01,call_02', rounds(p.calls) + ' / ' + rounds(p.results))

const orphanCall = await request([
  { role: 'assistant', content: [call('call_01'), call('call_02')] },
  { role: 'user', content: [result('call_01')] },
])
p = pairingOf(orphanCall)
check('孤儿调用（call_02 无结果）被丢掉', rounds(p.calls) === 'call_01', rounds(p.calls))

const orphanResult = await request([
  { role: 'assistant', content: [call('call_01')] },
  { role: 'user', content: [result('call_01'), result('call_09')] },
])
p = pairingOf(orphanResult)
check('孤儿结果（call_09 无调用）被丢掉', rounds(p.results) === 'call_01', rounds(p.results))

const duplicated = await request([
  { role: 'assistant', content: [call('call_01'), call('call_01')] },
  { role: 'user', content: [result('call_01'), result('call_01')] },
])
p = pairingOf(duplicated)
check('同 id 重复调用只发一次', rounds(p.calls) === 'call_01', rounds(p.calls))
check('同 id 重复结果只发一次', rounds(p.results) === 'call_01', rounds(p.results))

const repaired = await request([
  { role: 'assistant', content: [call('call_01'), call('call_02')] },
  { role: 'user', content: [result('call_01'), result('call_02')] },
], undefined, { dropToolCallIds: new Set(['call_01']) })
p = pairingOf(repaired)
check('自愈点名 call_01：调用侧丢掉', rounds(p.calls) === 'call_02', rounds(p.calls))
check('自愈点名 call_01：结果侧同步丢掉', rounds(p.results) === 'call_02', rounds(p.results))

let resolvedImages = 0
const droppedImages = await request([
  { role: 'assistant', content: [call('call_01')] },
  { role: 'user', content: [{ ...result('call_09', ''), content: [image('att-dropped')] }] },
], async () => { resolvedImages += 1; return 'data:image/png;base64,AA==' })
const imageParts = droppedImages.params.messages.flatMap((m) => Array.isArray(m.content) ? m.content : []).filter((part) => part.type === 'image')
check('被丢掉的结果里的图片不单独发出', imageParts.length === 0 && resolvedImages === 0, 'images=' + imageParts.length + ' resolved=' + resolvedImages)

/* ---------- [A2] 工具结果必须连续（2026-12-06 的 INVALID_REQUEST 现场） ---------- */
console.log('[A2] 一步里有图片结果 + 另一个结果时，结果段不许被 user 消息打断')

// 现场：step 32 同时发出 read_image（结果含图）和 bash（结果纯文本）。
// 旧实现每条结果都单独成一条 tool 消息、图片紧跟一条 user 消息，线缆上变成
//   tool(call_img) → user(image) → tool(call_bash)
// 网关于是判后一条 tool 没有配对：`Tool result is missing for tool call call_bash.`
const mixedImageStep = await request([
  { role: 'assistant', content: [call('call_img'), call('call_bash')] },
  { role: 'tool', toolCallId: 'call_img', content: [image('att-1')] },
  { role: 'tool', toolCallId: 'call_bash', content: [{ type: 'text', text: 'hi' }] },
], async () => 'data:image/png;base64,AA==')

const wire = mixedImageStep.params.messages
const roles = wire.map((m) => m.role)
// 一段工具结果 = 连续的一段 tool 消息；其内部不许夹 user。
const betweenTools = (() => {
  const first = roles.indexOf('tool')
  if (first === -1) return Infinity
  let last = first
  for (let i = first; i < roles.length; i++) if (roles[i] === 'tool') last = i
  return roles.slice(first, last).filter((r) => r !== 'tool').length
})()
check('工具结果之间没有夹任何 user 消息', betweenTools === 0, roles.join(' → '))
const toolCalls = wire.filter((m) => m.role === 'tool').flatMap((m) => m.content.map((part) => part.toolCallId))
check('两条结果都发出且都在 tool 消息里', rounds(toolCalls) === 'call_img,call_bash', rounds(toolCalls))
const allParts = wire.flatMap((m) => Array.isArray(m.content) ? m.content : [])
check('图片仍然送达（只是移到结果段之后）', allParts.some((part) => part.type === 'image' && part.image.startsWith('data:image/png')))
check('图片排在整段工具结果之后', roles.lastIndexOf('tool') < roles.lastIndexOf('user'), roles.join(' → '))

// 同一个 id 的两条独立工具消息（宿主一步一个 tool 消息）也要合进同一条 tool 消息。
const splitToolMessages = await request([
  { role: 'assistant', content: [call('call_a'), call('call_b')] },
  { role: 'tool', toolCallId: 'call_a', content: [{ type: 'text', text: 'a' }] },
  { role: 'tool', toolCallId: 'call_b', content: [{ type: 'text', text: 'b' }] },
])
const toolMessages = splitToolMessages.params.messages.filter((m) => m.role === 'tool')
check('连续两条工具消息合并成一条 tool 消息', toolMessages.length === 1, 'tool messages=' + toolMessages.length)
check('合并后两条结果都在', toolMessages.flatMap((m) => m.content.map((p) => p.toolCallId)).join(',') === 'call_a,call_b')

// 纯闲聊（无工具结果）仍是一条普通 user 消息，不被并进上一段。
const trailingChat = await request([
  { role: 'assistant', content: [call('call_a')] },
  { role: 'tool', toolCallId: 'call_a', content: [{ type: 'text', text: 'a' }] },
  { role: 'user', content: [{ type: 'text', text: '下一个问题' }] },
])
const trailing = trailingChat.params.messages
check('结果段之后的真人消息仍是独立 user 消息', trailing.at(-1).role === 'user' && trailing.at(-1).content === '下一个问题', JSON.stringify(trailing.at(-1)))
check('结果段本身没被并进那条 user 消息', trailing.filter((m) => m.role === 'tool').length === 1)

/* ---------- [B] 流事件 → chunk ---------- */
console.log('[B] 流事件 → chunk')

const state = () => ({ blockIndex: 0 })
const push = (st, event) => {
  if (event.type === 'tool-call') st.blockIndex += 1
  return eventToChunks(event, st)
}

let st = state()
const first = push(st, { type: 'tool-call', toolCallId: 'call_01', toolName: 'read_image', input: { path: 'a.png' } })
const repeat = push(st, { type: 'tool-call', toolCallId: 'call_01', toolName: 'read_image', input: { path: 'a.png' } })
check('首个调用发出', first.length === 1 && first[0].id === 'call_01')
check('完全相同的重复投递被丢掉（不执行两次工具）', repeat.length === 0)

st = state()
const differing = push(st, { type: 'tool-call', toolCallId: 'call_01', toolName: 'read_image', input: { path: 'a.png' } })
const second = push(st, { type: 'tool-call', toolCallId: 'call_01', toolName: 'read_image', input: { path: 'b.png' } })
check('同 id 不同载荷 → 加后缀区分', differing[0].id === 'call_01' && second[0].id === 'call_01-2', differing[0].id + ' / ' + second[0].id)

st = state()
const anonymous = push(st, { type: 'tool-call', toolName: 'read_image', input: {} })
check('缺 id → 按块下标合成唯一 id', anonymous[0].id === 'call-1', String(anonymous[0].id))

const withCache = usageSummary({ type: 'finish-step', usage: { inputTokens: 100, outputTokens: 20, inputTokenDetails: { noCacheTokens: 40, cacheReadTokens: 60, cacheWriteTokens: 5 }, outputTokenDetails: { textTokens: 18, reasoningTokens: 2 } } })
check('usage 缓存读透传', withCache.cacheReadTokens === 60, String(withCache.cacheReadTokens))
check('usage 缓存写透传', withCache.cacheWriteTokens === 5, String(withCache.cacheWriteTokens))
check('usage 输入只算未命中部分', withCache.inputTokens === 40, String(withCache.inputTokens))
check('usage 推理 token 透传', withCache.reasoningTokens === 2, String(withCache.reasoningTokens))

const withoutCache = usageSummary({ type: 'finish', usage: { inputTokens: 7, outputTokens: 3 } })
check('网关没报缓存字段时不编 0', withoutCache.cacheReadTokens === undefined && withoutCache.cacheWriteTokens === undefined)

const usageChunks = eventToChunks({ type: 'finish', usage: { inputTokens: 100, outputTokens: 20, inputTokenDetails: { noCacheTokens: 40, cacheReadTokens: 60 } } }, state())
const usageChunk = usageChunks.find((chunk) => chunk.type === 'usage')
check('finish 事件仍产出 usage chunk', usageChunk !== undefined && usageChunk.usage.cacheReadTokens === 60)

/* ---------- [C] x-session-id ---------- */
console.log('[C] x-session-id（issue #6）')

const shape = /^sess_[0-9a-f]{16}$/
const cliShape = /^sess_[0-9a-f]{16}$/
const a = cliSessionIdFor('sess_abc123')
const b = cliSessionIdFor('sess_abc123')
const c = cliSessionIdFor('sess_other')
check('官方形状 sess_<16 hex>', shape.test(a), a)
check('同一会话稳定（续写/重试复用）', a === b)
check('不同会话不同 id', a !== c)
const fallback = cliSessionIdFor(undefined)
check('没有会话身份时退回进程级常量', cliShape.test(fallback) && fallback === cliSessionIdFor(''), fallback)
check('不再出现旧的 cli-<时间戳> 形状', !a.startsWith('cli-') && !fallback.startsWith('cli-'))

if (failures.length > 0) {
  console.error('\n协议测试失败 ' + failures.length + ' 项：\n - ' + failures.join('\n - '))
  process.exit(1)
}
console.log('\n协议测试全部通过。')
