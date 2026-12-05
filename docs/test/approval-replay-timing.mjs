/**
 * 「重放前等协调者首条消息」的探针（进程内、零依赖、不加载 DSH）。
 *
 * ── 它守的是什么 ─────────────────────────────────────────────────────────────
 *
 * 症状 1：relay 重放路径下，审批卡在协调者的分析/建议**之前**弹出。根因是重放绑在
 * `turn/start` 上（`waitForParentTurn` 一醒来就 `approval.request()`），而协调者的
 * 分析文本是同一个回合里随后才生成的；宿主把卡（pendingInteraction 投影）与消息流
 * 分双通道渲染，卡必然先注册。
 *
 * 修法：重放在「根会话本次 turn/start 之后的首条 assistant/message 事件」之后再出卡，
 * 无消息时宽限兜底；只改重放路径，首次转呈（turnOpen=true）不变。
 *
 * 沿用 `approval-replay-queue.mjs` 的可派发 fakeCtx 模式，直接调监听器、不碰生产导出面。
 *
 * @module dsh-multitask/docs/test/approval-replay-timing
 */
import { apply } from '../../presets/multitask/approval-gate.mjs'

const results = []

async function testAsync(name, fn) {
  try {
    await fn()
    results.push({ name, ok: true })
    console.log(`  PASS  ${name}`)
  } catch (error) {
    results.push({ name, ok: false, message: error.message })
    console.log(`  FAIL  ${name}\n        ${error.message}`)
  }
}

function assert(condition, message) {
  if (!condition) throw new Error(message)
}

function delay(ms) {
  return new Promise((resolve) => { setTimeout(resolve, ms) })
}

const OPEN_TURN_HINT = 'outside an open turn'

// ── 替身（与 approval-replay-queue.mjs 同款） ─────────────────────────────────

function fakeCtx(services) {
  const logs = { info: [], warn: [] }
  const handlers = []
  const ctx = {
    on(event, handler, onOptions) {
      const entry = { event, handler, opts: onOptions }
      handlers.push(entry)
      return () => {
        const at = handlers.indexOf(entry)
        if (at < 0) return false
        handlers.splice(at, 1)
        return true
      }
    },
    get(name) {
      return services[name]
    },
    logger: {
      info: (message) => logs.info.push(String(message)),
      warn: (message) => logs.warn.push(String(message)),
    },
  }
  return { ctx, handlers, logs }
}

function dispatch(handlers, event, ...args) {
  for (const entry of [...handlers]) {
    if (entry.event === event) entry.handler(...args)
  }
}

function countHandlers(handlers, event) {
  return handlers.filter((entry) => entry.event === event).length
}

function fakeSession(options = {}) {
  const log = []
  const header = { id: options.id }
  if (options.cwd !== undefined) header.cwd = options.cwd
  if (options.origin !== undefined) header.origin = options.origin
  if (options.parentSession !== undefined) header.parentSession = options.parentSession
  if (options.delegationDepth !== undefined) header.delegationDepth = options.delegationDepth
  return {
    id: options.id,
    header,
    log,
    get seq() { return log.length },
    eventAt(seq) { return log[seq] },
    append() {},
  }
}

function pushEvent(session, type) {
  session.log.push({ type })
}

function turnOpenOf(session) {
  for (let seq = session.log.length - 1; seq >= 0; seq -= 1) {
    const type = session.log[seq].type
    if (type === 'turn/start') return true
    if (type === 'turn/end') return false
  }
  return false
}

function fakeAgent(session) {
  return {
    id: session.id,
    session,
    ctx: {
      on() { return () => {} },
      systemPrompt: { getContextOrder: () => 0 },
      tools: {},
    },
  }
}

function scene(host, options = {}) {
  const parentSession = fakeSession({ id: 'parent-1', cwd: 'H:\\proj' })
  pushEvent(parentSession, options.turnOpen === true ? 'turn/start' : 'turn/end')
  const parent = fakeAgent(parentSession)
  const children = ['child-a', 'child-b', 'child-c'].map((id) => fakeAgent(fakeSession({
    id,
    cwd: 'H:\\proj',
    origin: 'subagent',
    parentSession: 'parent-1',
    delegationDepth: 1,
  })))
  const requests = []
  const approvals = {
    requests,
    effectivePolicy: () => 'ask',
    async request(req) {
      const nth = requests.push(req)
      if (typeof host === 'function') return await host(req, nth)
      if (!turnOpenOf(req.agent.session)) {
        throw new Error(`approval.request() ${OPEN_TURN_HINT}: turn-enclosed requirement`)
      }
      return 'allow'
    },
  }
  const subs = {
    sent: [],
    async sendMessage(sender, targetId, content, opts) {
      subs.sent.push({ sender, targetId, content, opts })
      return 'message-id'
    },
  }
  const services = {
    approval: approvals,
    agents: {
      get(id) {
        if (id === parent.id) return parent
        return children.find((child) => child.id === id)
      },
    },
    subagents: subs,
  }
  return { parent, parentSession, children, approvals, subs, services }
}

function setup(host, config = {}, options = {}) {
  const parts = scene(host, options)
  const { ctx, handlers, logs } = fakeCtx(parts.services)
  apply(ctx, {
    enabled: true,
    relayRetryWindowMs: 60000,
    notifyOnRelayFailure: true,
    ...config,
  })
  const entry = handlers.find((h) => h.event === 'approval/request')
  assert(entry !== undefined, '模块没有注册 approval/request 监听器')
  return { ...parts, relay: entry.handler, handlers, logs }
}

function startRelay(relay, request) {
  const state = { settled: false, outcome: undefined, nextCalls: 0, done: undefined }
  state.done = relay(request, async () => {
    state.nextCalls += 1
    return 'next-result'
  }).then((outcome) => {
    state.settled = true
    state.outcome = outcome
  })
  return state
}

function reqOf(child, toolName, extra = {}) {
  return { agent: child, toolName, reason: `run ${toolName}`, ...extra }
}

function openParentTurn(parts) {
  pushEvent(parts.parentSession, 'turn/start')
  dispatch(parts.handlers, 'session/event', parts.parentSession, { type: 'turn/start' })
}

/** 根会话发出一条 assistant 消息（宿主按 session/event 派发给插件）。 */
function coordinatorMessage(parts) {
  dispatch(parts.handlers, 'session/event', parts.parentSession, {
    type: 'assistant/message',
    data: { turn: 1, step: 1 },
  })
}

function isTerminal(subs) {
  return subs.sent.some((entry) => JSON.stringify(entry.content).includes('has ended'))
}

console.log('===== dsh-multitask 重放出卡时序探针（进程内 / 零依赖）=====')

// ── T1：消息先行（修复前立即出卡 → FAIL） ─────────────────────────────────────
await testAsync('T1 ★ 重放路径：协调者首条 assistant 消息之后才出卡（修复前立即出卡）', async () => {
  const order = []
  let requestMessageCount = -1
  let messageCount = 0
  const parts = setup((req) => {
    order.push('request')
    requestMessageCount = messageCount
    if (!turnOpenOf(req.agent.session)) throw new Error(`approval.request() ${OPEN_TURN_HINT}`)
    return 'allow'
  }, { relayReplayMessageWaitMs: 2000 }, { turnOpen: false })

  const s = startRelay(parts.relay, reqOf(parts.children[0], 'pwsh-a'))
  await delay(60)
  assert(parts.approvals.requests.length === 1, '第一次转呈应先失败并挂起')
  assert(parts.subs.sent.length >= 1, '应发出兜底唤醒通知')

  openParentTurn(parts)
  await delay(60)
  assert(
    parts.approvals.requests.length === 1,
    `协调者还没出消息就抛了重放卡（实际 ${parts.approvals.requests.length} 次请求）—— 卡必然早于分析文本注册`,
  )

  messageCount += 1
  order.push('message')
  coordinatorMessage(parts)
  await s.done

  assert(order.join(',') === 'request,message,request', `出卡顺序错误：${order.join(',')}`)
  assert(requestMessageCount === 1, `重放卡应在消息之后（实际消息计数 ${requestMessageCount}）`)
  assert(parts.logs.info.some((m) => m.includes('MULTITASK-APPROVAL-REPLAY-WAIT-START')), '缺 START 日志')
  assert(parts.logs.info.some((m) => m.includes('MULTITASK-APPROVAL-REPLAY-WAIT-MSG')), '缺 MSG 日志')
})

// ── T2：宽限兜底（修复前立即出卡 → FAIL） ─────────────────────────────────────
await testAsync('T2 ★ 重放路径：无消息时节流宽限到点自动出卡', async () => {
  const parts = setup((req) => {
    if (!turnOpenOf(req.agent.session)) throw new Error(`approval.request() ${OPEN_TURN_HINT}`)
    return 'allow'
  }, { relayReplayMessageWaitMs: 80 }, { turnOpen: false })

  const s = startRelay(parts.relay, reqOf(parts.children[0], 'pwsh-a'))
  await delay(60)
  openParentTurn(parts)
  await delay(25)
  assert(parts.approvals.requests.length === 1, '宽限期内不应抛重放卡')

  await s.done
  assert(parts.approvals.requests.length === 2, '宽限到点必须自动出卡')
  assert(parts.logs.info.some((m) => m.includes('MULTITASK-APPROVAL-REPLAY-WAIT-TIMEOUT')), '缺 TIMEOUT 日志')
})

// ── T3：首次转呈不受影响（修复前后都应 PASS） ─────────────────────────────────
await testAsync('T3 ★ 首次转呈（turnOpen=true）立即出卡，不进入重放等待', async () => {
  const parts = setup((req) => {
    if (!turnOpenOf(req.agent.session)) throw new Error(`approval.request() ${OPEN_TURN_HINT}`)
    return 'allow'
  }, { relayReplayMessageWaitMs: 5000 }, { turnOpen: true })

  const s = startRelay(parts.relay, reqOf(parts.children[0], 'pwsh-a'))
  await s.done
  assert(parts.approvals.requests.length === 1 && s.outcome === 'allow', '首次转呈应立即成功')
  assert(
    !parts.logs.info.some((m) => m.includes('MULTITASK-APPROVAL-REPLAY-WAIT-START')),
    '首次转呈不应进入重放等待',
  )
})

// ── T4：等待中 abort（修复前已重放完 → FAIL） ─────────────────────────────────
await testAsync('T4 ★ 重放等待中 abort：回落 next()，不出卡、不重复终局通知', async () => {
  const controller = new AbortController()
  const parts = setup((req) => {
    if (!turnOpenOf(req.agent.session)) throw new Error(`approval.request() ${OPEN_TURN_HINT}`)
    return 'allow'
  }, { relayReplayMessageWaitMs: 5000 }, { turnOpen: false })

  const s = startRelay(parts.relay, reqOf(parts.children[0], 'pwsh-a', { signal: controller.signal }))
  await delay(60)
  assert(parts.approvals.requests.length === 1, '首次转呈应先失败挂起')
  const noticesBefore = parts.subs.sent.length

  openParentTurn(parts)
  await delay(30)
  controller.abort()
  await s.done

  assert(s.outcome === 'next-result' && s.nextCalls === 1, 'abort 必须 fail-closed 回落 next()')
  assert(parts.approvals.requests.length === 1, 'abort 后不得抛重放卡')
  assert(parts.subs.sent.length === noticesBefore, 'abort 不得追加终局通知')
  assert(!isTerminal(parts.subs), '不得出现终局通知')
  assert(parts.logs.info.some((m) => m.includes('MULTITASK-APPROVAL-REPLAY-WAIT-ABORT')), '缺 ABORT 日志')
  assert(countHandlers(parts.handlers, 'session/event') === 0, 'abort 收尾不得遗留 session/event 监听器')
  assert(countHandlers(parts.handlers, 'agent/disposed') === 0, 'abort 收尾不得遗留 disposed 监听器')
})

// ── T5：等待不占队列 + FIFO（修复前等待期间已入队 → FAIL） ────────────────────
await testAsync('T5 ★ 两个重放并行等待：等待期不占队列，出卡仍 FIFO 且并发峰值 1', async () => {
  let active = 0
  let maxActive = 0
  const parts = setup(async (req) => {
    if (!turnOpenOf(req.agent.session)) throw new Error(`approval.request() ${OPEN_TURN_HINT}`)
    active += 1
    maxActive = Math.max(maxActive, active)
    await delay(40)
    active -= 1
    return 'allow'
  }, { relayReplayMessageWaitMs: 5000 }, { turnOpen: false })

  const s1 = startRelay(parts.relay, reqOf(parts.children[0], 'pwsh-a'))
  const s2 = startRelay(parts.relay, reqOf(parts.children[1], 'pwsh-b'))
  await delay(60)
  assert(parts.approvals.requests.length === 2, '两次首次转呈都应失败挂起')

  openParentTurn(parts)
  await delay(60)
  const entersDuringWait = parts.logs.info.filter((m) => m.includes('MULTITASK-APPROVAL-QUEUE-ENTER id='))
  assert(entersDuringWait.length === 2, `等待期间不得占用队列（实际 ${entersDuringWait.length} 条 ENTER）`)

  coordinatorMessage(parts)
  await Promise.all([s1.done, s2.done])

  assert(maxActive === 1, `宿主 approval.request 并发峰值必须是 1，实际 ${maxActive}`)
  assert(parts.approvals.requests.length === 4, '两次首次失败 + 两次重放 = 4')
  const enters = parts.logs.info.filter((m) => m.includes('MULTITASK-APPROVAL-QUEUE-ENTER id='))
  assert(enters.length === 4, `四次都要过队列，实际 ${enters.length} 条 ENTER`)
  assert(
    parts.approvals.requests[2].toolName === 'pwsh-a' && parts.approvals.requests[3].toolName === 'pwsh-b',
    `FIFO 顺序错误：${parts.approvals.requests.slice(2).map((r) => r.toolName).join(',')}`,
  )
})

// ── T6：等待期被整体 deadline 截断（契约 #5：既有终局路径、不双发） ───────────
await testAsync('T6 ★ 等待期被整体 deadline 截断：终局通知恰好一条后回落，不抛卡', async () => {
  const parts = setup((req) => {
    if (!turnOpenOf(req.agent.session)) throw new Error(`approval.request() ${OPEN_TURN_HINT}`)
    return 'allow'
  }, { relayRetryWindowMs: 120, relayReplayMessageWaitMs: 5000 }, { turnOpen: false })

  const s = startRelay(parts.relay, reqOf(parts.children[0], 'pwsh-a'))
  await delay(40)
  openParentTurn(parts)
  await s.done

  assert(s.outcome === 'next-result' && s.nextCalls === 1, 'deadline 到点必须回落 next()')
  assert(parts.approvals.requests.length === 1, 'deadline 截断后不得抛重放卡')
  const terminal = parts.subs.sent.filter((entry) => JSON.stringify(entry.content).includes('has ended'))
  assert(terminal.length === 1, `终局通知必须恰好一条，实际 ${terminal.length}`)
  assert(
    parts.logs.info.some((m) => m.includes('MULTITASK-APPROVAL-RELAY-RETRY-FAILED reason=window-elapsed')),
    '缺终局原因日志',
  )
})

// ── T7：等待中父 agent disposed（契约 #6：fail-closed、无卡、无通知） ──────────
await testAsync('T7 ★ 等待中父 agent 被释放：不抛卡、不追加终局通知', async () => {
  const parts = setup((req) => {
    if (!turnOpenOf(req.agent.session)) throw new Error(`approval.request() ${OPEN_TURN_HINT}`)
    return 'allow'
  }, { relayReplayMessageWaitMs: 5000 }, { turnOpen: false })

  const s = startRelay(parts.relay, reqOf(parts.children[0], 'pwsh-a'))
  await delay(60)
  const noticesBefore = parts.subs.sent.length
  openParentTurn(parts)
  await delay(30)
  dispatch(parts.handlers, 'agent/disposed', { agent: parts.parent })
  await s.done

  assert(s.outcome === 'next-result' && s.nextCalls === 1, 'disposed 必须 fail-closed 回落')
  assert(parts.approvals.requests.length === 1, 'disposed 后不得抛重放卡')
  assert(parts.subs.sent.length === noticesBefore, 'disposed 不得追加终局通知')
  assert(!isTerminal(parts.subs), '不得出现终局通知')
  assert(countHandlers(parts.handlers, 'session/event') === 0, '不得遗留 session/event 监听器')
})

// ── 汇总 ─────────────────────────────────────────────────────────────────────
const failed = results.filter((r) => !r.ok)
console.log(
  `\n重放时序探针：${results.length} 条断言组，${results.length - failed.length} 通过，${failed.length} 失败`,
)
if (failed.length > 0) {
  console.log('失败明细：')
  for (const f of failed) console.log(`  - ${f.name}: ${f.message}`)
  process.exitCode = 1
}
