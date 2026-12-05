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
 * 修法：把「等协调者开口」闸统一到两条路径 —— 重放与首次转呈（turnOpen=true）都在
 * 等开始后根会话的**下一条 assistant/message** 之后才出卡。等待发生在 **FIFO 门内、
 * 仅队首等待**：请求先入队、队首拿到门才开始等，所以同一条消息只配当前这一张卡；
 * 回合先关且全程无消息 ⇒ 重放无代价重挂、直接路径发 relay 通知后 park；出卡前重验
 * 回合仍开。没有固定毫秒宽限，`relayReplayMessageWaitMs` 退化为开关（0=关闭等待，
 * 旧行为），整体 `relayRetryWindowMs` 仍兜底。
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

/** 根会话回合结束（本回合协调者始终没开口）。 */
function closeParentTurn(parts) {
  pushEvent(parts.parentSession, 'turn/end')
  dispatch(parts.handlers, 'session/event', parts.parentSession, { type: 'turn/end' })
}

/** 门内等待下，每个队首各配一条消息：反复开口直到所有请求收尾。 */
async function speakUntilDone(parts, states, limit = 16) {
  for (let i = 0; i < limit && states.some((state) => !state.settled); i += 1) {
    coordinatorMessage(parts)
    await delay(25)
  }
}

/** 取串行门日志里的条目 id（首次转呈也过门，所以只数 id 大于首次请求数的重放条目）。 */
/** 收尾：把回合开合几轮，让仍挂在 park/门内的等待都拿到出口，避免测试进程被句柄吊住。 */
async function drain(parts, states, rounds = 4) {
  for (let i = 0; i < rounds && states.some((state) => !state.settled); i += 1) {
    closeParentTurn(parts)
    openParentTurn(parts)
    await delay(15)
    coordinatorMessage(parts)
    await delay(20)
  }
  await Promise.all(states.map((state) => state.done))
}

function gateIds(logs, marker) {
  return logs.info.filter((m) => m.includes(marker)).map((m) => {
    const match = /id=(\d+)/.exec(m)
    return match === null ? 0 : Number(match[1])
  })
}

function replayIds(parts, marker, initialCount) {
  return gateIds(parts.logs, marker).filter((id) => id > initialCount)
}

function isTerminal(subs) {
  return subs.sent.some((entry) => JSON.stringify(entry.content).includes('has ended'))
}

/** 某个工具名的开始/终局通知条数（通知文案里逐字带 toolName，便于按请求取证）。 */
function noticeCountFor(parts, toolName) {
  return parts.subs.sent.filter((entry) => {
    const text = JSON.stringify(entry.content)
    return text.includes(toolName) && !text.includes('has ended')
  }).length
}

function terminalCountFor(parts, toolName) {
  return parts.subs.sent.filter((entry) => {
    const text = JSON.stringify(entry.content)
    return text.includes(toolName) && text.includes('has ended')
  }).length
}

function terminalCount(subs) {
  return subs.sent.filter((entry) => JSON.stringify(entry.content).includes('has ended')).length
}

/** 标准宿主：回合关着就按上游守卫抛错；开着则放行。 */
function turnAwareHost(req) {
  if (!turnOpenOf(req.agent.session)) throw new Error(`approval.request() ${OPEN_TURN_HINT}: turn-enclosed requirement`)
  return 'allow'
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

// ── N1：废除固定宽限（修复前宽限到点 TIMEOUT 出卡 → FAIL） ────────────────────
await testAsync('N1 ★ 重放路径：宽限到点仍不出卡，直到协调者开口', async () => {
  const parts = setup(turnAwareHost, { relayReplayMessageWaitMs: 40 }, { turnOpen: false })

  const s = startRelay(parts.relay, reqOf(parts.children[0], 'pwsh-a'))
  await delay(60)
  assert(parts.approvals.requests.length === 1, '第一次转呈应先失败并挂起')
  openParentTurn(parts)
  await delay(110) // 远超旧宽限 40ms
  assert(
    parts.approvals.requests.length === 1,
    `旧宽限到点不该自动出卡（实际 ${parts.approvals.requests.length} 次请求）`,
  )
  assert(!s.settled, '没有消息、回合仍开时请求必须仍在等待')

  coordinatorMessage(parts)
  await s.done
  assert(parts.approvals.requests.length === 2 && s.outcome === 'allow', '消息到达后才出卡')
  assert(
    parts.logs.info.some((m) => m.includes('MULTITASK-APPROVAL-REPLAY-WAIT-START') && m.includes('path=replay head=true')),
    'START 日志缺 path=replay head=true',
  )
  assert(parts.logs.info.some((m) => m.includes('MULTITASK-APPROVAL-REPLAY-WAIT-MSG')), '缺 MSG 日志')
  assert(!parts.logs.info.some((m) => m.includes('MULTITASK-APPROVAL-REPLAY-WAIT-TIMEOUT')), '不应再有 TIMEOUT 日志')
})

// ── N2：回合关无消息 → 无卡 / 无额度消耗 / 无终局，下个回合重新等 ──────────────
await testAsync('N2 ★ 重放路径：turn/end 无消息 → 无代价重挂，下个回合继续等', async () => {
  const parts = setup(turnAwareHost, {}, { turnOpen: false })

  const s = startRelay(parts.relay, reqOf(parts.children[0], 'pwsh-a'))
  await delay(60)
  const noticesBefore = parts.subs.sent.length
  openParentTurn(parts)
  await delay(40)
  closeParentTurn(parts)
  await delay(80)

  assert(parts.approvals.requests.length === 1, '回合关且无消息时不得抛重放卡')
  assert(!s.settled, '请求不得提前回落')
  assert(parts.subs.sent.length === noticesBefore, '不得追加终局通知')
  assert(!isTerminal(parts.subs), '不得出现终局通知')
  assert(parts.logs.info.some((m) => m.includes('MULTITASK-APPROVAL-REPLAY-WAIT-TURNEND')), '缺 TURNEND 日志')
  assert(
    parts.logs.info.some((m) => m.includes('(no attempt consumed)')),
    '回合关无消息不得消耗 attempts',
  )

  openParentTurn(parts)
  await delay(30)
  coordinatorMessage(parts)
  await s.done
  assert(parts.approvals.requests.length === 2, '下个回合有消息后应恰好重放一次')
})

// ── N3：直接路径统一走 relay：先通知 park、唤醒后经门内等待才出卡 ───────────────
await testAsync('N3 ★ 直接路径：turnOpen=true 也先通知+park，唤醒且协调者开口后才出卡', async () => {
  const parts = setup(turnAwareHost, {}, { turnOpen: true })
  const s = startRelay(parts.relay, reqOf(parts.children[0], 'pwsh-a'))
  await delay(60)
  assert(parts.approvals.requests.length === 0, '请求到达时不得直接出卡')
  assert(parts.subs.sent.length === 1, '直接路径也要发一条 relay 唤醒通知')
  assert(!s.settled)

  closeParentTurn(parts)
  openParentTurn(parts)
  await delay(40)
  assert(parts.approvals.requests.length === 0, 'turn/start 本身不得解锁卡片')
  coordinatorMessage(parts)
  await s.done
  assert(parts.approvals.requests.length === 1 && s.outcome === 'allow', '协调者消息之后才出卡')
  assert(
    parts.logs.info.some((m) => m.includes('MULTITASK-APPROVAL-REPLAY-WAIT-START') && m.includes('path=direct head=true')),
    '直接路径 START 日志缺 path=direct head=true',
  )
  assert(parts.logs.info.some((m) => m.includes('MULTITASK-APPROVAL-REPLAY-WAIT-MSG')), '直接路径缺 MSG 日志')

  // 第二段：park 后回合内协调者始终没开口 ⇒ 无卡收尾、无代价重挂，下回合再出卡。
  const parked = setup(turnAwareHost, {}, { turnOpen: true })
  const s2 = startRelay(parked.relay, reqOf(parked.children[0], 'pwsh-b'))
  await delay(40)
  closeParentTurn(parked)
  openParentTurn(parked)
  await delay(30)
  closeParentTurn(parked)
  await delay(60)
  assert(parked.approvals.requests.length === 0, 'turn/end 无消息不得抛卡')
  assert(parked.subs.sent.length === 1, '通知只发一条，重挂不得重复')
  assert(!isTerminal(parked.subs), '此时不是终局通知')
  assert(!s2.settled, '应进入 park 等下一个回合')
  assert(parked.logs.info.some((m) => m.includes('MULTITASK-APPROVAL-REPLAY-WAIT-TURNEND')), '直接路径缺 TURNEND 日志')

  openParentTurn(parked)
  await delay(30)
  coordinatorMessage(parked)
  await s2.done
  assert(parked.approvals.requests.length === 1, '下个回合有消息后按重放路径出卡一次')
})

// ── N4：消息后回合立关 → 出卡前重验拦住，无卡、不耗额度 ────────────────────────
await testAsync('N4 ★ 消息到达后回合立关：不出卡、无额度消耗，重挂后再出卡', async () => {
  const parts = setup(turnAwareHost, {}, { turnOpen: false })
  const s = startRelay(parts.relay, reqOf(parts.children[0], 'pwsh-a'))
  await delay(60)
  openParentTurn(parts)
  await delay(30)
  coordinatorMessage(parts)
  closeParentTurn(parts) // 同一同步块内回合就关了，出卡前重验必须看到
  await delay(80)

  assert(parts.approvals.requests.length === 1, '回合已关不得抛重放卡')
  assert(!s.settled)
  assert(
    parts.logs.info.some((m) => m.includes('(no attempt consumed)')),
    '消息后回合立关不得消耗 attempts',
  )
  openParentTurn(parts)
  await delay(30)
  coordinatorMessage(parts)
  await s.done
  assert(parts.approvals.requests.length === 2, '重挂后恰好一次重放')
})

// ── N5：关掉开关 → 两条路径都立即出卡（旧行为兼容） ───────────────────────────
await testAsync('N5 ★ relayReplayMessageWaitMs=0：直接路径与重放路径都立即出卡', async () => {
  const direct = setup(turnAwareHost, { relayReplayMessageWaitMs: 0 }, { turnOpen: true })
  const d = startRelay(direct.relay, reqOf(direct.children[0], 'pwsh-a'))
  await d.done
  assert(direct.approvals.requests.length === 1 && d.outcome === 'allow', '关掉等待后直接路径应立即出卡')
  assert(!direct.logs.info.some((m) => m.includes('MULTITASK-APPROVAL-REPLAY-WAIT-START')), '关掉等待不应进入闸')

  const replay = setup(turnAwareHost, { relayReplayMessageWaitMs: 0 }, { turnOpen: false })
  const r = startRelay(replay.relay, reqOf(replay.children[0], 'pwsh-b'))
  await delay(50)
  openParentTurn(replay)
  await r.done
  assert(replay.approvals.requests.length === 2, '关掉等待后重放路径应立即出卡')
  assert(!replay.logs.info.some((m) => m.includes('MULTITASK-APPROVAL-REPLAY-WAIT-START')), '关掉等待不应进入闸')
})

// ── N6：直接路径等待中 abort → fail-closed，无卡无通知 ─────────────────────────
await testAsync('N6 ★ 直接路径等待中 abort：回落 next()，不出卡、无终局通知', async () => {
  const controller = new AbortController()
  const parts = setup(turnAwareHost, {}, { turnOpen: true })
  const s = startRelay(parts.relay, reqOf(parts.children[0], 'pwsh-a', { signal: controller.signal }))
  await delay(30)
  controller.abort()
  await s.done

  assert(s.outcome === 'next-result' && s.nextCalls === 1, 'abort 必须 fail-closed 回落 next()')
  assert(parts.approvals.requests.length === 0, 'abort 后不得抛卡')
  // 统一 relay 化后，入口那条非终局通知是协调者感知审批的唯一途径，abort 前必须已发；
  // 但 abort 绝不能追加终局通知。
  assert(terminalCount(parts.subs) === 0, 'abort 后不得发终局通知')
  assert(!isTerminal(parts.subs))
  // 统一 relay 化后 abort 落在「等当前回合结束」的预等待里，收尾标识是 PARK-EXIT aborted；
  // 若 abort 落在门内消息等待里则是 REPLAY-WAIT-ABORT。两者都表示同一个 fail-closed 出口。
  assert(
    parts.logs.info.some((m) => m.includes('MULTITASK-APPROVAL-REPLAY-WAIT-ABORT')
      || (m.includes('MULTITASK-APPROVAL-RELAY-RETRY-PARK-EXIT') && m.includes('reason=aborted'))),
    '缺 ABORT 收尾日志',
  )
  assert(countHandlers(parts.handlers, 'session/event') === 0, '不得遗留 session/event 监听器')
})

// ── N7：直接路径等待到整体 deadline → 终局恰好一次 ────────────────────────────
await testAsync('N7 ★ 直接路径 deadline 到点：终局通知恰好一条后回落，不双发', async () => {
  const parts = setup(turnAwareHost, { relayRetryWindowMs: 100 }, { turnOpen: true })
  const s = startRelay(parts.relay, reqOf(parts.children[0], 'pwsh-a'))
  await s.done

  assert(s.outcome === 'next-result' && s.nextCalls === 1, 'deadline 到点必须回落 next()')
  assert(parts.approvals.requests.length === 0, 'deadline 到点不得抛卡')
  assert(terminalCount(parts.subs) === 1, `终局通知必须恰好一条，实际 ${terminalCount(parts.subs)}`)
  assert(
    parts.logs.info.some((m) => m.includes('MULTITASK-APPROVAL-RELAY-RETRY-FAILED reason=window-elapsed')),
    '缺终局原因日志',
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

// ── T5：等待移入门内后，两条重放各配一条消息、串行出卡（旧断言「等待期不占队列」已失效）─
await testAsync('T5 ★ 两个重放：门内仅队首等待，一条消息只配一张卡，宿主并发峰值 1', async () => {
  let active = 0
  let maxActive = 0
  const parts = setup(async (req) => {
    if (!turnOpenOf(req.agent.session)) throw new Error(`approval.request() ${OPEN_TURN_HINT}`)
    active += 1
    maxActive = Math.max(maxActive, active)
    await delay(40)
    active -= 1
    return 'allow'
  }, {}, { turnOpen: false })

  const s1 = startRelay(parts.relay, reqOf(parts.children[0], 'pwsh-a'))
  const s2 = startRelay(parts.relay, reqOf(parts.children[1], 'pwsh-b'))
  await delay(60)
  assert(parts.approvals.requests.length === 2, '两次首次转呈都应失败挂起')

  openParentTurn(parts)
  await delay(40)
  const replayEnters = replayIds(parts, 'MULTITASK-APPROVAL-QUEUE-ENTER id=', 2)
  assert(replayEnters.length === 2, `门内等待时两条重放都应已入队（实际 ${replayEnters.length} 条 ENTER）`)
  const replayHeads = replayIds(parts, 'MULTITASK-APPROVAL-QUEUE-HEAD id=', 2)
  assert(replayHeads.length === 1, `等待期间只有队首拿到门（实际 ${replayHeads.length} 条 HEAD）`)

  coordinatorMessage(parts)
  await delay(60)
  assert(parts.approvals.requests.length === 3, `同一条消息不得同时喂出两张卡（实际 ${parts.approvals.requests.length} 次请求）`)
  assert(maxActive === 1, `宿主 approval.request 并发峰值必须是 1，实际 ${maxActive}`)
  coordinatorMessage(parts)
  await Promise.all([s1.done, s2.done])

  assert(maxActive === 1, `宿主 approval.request 并发峰值必须是 1，实际 ${maxActive}`)
  assert(parts.approvals.requests.length === 4, '两条重放各配一条消息 = 4 次请求')
  const enters = parts.logs.info.filter((m) => m.includes('MULTITASK-APPROVAL-QUEUE-ENTER id='))
  assert(enters.length === 4, `四次都要过队列，实际 ${enters.length} 条 ENTER`)
  const cards = parts.approvals.requests.slice(2).map((r) => r.toolName)
  assert(new Set(cards).size === 2 && cards.includes('pwsh-a') && cards.includes('pwsh-b'), `两张卡不能重复：${cards.join(',')}`)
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

// ── P 系：门内等待的结构化配对（修复前两条并行等待同一条消息 → 全红）──────────

await testAsync('P1 ★ 配对性：两条 parked 请求被同一条 assistant/message 喂时只有队首出卡，第二张等下一条消息', async () => {
  const parts = setup(turnAwareHost, {}, { turnOpen: false })
  const s1 = startRelay(parts.relay, reqOf(parts.children[0], 'pwsh-a'))
  const s2 = startRelay(parts.relay, reqOf(parts.children[1], 'pwsh-b'))
  await delay(60)
  assert(parts.approvals.requests.length === 2, '应先有两次失败的首次转呈')

  openParentTurn(parts)
  await delay(40)
  coordinatorMessage(parts)
  await delay(60)

  assert(
    parts.approvals.requests.length === 3,
    `同一条消息不得同时喂出两张卡（实际 ${parts.approvals.requests.length} 次请求）`,
  )
  const first = parts.approvals.requests[2].toolName
  const head = first === 'pwsh-a' ? s1 : s2
  const tail = first === 'pwsh-a' ? s2 : s1
  assert(head.settled, '队首应在消息之后出卡并收尾')
  assert(!tail.settled, '队列里的第二张必须还在等属于自己的那条消息')

  coordinatorMessage(parts)
  await Promise.all([s1.done, s2.done])
  assert(parts.approvals.requests.length === 4, '第二张应在下一条消息之后出卡')
  assert(parts.approvals.requests[3].toolName !== first, '两张卡必须各配一条消息且不重复')
})

await testAsync('P2 ★ 队首等待期间其余请求不抢门：approval.request 峰值仍为 1', async () => {
  let active = 0
  let maxActive = 0
  const parts = setup(async (req) => {
    if (!turnOpenOf(req.agent.session)) throw new Error(`approval.request() ${OPEN_TURN_HINT}`)
    active += 1
    maxActive = Math.max(maxActive, active)
    await delay(30)
    active -= 1
    return 'allow'
  }, {}, { turnOpen: false })

  const states = [0, 1, 2].map((i) => startRelay(parts.relay, reqOf(parts.children[i], `pwsh-${i}`)))
  await delay(60)
  openParentTurn(parts)
  await delay(40)
  const enters = replayIds(parts, 'MULTITASK-APPROVAL-QUEUE-ENTER id=', 3)
  assert(enters.length === 3, `门内等待时三张卡都应已入队（实际 ${enters.length} 条 ENTER）`)

  coordinatorMessage(parts)
  await delay(60)
  assert(parts.approvals.requests.length === 4, '一条消息只放出一个队首的卡')
  assert(maxActive === 1, `approval.request 峰值必须是 1，实际 ${maxActive}`)

  await speakUntilDone(parts, states)
  assert(parts.approvals.requests.length === 6, '三条请求各自配对后都应出卡')
  assert(maxActive === 1, `整个过程中 approval.request 峰值仍须为 1，实际 ${maxActive}`)
})

await testAsync('P3 ★ 队首等待中 turn/end 无消息：无卡收尾、释放门、其余请求继续等（不耗 attempts）', async () => {
  const parts = setup(turnAwareHost, {}, { turnOpen: false })
  const s1 = startRelay(parts.relay, reqOf(parts.children[0], 'pwsh-a'))
  const s2 = startRelay(parts.relay, reqOf(parts.children[1], 'pwsh-b'))
  await delay(60)
  openParentTurn(parts)
  await delay(30)
  closeParentTurn(parts)
  await delay(80)

  assert(parts.approvals.requests.length === 2, 'turn/end 无消息时不得出卡')
  assert(!s1.settled && !s2.settled, '两条请求都不得提前回落')
  assert(!isTerminal(parts.subs), '不得出现终局通知')
  assert(parts.logs.info.some((m) => m.includes('(no attempt consumed)')), '回合关无消息不得消耗 attempts')
  const heads = replayIds(parts, 'MULTITASK-APPROVAL-QUEUE-HEAD id=', 2)
  assert(heads.length >= 2, `门必须交给下一个队首（实际 ${heads.length} 条 HEAD）`)

  openParentTurn(parts)
  await speakUntilDone(parts, [s1, s2])
  assert(parts.approvals.requests.length === 4, '重开回合后两条请求各配一条消息、各出一张卡')
})

await testAsync('P4 ★ relayReplayMessageWaitMs=0：队首拿门后立即出卡，无需协调者消息', async () => {
  let active = 0
  let maxActive = 0
  const parts = setup(async (req) => {
    if (!turnOpenOf(req.agent.session)) throw new Error(`approval.request() ${OPEN_TURN_HINT}`)
    active += 1
    maxActive = Math.max(maxActive, active)
    await delay(25)
    active -= 1
    return 'allow'
  }, { relayReplayMessageWaitMs: 0 }, { turnOpen: false })

  const s1 = startRelay(parts.relay, reqOf(parts.children[0], 'pwsh-a'))
  const s2 = startRelay(parts.relay, reqOf(parts.children[1], 'pwsh-b'))
  await delay(60)
  openParentTurn(parts)
  await Promise.all([s1.done, s2.done])

  assert(parts.approvals.requests.length === 4, '关掉等待后两条重放都应立即出卡')
  assert(maxActive === 1, `串行门仍须保证并发峰值 1，实际 ${maxActive}`)
  assert(!parts.logs.info.some((m) => m.includes('MULTITASK-APPROVAL-REPLAY-WAIT-START')), '关掉等待不应进入闸')
})

await testAsync('P5 ★ abort during head-wait：门释放 + fail-closed，后续队首仍按消息配对出卡', async () => {
  const controller = new AbortController()
  const parts = setup(turnAwareHost, {}, { turnOpen: false })
  const s1 = startRelay(parts.relay, reqOf(parts.children[0], 'pwsh-a', { signal: controller.signal }))
  const s2 = startRelay(parts.relay, reqOf(parts.children[1], 'pwsh-b'))
  await delay(60)
  openParentTurn(parts)
  await delay(30)
  controller.abort()
  await s1.done
  await delay(30)

  assert(s1.outcome === 'next-result' && s1.nextCalls === 1, 'abort 必须 fail-closed 回落 next()')
  assert(parts.approvals.requests.length === 2, 'abort 的队首不得抛卡')
  assert(!s2.settled, 'abort 不得解除另一个请求的等待')
  assert(parts.logs.info.some((m) => m.includes('MULTITASK-APPROVAL-REPLAY-WAIT-ABORT')), '缺 ABORT 日志')
  assert(
    parts.logs.info.some((m) => m.includes('MULTITASK-APPROVAL-QUEUE-EXIT') && m.includes('reason=aborted')),
    'abort 必须从串行门里退出（释放门），不能把门占死',
  )
  const heads = replayIds(parts, 'MULTITASK-APPROVAL-QUEUE-HEAD id=', 2)
  assert(heads.length >= 2, `门必须交给下一个队首（实际 ${heads.length} 条 HEAD）`)

  coordinatorMessage(parts)
  await s2.done
  assert(parts.approvals.requests.length === 3, '另一个请求只在其自己的消息之后出卡')
  assert(parts.subs.sent.length === 2, 'abort 与出卡都不得追加兜底/终局通知')
})

// ── U 系：直接路径统一 relay 化（失败测试先行）────────────────────────────────

await testAsync('U1 ★ 直接路径统一 relay：通知+park，当前回合的叙述文字不解锁，唤醒且协调者开口后才出卡', async () => {
  const parts = setup(turnAwareHost, {}, { turnOpen: true })
  const s = startRelay(parts.relay, reqOf(parts.children[0], 'pwsh-u1'))
  // 旧路径正是被当前回合的这段叙述文字解锁的：出卡与「预期说明」同毫秒。
  coordinatorMessage(parts)
  await delay(60)
  assert(parts.approvals.requests.length === 0, 'turnOpen=true 的请求不得在当前回合直接出卡')
  assert(parts.subs.sent.length === 1, `入口应恰好发一条 relay 通知，实际 ${parts.subs.sent.length}`)
  const notice = JSON.stringify(parts.subs.sent[0]?.content ?? [])
  assert(!notice.includes('is not open right now'), `通知文案不得声称「回合没开」：${notice}`)
  assert(!s.settled, '应进入 park，而不是立即回落 or 出卡')

  closeParentTurn(parts)
  openParentTurn(parts)
  await delay(40)
  assert(parts.approvals.requests.length === 0, '唤醒后仍须等协调者消息，不得在 turn/start 就抛卡')
  coordinatorMessage(parts)
  await s.done
  assert(parts.approvals.requests.length === 1 && s.outcome === 'allow', '协调者消息之后才出卡一次')
  assert(
    parts.logs.info.some((m) => m.includes('MULTITASK-APPROVAL-REPLAY-WAIT-START') && m.includes('path=direct')),
    '直接路径应经门内等待并留下 path=direct START 日志',
  )
})

await testAsync('U2 ★ 到达序 FIFO：park 后唤醒重入队按到达序，不随微任务顺序翻转', async () => {
  const parts = setup(turnAwareHost, {}, { turnOpen: false })
  const first = startRelay(parts.relay, reqOf(parts.children[0], 'pwsh-first'))
  await delay(40)
  const second = startRelay(parts.relay, reqOf(parts.children[1], 'pwsh-second'))
  await delay(60)
  assert(parts.approvals.requests.length === 2, '两次首次转呈都应失败挂起')

  // 受控顺序：**后到**的请求先被唤醒、先走完微任务并入队；先到的随后才入队。
  // 修复前按入队顺序 = 唤醒顺序 ⇒ 出卡 pwsh-second → pwsh-first（FAIL）。
  const waits = parts.handlers.filter((h) => h.event === 'session/event')
  assert(waits.length === 2, `本场景应恰好两个会话事件监听器，实际 ${waits.length}`)
  const secondWait = waits[waits.length - 1]
  pushEvent(parts.parentSession, 'turn/start')
  secondWait.handler(parts.parentSession, { type: 'turn/start' })
  for (const h of waits) {
    if (h !== secondWait) h.handler(parts.parentSession, { type: 'turn/start' })
  }
  await delay(40)
  coordinatorMessage(parts)
  await delay(40)
  assert(parts.approvals.requests.length === 3, '一条消息只配一张卡')

  coordinatorMessage(parts)
  await Promise.all([first.done, second.done])
  const cards = parts.approvals.requests.slice(2).map((r) => r.toolName)
  assert(cards.join(',') === 'pwsh-first,pwsh-second', `出卡顺序必须等于到达顺序，实际 ${cards.join(',')}`)
  assert(
    parts.logs.info.some((m) => m.includes('MULTITASK-APPROVAL-QUEUE-ENTER') && m.includes('seq=1')),
    '入队日志必须带到达序号 arrivalSeq 便于取证',
  )
})

await testAsync('U3 ★ 通知防双发：直接路径 park 后回合又关，非终局通知只一条', async () => {
  const parts = setup(turnAwareHost, {}, { turnOpen: true })
  const s = startRelay(parts.relay, reqOf(parts.children[0], 'pwsh-u3'))
  await delay(40)
  assert(parts.subs.sent.length === 1, `入口应恰好一条通知，实际 ${parts.subs.sent.length}`)

  closeParentTurn(parts)
  openParentTurn(parts)
  await delay(30)
  closeParentTurn(parts) // 门内等待：全程无消息，回合关闭 ⇒ 无卡收尾、无代价重挂
  await delay(50)
  assert(parts.approvals.requests.length === 0, '无消息的回合不得抛卡')
  assert(parts.subs.sent.length === 1, `回合又关不得重复发通知，实际 ${parts.subs.sent.length}`)
  assert(!isTerminal(parts.subs), '重挂不是终局，不得发终局通知')

  openParentTurn(parts)
  await delay(20)
  coordinatorMessage(parts)
  await s.done
  assert(parts.approvals.requests.length === 1, '再唤醒后恰好出卡一次')
  assert(parts.subs.sent.length === 1, `全程只一条非终局通知，实际 ${parts.subs.sent.length}`)
})

// ── D 系：通知延后 → 「一段建议 ↔ 一张卡」严格 1:1 ───────────────────────────

await testAsync('D1 ★ 卡 N 待裁决时请求 N+1 到达不发通知，N 裁决后恰好补发一条', async () => {
  let releaseHead
  const head = new Promise((resolve) => { releaseHead = resolve })
  const parts = setup((req) => (req.toolName === 'pwsh-d1a' ? head : 'allow'), {}, { turnOpen: true })
  const first = startRelay(parts.relay, reqOf(parts.children[0], 'pwsh-d1a'))
  await delay(30)
  assert(noticeCountFor(parts, 'pwsh-d1a') === 1, '队列空闲时首请求应到达即通知')

  const second = startRelay(parts.relay, reqOf(parts.children[1], 'pwsh-d1b'))
  await delay(40)
  assert(noticeCountFor(parts, 'pwsh-d1b') === 0, `首卡待裁决时不得发第二请求的通知，实际 ${noticeCountFor(parts, 'pwsh-d1b')} 条`)
  assert(
    parts.logs.info.some((m) => m.includes('MULTITASK-APPROVAL-NOTIFY-DEFERRED') && m.includes('id=child-b') && m.includes('ahead=1')),
    '延后必须留下 DEFERRED 日志（id + seq + ahead）',
  )

  closeParentTurn(parts)
  openParentTurn(parts)
  await delay(40)
  coordinatorMessage(parts)
  await delay(40)
  assert(parts.approvals.requests.length === 1, '只有首请求出卡')
  assert(noticeCountFor(parts, 'pwsh-d1b') === 0, '出卡本身不得提前放行第二请求的通知')

  releaseHead('allow')
  await first.done
  assert(noticeCountFor(parts, 'pwsh-d1b') === 1, `首卡裁决后第二请求必须恰好补发一条通知，实际 ${noticeCountFor(parts, 'pwsh-d1b')} 条`)
  assert(
    parts.logs.info.some((m) => m.includes('MULTITASK-APPROVAL-NOTIFY-RELEASED') && m.includes('reason=after-decide')),
    '补发必须留下 RELEASED reason=after-decide 日志',
  )

  await drain(parts, [first, second])
  assert(parts.approvals.requests.length === 2, '通知补发后第二张卡按重放路径出现')
})

await testAsync('D2 ★ 队列空闲、无待裁决卡时到达：通知立即发出（reason=arrival）', async () => {
  const parts = setup(turnAwareHost, {}, { turnOpen: true })
  const s = startRelay(parts.relay, reqOf(parts.children[0], 'pwsh-d2'))
  await delay(30)
  assert(noticeCountFor(parts, 'pwsh-d2') === 1, `空闲到达必须立即通知，实际 ${noticeCountFor(parts, 'pwsh-d2')} 条`)
  assert(
    parts.logs.info.some((m) => m.includes('MULTITASK-APPROVAL-NOTIFY-RELEASED') && m.includes('reason=arrival')),
    '到达即发必须留下 RELEASED reason=arrival 日志',
  )
  assert(!s.settled, '通知后立即 park')
  closeParentTurn(parts)
  openParentTurn(parts)
  await delay(30)
  coordinatorMessage(parts)
  await s.done
})

await testAsync('D3 ★ 严格配对端到端：每张卡只由自己那条建议解除，跨请求的发言不消费', async () => {
  let messageNo = 0
  const cardAt = {}
  const holders = {}
  const parts = setup((req) => {
    cardAt[req.toolName] = messageNo
    if (req.toolName === 'pwsh-d3b') return 'allow'
    return new Promise((resolve) => { holders[req.toolName] = resolve })
  }, {}, { turnOpen: true })

  const first = startRelay(parts.relay, reqOf(parts.children[0], 'pwsh-d3a'))
  await delay(30)
  const second = startRelay(parts.relay, reqOf(parts.children[1], 'pwsh-d3b'))
  await delay(30)

  closeParentTurn(parts)
  openParentTurn(parts)
  await delay(30)
  messageNo = 1
  coordinatorMessage(parts) // 建议 A
  await delay(40)
  assert(parts.approvals.requests.length === 1 && cardAt['pwsh-d3a'] === 1, '卡 A 必须由第 1 条建议解除')

  messageNo = 2
  coordinatorMessage(parts) // 卡 A 待裁决时的另一段发言：不得喂给 B
  await delay(40)
  assert(noticeCountFor(parts, 'pwsh-d3b') === 0, 'A 待裁决时 B 的通知仍被扣')
  assert(parts.approvals.requests.length === 1, '跨请求发言不得弹出卡 B')

  holders['pwsh-d3a']('allow')
  await first.done
  assert(noticeCountFor(parts, 'pwsh-d3b') === 1, 'A 裁决后才发 B 的通知')

  messageNo = 3
  coordinatorMessage(parts) // 建议 B
  await second.done
  assert(parts.approvals.requests.length === 2 && cardAt['pwsh-d3b'] === 3, `卡 B 必须由第 3 条（自己的）建议解除，实际 ${cardAt['pwsh-d3b']}`)
  assert(parts.approvals.requests[0].toolName === 'pwsh-d3a' && parts.approvals.requests[1].toolName === 'pwsh-d3b', '卡序必须等于到达序')
  await drain(parts, [first, second])
})

await testAsync('D4 ★ 延后请求等到整体 deadline：终局恰好一次、开始通知零泄漏', async () => {
  let releaseHead
  const head = new Promise((resolve) => { releaseHead = resolve })
  const parts = setup((req) => (req.toolName === 'pwsh-d4a' ? head : 'allow'), { relayRetryWindowMs: 120 }, { turnOpen: true })
  const first = startRelay(parts.relay, reqOf(parts.children[0], 'pwsh-d4a'))
  await delay(20)
  const second = startRelay(parts.relay, reqOf(parts.children[1], 'pwsh-d4b'))
  await delay(60)
  assert(noticeCountFor(parts, 'pwsh-d4b') === 0, '前置卡仍挂着时，延后请求不得提前发开始通知')
  assert(terminalCountFor(parts, 'pwsh-d4b') === 0, 'deadline 未到不得提前发终局通知')
  await delay(120)

  assert(second.settled && second.outcome === 'next-result' && second.nextCalls === 1, '延后请求到整体 deadline 必须回落 next()')
  // 前置请求自己的 deadline 先到时，B 合法上位、通知可以补发一次；但不得双发、不得早发。
  const released = parts.logs.info.filter((m) => m.includes('MULTITASK-APPROVAL-NOTIFY-RELEASED') && m.includes('id=child-b'))
  assert(released.length <= 1 && noticeCountFor(parts, 'pwsh-d4b') <= 1, '开始通知至多一条，不得泄漏/双发')
  assert(released.length === 0 || released[0].includes('reason=after-decide'), '补发必须由前置请求终局触发')
  assert(terminalCountFor(parts, 'pwsh-d4b') === 1, `终局通知必须恰好一条，实际 ${terminalCountFor(parts, 'pwsh-d4b')} 条`)

  releaseHead('allow')
  await drain(parts, [first, second])
  assert(noticeCountFor(parts, 'pwsh-d4b') <= 1, '首卡最终裁决后，已终局的延后请求也不得补发第二条通知')
})

await testAsync('D5 ★ 延后请求 abort / disposed：清账、无通知、无泄漏', async () => {
  {
    let releaseHead
    const head = new Promise((resolve) => { releaseHead = resolve })
    const controller = new AbortController()
    const parts = setup((req) => (req.toolName === 'pwsh-d5a' ? head : 'allow'), {}, { turnOpen: true })
    const first = startRelay(parts.relay, reqOf(parts.children[0], 'pwsh-d5a'))
    await delay(20)
    const second = startRelay(parts.relay, reqOf(parts.children[1], 'pwsh-d5b', { signal: controller.signal }))
    await delay(30)
    const handlersBeforeAbort = countHandlers(parts.handlers, 'session/event')
    controller.abort()
    await second.done
    assert(second.outcome === 'next-result' && second.nextCalls === 1, '延后请求 abort 必须 fail-closed 回落')
    assert(noticeCountFor(parts, 'pwsh-d5b') === 0, 'abort 的延后请求不得发开始通知')
    assert(terminalCountFor(parts, 'pwsh-d5b') === 0, 'abort 不得发终局通知')
    assert(
      countHandlers(parts.handlers, 'session/event') <= handlersBeforeAbort - 1,
      'abort 收尾必须摘掉它自己的 session/event 监听器（首请求的等待仍可保留）',
    )
    releaseHead('allow')
    await drain(parts, [first, second])
    assert(noticeCountFor(parts, 'pwsh-d5b') === 0, '首卡裁决后不得给已 abort 的请求补发通知')
  }
  {
    let releaseHead
    const head = new Promise((resolve) => { releaseHead = resolve })
    // 用**另一个**父会话承载被 disposed 的请求，避免首请求同时被 dispose 而合法上位。
    const parts = setup((req) => (req.toolName === 'pwsh-d5c' ? head : 'allow'), {}, { turnOpen: true })
    const otherSession = fakeSession({ id: 'parent-2', cwd: 'H:\\proj' })
    pushEvent(otherSession, 'turn/start')
    const otherParent = fakeAgent(otherSession)
    const otherChild = fakeAgent(fakeSession({
      id: 'child-d', cwd: 'H:\\proj', origin: 'subagent', parentSession: 'parent-2', delegationDepth: 1,
    }))
    const originalGet = parts.services.agents.get
    parts.services.agents.get = (id) => {
      if (id === otherParent.id) return otherParent
      if (id === otherChild.id) return otherChild
      return originalGet(id)
    }
    const first = startRelay(parts.relay, reqOf(parts.children[0], 'pwsh-d5c'))
    await delay(20)
    const second = startRelay(parts.relay, reqOf(otherChild, 'pwsh-d5d'))
    await delay(30)
    assert(noticeCountFor(parts, 'pwsh-d5d') === 0, '首卡待裁决时，另一父会话的请求也被延后')
    const handlersBeforeDisposed = countHandlers(parts.handlers, 'session/event')
    dispatch(parts.handlers, 'agent/disposed', { agent: otherParent })
    await second.done
    assert(second.outcome === 'next-result' && second.nextCalls === 1, '延后请求在父 agent disposed 后必须回落')
    assert(noticeCountFor(parts, 'pwsh-d5d') === 0, 'disposed 的延后请求不得发开始通知')
    assert(
      countHandlers(parts.handlers, 'session/event') <= handlersBeforeDisposed - 1,
      'disposed 收尾必须摘掉它自己的 session/event 监听器（首请求的等待仍可保留）',
    )
    releaseHead('allow')
    await drain(parts, [first, second])
    assert(noticeCountFor(parts, 'pwsh-d5d') === 0, '首卡裁决后不得给已 disposed 的请求补发通知')
  }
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
