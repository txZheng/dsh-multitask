/**
 * 「多张审批卡 FIFO 串行门」的探针（进程内、零依赖、不加载 DSH）。
 *
 * ── 它守的是什么 ─────────────────────────────────────────────────────────────
 *
 * 宿主把待答交互按会话折叠成一张可见卡（`precedence` 后发布者胜出），而本 preset 把所有
 * 子代理的审批都转呈到同一根会话。于是多个子代理同时请求时，**后发的那张会顶掉前一张** ——
 * 用户既看不到「后发被吞」，也会觉得「新卡插到旧卡前面」。
 *
 * 修法是在 `approval-gate.mjs` 的 `apply` 闭包里加一道 FIFO 串行门：**首次转呈**与
 * **唤醒后重放**都必须过它，同一时刻最多只有一次 `approval.request()` 在飞。
 *
 * 本文件沿用 `approval-relay-wait.mjs` 的可派发 fakeCtx 模式，直接调监听器、不碰生产导出面。
 *
 * @module dsh-multitask/docs/test/approval-replay-queue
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

/** 最小断言（本仓库刻意不用 `node:assert`）。 */
function assert(condition, message) {
  if (!condition) throw new Error(message)
}

/** 等 `ms` 毫秒。 */
function delay(ms) {
  return new Promise((resolve) => { setTimeout(resolve, ms) })
}

const OPEN_TURN_HINT = 'outside an open turn'

// ── 替身 ─────────────────────────────────────────────────────────────────────

/** 可派发的假 ctx：`on()` 返回**真的能注销**的 disposer。 */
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

/**
 * 造一幕：一个根会话 + 三个子代理，父会话回合可开可关。
 *
 * `host` 是 `approval.request()` 的替身：`(req, nth) => outcome`。默认按父会话回合
 * 状态复刻上游守卫（回合没开就抛 `outside an open turn`）。
 */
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

/** 场景驱动：根会话在回合内发出一条 assistant/message（宿主按 session/event 派发）。 */
function coordinatorMessage(parts) {
  dispatch(parts.handlers, 'session/event', parts.parentSession, {
    type: 'assistant/message',
    data: { turn: 1, step: 1 },
  })
}

/**
 * 场景驱动：让协调者开口。等待已移入 FIFO 门内、只有队首等待，所以一条消息只配一张卡；
 * 这里按小间隔连派若干条，给随后上位的每个队首各留一条（真实宿主也是 `turn/start`
 * 之后才逐条产生分析文本）。本 helper 只驱动场景，不碰断言。
 */
function coordinatorSpeaks(parts, times = 12) {
  for (let i = 0; i < times; i += 1) {
    setTimeout(() => coordinatorMessage(parts), i * 25)
  }
}

function openParentTurn(parts) {
  pushEvent(parts.parentSession, 'turn/start')
  dispatch(parts.handlers, 'session/event', parts.parentSession, { type: 'turn/start' })
  coordinatorSpeaks(parts)
}

/**
 * 结束当前回合。直接路径统一 relay 化后，入口先通知 + park，必须**等当前回合结束后**
 * 的下一个 turn/start 才唤醒；本 helper 就是那个「当前回合结束」的场景驱动。
 */
function closeParentTurn(parts) {
  pushEvent(parts.parentSession, 'turn/end')
  dispatch(parts.handlers, 'session/event', parts.parentSession, { type: 'turn/end' })
}

function isTerminal(subs) {
  return subs.sent.some((entry) => JSON.stringify(entry.content).includes('has ended'))
}

console.log('===== dsh-multitask 审批卡 FIFO 串行门探针（进程内 / 零依赖）=====')

// ── Q1：并发 FIFO ────────────────────────────────────────────────────────────
await testAsync('Q1 ★ 两个子代理先后请求：第一张卡裁决前绝不发第二张，顺序 = 到达顺序', async () => {
  let releaseFirst
  const head = new Promise((resolve) => { releaseFirst = resolve })
  const parts = setup(async (req, nth) => {
    if (nth === 1) {
      await head
      return 'allow-first'
    }
    return 'allow-second'
  }, {}, { turnOpen: true })

  const s1 = startRelay(parts.relay, reqOf(parts.children[0], 'pwsh-a'))
  const s2 = startRelay(parts.relay, reqOf(parts.children[1], 'pwsh-b'))
  await delay(80)
  assert(parts.approvals.requests.length === 0, '统一 relay 化后入口只通知 + park，不直接抛卡')
  assert(parts.subs.sent.length === 1, `首卡待裁决时只发首请求的通知（第二条延后），实际 ${parts.subs.sent.length}`)

  closeParentTurn(parts)
  openParentTurn(parts)
  await delay(80)

  assert(
    parts.approvals.requests.length === 1,
    `第一张卡还没裁决就发了第二次 approval.request（实际 ${parts.approvals.requests.length} 次）——两张卡会并发可见`,
  )
  assert(s1.settled === false && s2.settled === false, '两张卡都在等裁决，两个子代理都应还挂着')

  releaseFirst()
  await Promise.all([s1.done, s2.done])

  assert(
    parts.approvals.requests.length === 2,
    `第一张裁决后第二张必须补上，实际 ${parts.approvals.requests.length} 次`,
  )
  assert(
    parts.approvals.requests[0].toolName === 'pwsh-a' && parts.approvals.requests[1].toolName === 'pwsh-b',
    `宿主调用顺序必须等于到达顺序，实际 ${parts.approvals.requests.map((r) => r.toolName).join(',')}`,
  )
  assert(s1.outcome === 'allow-first' && s2.outcome === 'allow-second', '两个子代理都应拿到各自那张卡的裁决')
  assert(parts.subs.sent.length === 2, `首卡裁决后第二请求补发通知，最终两条各一条，实际 ${parts.subs.sent.length}`)
  for (const marker of [
    'MULTITASK-APPROVAL-QUEUE-ENTER id=1',
    'MULTITASK-APPROVAL-QUEUE-ENTER id=2',
    'MULTITASK-APPROVAL-QUEUE-EXIT id=1',
    'MULTITASK-APPROVAL-QUEUE-EXIT id=2',
  ]) {
    assert(parts.logs.info.some((m) => m.includes(marker)), `日志里找不到 ${marker}（排队必须可 grep）`)
  }
})

// ── Q2：排队期间不终局 ───────────────────────────────────────────────────────
await testAsync('Q2 ★ 排队期间：不发兜底/终局通知、不消耗 attempts，队首释放后才轮到第二个', async () => {
  let releaseFirst
  const head = new Promise((resolve) => { releaseFirst = resolve })
  const parts = setup(async (req, nth) => (nth === 1 ? await head : 'allow'), {}, { turnOpen: true })

  const s1 = startRelay(parts.relay, reqOf(parts.children[0], 'pwsh-a'))
  const s2 = startRelay(parts.relay, reqOf(parts.children[1], 'pwsh-b'))
  await delay(80)
  const noticesAtPark = parts.subs.sent.length
  assert(noticesAtPark === 1, `首卡待裁决时只有首请求的通知（第二条延后），实际 ${noticesAtPark} 条`)

  closeParentTurn(parts)
  openParentTurn(parts)
  await delay(120)

  assert(parts.approvals.requests.length === 1, `排队中的第二个请求不该向宿主抛卡（实际 ${parts.approvals.requests.length} 次）`)
  assert(parts.subs.sent.length === noticesAtPark, `排队期间不得追加兜底/终局通知，实际 ${parts.subs.sent.length} 条`)
  assert(isTerminal(parts.subs) === false, '排队期间绝不能发「等待已结束」的终局通知')
  for (const reason of ['window-elapsed', 'attempts-exhausted']) {
    assert(
      !parts.logs.info.some((m) => m.includes(`MULTITASK-APPROVAL-RELAY-RETRY-FAILED reason=${reason}`)),
      `排队本身把请求判成了 ${reason} —— 排队不能进入 deadline/attempts 生命周期`,
    )
  }

  releaseFirst('allow')
  await Promise.all([s1.done, s2.done])

  assert(parts.approvals.requests.length === 2, '队首释放后第二个必须补上')
  assert(s1.outcome !== undefined && s2.outcome !== undefined, '两个子代理都应拿到裁决')
  assert(parts.subs.sent.length === 2, `首卡裁决后第二请求补发通知，最终两条各一条，实际 ${parts.subs.sent.length} 条`)
  assert(isTerminal(parts.subs) === false, '正常放行路径不该出现终局通知')
})

// ── Q3：重放路径与首次路径共用同一队列 ───────────────────────────────────────
await testAsync('Q3 ★ 唤醒后的 retry 重放与首次转呈共用同一队列：绝不出现两张并发卡', async () => {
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
  await delay(100)

  assert(parts.approvals.requests.length === 2, `两次首次转呈都应失败并挂起，实际 ${parts.approvals.requests.length} 次`)
  assert(!s1.settled && !s2.settled, '父会话还没开回合，两个子代理都应还挂着')

  openParentTurn(parts)
  await Promise.all([s1.done, s2.done])

  assert(maxActive === 1, `宿主 approval.request 的并发峰值必须是 1（含 retry 重放），实际 ${maxActive}`)
  assert(parts.approvals.requests.length === 4, `两次失败 + 两次重放 = 4 次，实际 ${parts.approvals.requests.length} 次`)
  assert(
    parts.approvals.requests.slice(2).every((req) => req.agent === parts.parent),
    '重放仍然必须打到父会话',
  )
  const enters = parts.logs.info.filter((m) => m.includes('MULTITASK-APPROVAL-QUEUE-ENTER id='))
  assert(enters.length === 4, `首次 2 次 + 重放 2 次都要过队列，实际 ${enters.length} 条 ENTER`)
  assert(
    parts.logs.info.some((m) => m.includes('MULTITASK-APPROVAL-RELAY-RETRY-RETRIED')),
    'retry 路径必须真的走到重放',
  )
})

// ── Q4：回落安全 ─────────────────────────────────────────────────────────────
await testAsync('Q4 ★ 队首异常 / 排队 abort / 排队 deadline 都回落 next()：不挂死、不放行、无终局通知', async () => {
  // ① 队首抛错：异常不得堵死队列。
  {
    const parts = setup(async (req, nth) => {
      if (nth === 1) throw new Error('host exploded')
      return 'allow'
    }, {}, { turnOpen: true })
    const s1 = startRelay(parts.relay, reqOf(parts.children[0], 'pwsh-a'))
    const s2 = startRelay(parts.relay, reqOf(parts.children[1], 'pwsh-b'))
    await delay(60)
    closeParentTurn(parts)
    openParentTurn(parts)
    await Promise.all([s1.done, s2.done])

    assert(s1.outcome === 'next-result' && s1.nextCalls === 1, '队首异常必须 fail-closed 回落到下游')
    assert(s2.outcome === 'allow' && s2.nextCalls === 0, '队首异常之后队列必须继续放行后续请求')
    assert(parts.approvals.requests.length === 2, '后续请求必须真的到达宿主')
  }

  // ② 排队中 abort：立刻收尾，不堵队列。
  {
    let releaseHead
    const head = new Promise((resolve) => { releaseHead = resolve })
    const parts = setup(async (req, nth) => {
      if (nth === 1) {
        await head
        return 'allow'
      }
      return 'must-not-happen'
    }, {}, { turnOpen: true })

    const s1 = startRelay(parts.relay, reqOf(parts.children[0], 'pwsh-a'))
    const controller = new AbortController()
    const s2 = startRelay(parts.relay, reqOf(parts.children[1], 'pwsh-b', { signal: controller.signal }))
    await delay(60)
    closeParentTurn(parts)
    openParentTurn(parts)
    await delay(40)
    controller.abort()
    await delay(30)

    assert(s2.settled === true, '排队中 abort 必须立刻收尾，不能永久挂在队列上')
    assert(s2.outcome === 'next-result' && s2.nextCalls === 1, '排队 abort 必须 fail-closed 回落到下游')
    assert(parts.approvals.requests.length === 1, 'abort 掉的排队请求不该真的向宿主抛卡')

    releaseHead()
    await s1.done
    assert(s1.outcome === 'allow', '队首自己的请求仍应正常拿到裁决（abort 队列项不影响它）')
    assert(countHandlers(parts.handlers, 'agent/disposed') === 0, '队列收尾后不得留下 disposed 监听器')
  }

  // ③ 排队 deadline：队首那张卡仍挂着时，后面的请求到点必须自己回落。
  {
    let releaseHead
    const head = new Promise((resolve) => { releaseHead = resolve })
    const parts = setup(async (req, nth) => {
      if (nth === 1) {
        await head
        return 'allow'
      }
      return 'must-not-happen'
    }, { relayQueueTimeoutMs: 120 }, { turnOpen: true })

    const s1 = startRelay(parts.relay, reqOf(parts.children[0], 'pwsh-a'))
    const s2 = startRelay(parts.relay, reqOf(parts.children[1], 'pwsh-b'))
    await delay(60)
    closeParentTurn(parts)
    openParentTurn(parts)
    await delay(180)

    assert(s1.settled === false, '队首的卡还没裁决：拿到门的请求不受「排队上限」影响')
    assert(s2.settled === true, '队首仍挂住时，排队 deadline 到点必须回落，不能永久挂死')
    assert(s2.outcome === 'next-result' && s2.nextCalls === 1, '排队 deadline 必须 fail-closed 回落到下游')
    assert(parts.approvals.requests.length === 1, 'deadline 掉的排队请求不该真的向宿主抛卡')
    assert(isTerminal(parts.subs) === false, '排队 deadline 不得触发终局通知')

    releaseHead()
    await s1.done
    assert(s1.outcome === 'allow', '队首自己的请求仍应正常拿到裁决')
    assert(countHandlers(parts.handlers, 'agent/disposed') === 0, '队列收尾后不得留下 disposed 监听器')
  }
})

// ── 汇总 ─────────────────────────────────────────────────────────────────────
const failed = results.filter((r) => !r.ok)
console.log(
  `\n审批队列探针：${results.length} 条断言组，${results.length - failed.length} 通过，${failed.length} 失败`,
)
if (failed.length > 0) {
  console.log('失败明细：')
  for (const f of failed) console.log(`  - ${f.name}: ${f.message}`)
  process.exitCode = 1
}
