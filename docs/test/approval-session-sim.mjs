/**
 * 会话事件流模拟器（fake host harness）—— 审批闸门的确定性回归装置。
 *
 * ── 契约先行（本文件即契约） ────────────────────────────────────────────────────
 *
 * 1. 被测对象只有公开入口：`apply(ctx, config)` 注册的 `approval/request` 监听器
 *    （`{ prepend: true }`）、以及它在等待期自己订阅的 `session/event` /
 *    `agent/disposed`。本装置**不**改生产代码、**不**反射内部闭包、**不** patch 全局定时器。
 *
 * 2. 事件面（按真实宿主形状，`dsh-session/src/types.ts:294-303,315,349-355,478-486`）：
 *    · `turn/start`           `{ turn }`
 *    · `turn/end`             `{ turn, reason }`
 *    · `assistant/message`    `{ turn, step, message:{ role:'assistant', content }, stream }`
 *                              —— 协调者的建议 / 叙述 / 结果确认都走这一种形状
 *    · `agent/inbox/spliced`  `{ target:'next-step', start, inserted:[{ source:{kind:'agent-message'} }] }`
 *    · `user/message`         `{ role:'user', content, source:{kind:'agent-message'} }`
 *                              —— worker 结果回传的注入，不满足等待过滤
 *    · `approval/asked` / `approval/decided` —— 卡与裁决的审计事件（只进日志，不驱动插件）
 *    每个事件都带单调递增的 `at`（相对本场景起点的毫秒）与在会话内的 `seq`；
 *    `session.seq` / `session.eventAt(seq)` 复刻上游判据，`hasOpenTurn` 语义逐字照抄。
 *
 * 3. 脚本面（纯数据）：`SCENARIOS` 里每条 = `{ name, source, config, turnOpen,
 *    workers, script:[{ at, action, ... }], settleAfter, expect(sim) }`。
 *    action 只有：`workerRequest` / `turnStart`（可 `reverse:true` 模拟唤醒微任务乱序）/
 *    `turnEnd` / `assistant` / `inboxResult` / `decide` / `abort` / `check`。
 *    `workerRequest` 调 `approval/request` 瀑布；`decide` 让宿主挂起的 `approval.request()`
 *    promise 落地。runner 按 `at` 依次驱动，最后统一 `settle`。
 *
 * 4. 断言面：`sim.check(cond, msg)` 逐条计数；runner 输出 `{场景名, 断言数, 通过数}`，
 *    任一失败置 `process.exitCode = 1`。断言全部断言**现行为**；被记为已知设计边界的
 *    （S3 / S4）不写成期望行为。
 *
 * 5. 六轮现场来源：S1=v5/第六轮+（v4 配对 1/4）、S2=v4/第六轮（F2 竞态 A→C→B）、
 *    S3=v3/v4/第四轮（叙述解锁）、S4=第五轮（结果回传形状）、S5=第五轮 echo 重复、
 *    S6=多轮（turn/end 无消息收尾）、S7=开关（relayReplayMessageWaitMs=0）、
 *    S8=v5 parked 路径缺口（关闭回合批量到达的严格 1:1 配对）。
 *
 * 6. 装置只驱动公开事件与公开服务（approval / agents / subagents），不部署、不落盘、
 *    不碰 ~/.dsh。`node docs/test/approval-session-sim.mjs` 直接跑。
 *
 * @module dsh-multitask/docs/test/approval-session-sim
 */
import { pathToFileURL } from 'node:url'
import { apply } from '../../presets/multitask/approval-gate.mjs'

const OPEN_TURN_HINT = 'outside an open turn'
const ROOT_ID = 'root-1'

/** 最小断言；不用 node:assert（与同目录其它探针同形状）。 */
function assert(condition, message) {
  if (!condition) throw new Error(message)
}

/** 真实时间等待（插件内部也用真实定时器，本装置不伪造时钟）。 */
function delay(ms) {
  return new Promise((resolve) => { setTimeout(resolve, Math.max(0, ms)) })
}

/** 照抄上游 hasOpenTurn：从日志尾部倒序扫。 */
function turnOpenOf(session) {
  for (let seq = session.log.length - 1; seq >= 0; seq -= 1) {
    const type = session.log[seq]?.type
    if (type === 'turn/start') return true
    if (type === 'turn/end') return false
  }
  return false
}

/**
 * 造一个会话替身：`seq` 是日志长度，`eventAt(seq)` 是 `log[seq]`，与上游同构。
 * `append()` 也写日志 —— 插件对 `approval/policy` 的真实写入必须能被 read 回来。
 */
function makeSession(id, options = {}) {
  const log = []
  const appends = []
  const header = { id, cwd: 'H:\\proj' }
  if (options.origin !== undefined) header.origin = options.origin
  if (options.parentSession !== undefined) header.parentSession = options.parentSession
  if (options.delegationDepth !== undefined) header.delegationDepth = options.delegationDepth
  return {
    id,
    header,
    log,
    appends,
    get seq() { return log.length },
    eventAt(seq) { return log[seq] },
    append(type, data, at = 0) {
      appends.push({ type, data })
      log.push({ type, data, at, seq: log.length })
      return { seq: log.length - 1 }
    },
  }
}

/** 协调者消息的真实形状（agent.ts:580-587）。 */
function assistantEvent(turn, step, text, at) {
  return {
    type: 'assistant/message',
    turn,
    step,
    message: { role: 'assistant', content: [{ type: 'text', text }] },
    stream: [{ type: 'text', text }],
    text,
    at,
  }
}

/**
 * 会话事件流模拟器。一个实例 = 一期场景：构造时装载插件，run(spec) 按脚本驱动，
 * `trace` 是全程可复查的事实源。
 */
export class SessionSim {
  constructor(spec = {}) {
    this.spec = spec
    this.t0 = Date.now()
    this.lastAt = -1
    this.turn = 0
    this.handlers = []
    this.logs = { info: [], warn: [] }
    this.assertions = []
    this.trace = { events: [], notices: [], cardCalls: [], workerRequests: [], injections: [] }
    this.controllers = new Map()

    this.rootSession = makeSession(ROOT_ID)
    this.rootAgent = { id: ROOT_ID, session: this.rootSession }
    this.workers = new Map()
    this.descriptorNames = new Map()
    for (const id of spec.workers ?? []) {
      const session = makeSession(id, {
        origin: 'subagent', parentSession: ROOT_ID, delegationDepth: 1,
      })
      this.workers.set(id, { id, session })
      // 生产里 worker 的 descriptor 名与 session id 不是一回事（见 dsh-subagent/names.ts）：
      // 卡面要用这个名字，不能用 session id 前 8 位。替身刻意让两者不同，形状断言才有判别力。
      this.descriptorNames.set(id, `gate-${id.slice(-1)}8`)
    }

    // ── 宿主服务替身（全部是插件通过 ctx.get 拿到的公开服务）──────────────────
    this.approvals = {
      effectivePolicy: () => 'ask',
      request: (request) => this.hostApprovalRequest(request),
    }
    this.subagents = {
      sendMessage: (sender, targetId, content, options) => this.hostSendMessage(sender, targetId, content, options),
      // dsh-subagent/src/index.ts:312 namesOf() —— 返回 lead 起的斜杠路径；取末段才是 worker 名。
      namesOf: (agent) => {
        if (agent === this.rootAgent) return { self: 'lead' }
        const name = this.descriptorNames.get(agent?.id)
        return name === undefined ? { self: agent?.id ?? 'unknown' } : { self: `lead/${name}` }
      },
    }
    const services = {
      approval: this.approvals,
      subagents: this.subagents,
      agents: {
        get: (id) => (id === ROOT_ID ? this.rootAgent : this.workers.get(id)),
      },
      permissionPresets: { current: () => 'custom' },
    }
    const ctx = {
      on: (event, handler, onOptions) => {
        const entry = { event, handler, opts: onOptions }
        this.handlers.push(entry)
        return () => {
          const at = this.handlers.indexOf(entry)
          if (at < 0) return false
          this.handlers.splice(at, 1)
          return true
        }
      },
      get: (name) => services[name],
      logger: {
        info: (message) => this.logs.info.push(String(message)),
        warn: (message) => this.logs.warn.push(String(message)),
      },
    }
    apply(ctx, { enabled: true, relayRetryWindowMs: 1500, ...(spec.config ?? {}) })
    const entry = this.handlers.find((row) => row.event === 'approval/request')
    assert(entry !== undefined, '插件没有注册 approval/request 监听器')
    this.relay = entry.handler
  }

  /** 单调时间戳：同毫秒里的多个事件也保持严格先后，供断言直接比较。 */
  now() {
    const wall = Date.now() - this.t0
    this.lastAt = Math.max(wall, this.lastAt + 1)
    return this.lastAt
  }

  session(id) {
    const session = id === ROOT_ID ? this.rootSession : this.workers.get(id)?.session
    assert(session !== undefined, `未知会话 ${id}`)
    return session
  }

  /** 派发：先写日志，再快照遍历监听器（监听器可在回调里注销自己）。 */
  emit(sessionId, type, data = {}, options = {}) {
    const session = this.session(sessionId)
    const event = { type, data, at: this.now(), seq: session.log.length }
    session.log.push(event)
    this.trace.events.push({ session: sessionId, ...event })
    const listeners = this.handlers
      .map((row, index) => ({ row, index }))
      .filter(({ row }) => row.event === 'session/event')
    if (options.reverse === true) listeners.reverse()
    for (const { row } of listeners) row.handler(session, event, row.opts)
    return event
  }

  /**
   * 宿主 approval.request()：先复刻上游的 open-turn 守卫（在 append 之前抛），
   * 再返回一个由 `decide()` 落地或 `abort()` 拒绝的挂起 promise。
   */
  hostApprovalRequest(request) {
    const call = {
      index: this.trace.cardCalls.length + 1,
      at: this.now(),
      workerId: request?.agent?.id,
      callId: request?.callId,
      reason: request?.reason,
      status: 'guard-error',
      request,
    }
    this.trace.cardCalls.push(call)
    if (!turnOpenOf(this.rootSession)) {
      call.error = `approval.request() ${OPEN_TURN_HINT}: audit pair must be turn-enclosed`
      throw new Error(call.error)
    }
    call.status = 'pending'
    this.emit(ROOT_ID, 'approval/asked', { callId: call.callId, workerId: call.workerId })
    return new Promise((resolve, reject) => {
      call.resolveDecision = (outcome) => {
        call.status = 'decided'
        call.outcome = outcome
        call.decidedAt = this.now()
        this.emit(ROOT_ID, 'approval/decided', { callId: call.callId, outcome })
        resolve(outcome)
      }
      call.rejectDecision = (error) => {
        call.status = 'aborted'
        call.error = String(error)
        reject(error)
      }
    })
  }

  /** 兜底通知：记录一次投递，并按真实宿主形状注入 root（不自动开回合）。 */
  hostSendMessage(sender, targetId, content, options) {
    const text = (content ?? []).map((block) => block.text ?? '').join('\n')
    const notice = {
      at: this.now(),
      sender: sender?.id,
      targetId,
      text,
      terminal: text.includes('has ended'),
      options,
    }
    this.trace.notices.push(notice)
    if (this.spec.injectNotice !== false) this.injectAgentMessage(text)
    return 'message-id'
  }

  /** worker 结果回传：agent/inbox/spliced + user/message 注入（不是 assistant 角色）。 */
  injectAgentMessage(text, kind = 'agent-message') {
    const at = this.now()
    const inserted = [{
      id: `inbox-${this.trace.injections.length + 1}`,
      role: 'user',
      content: [{ type: 'text', text }],
      source: { kind },
    }]
    this.emit(ROOT_ID, 'agent/inbox/spliced', {
      target: 'next-step', start: 0, inserted,
    })
    this.emit(ROOT_ID, 'user/message', {
      role: 'user', content: inserted[0].content, source: { kind },
    })
    this.trace.injections.push({ at, kind, text })
  }

  /** 触发一次子代理的审批请求（走插件的 approval/request 瀑布）。 */
  workerRequest(workerId, payload = {}, options = {}) {
    const worker = this.workers.get(workerId)
    assert(worker !== undefined, `未知 worker ${workerId}`)
    if (options.abortable && !this.controllers.has(workerId)) {
      this.controllers.set(workerId, new AbortController())
    }
    const signal = options.abortable
      ? this.controllers.get(workerId).signal
      : payload.signal
    const request = {
      agent: worker,
      toolName: payload.toolName ?? 'bash',
      reason: payload.reason ?? 'write outside the workspace',
      callId: payload.callId,
      signal,
    }
    const state = {
      workerId, at: this.now(), request, settled: false, outcome: undefined,
      error: undefined, fallbackCalls: 0, done: undefined,
    }
    this.trace.workerRequests.push(state)
    state.done = (async () => {
      try {
        state.outcome = await this.relay(request, async () => {
          state.fallbackCalls += 1
          return 'next'
        })
      } catch (error) {
        state.error = error
      } finally {
        state.settled = true
      }
    })()
    return state
  }

  /** 让第 index 张（1-based）卡得到裁决；守卫失败的尝试不算卡。 */
  decide(index, outcome = 'allowed-once') {
    const cards = this.trace.cardCalls.filter((row) => row.status !== 'guard-error')
    const call = cards[index - 1]
    assert(call !== undefined, `没有第 ${index} 张卡（实际 ${cards.length} 张）`)
    assert(call.status === 'pending', `第 ${index} 张卡已经收尾（status=${call.status}）`)
    call.resolveDecision(outcome)
  }

  /** 逐条断言计数；失败即抛，由 runner 记录到场景结果里。 */
  check(condition, message) {
    const ok = Boolean(condition)
    this.assertions.push({ ok, message })
    if (!ok) throw new Error(message)
  }

  /** 查询辅助（断言都基于这些可复查的 trace，不用 sniff 插件内部状态）。 */
  startNotices() { return this.trace.notices.filter((n) => !n.terminal) }
  terminalNotices() { return this.trace.notices.filter((n) => n.terminal) }
  cards() { return this.trace.cardCalls.filter((c) => c.status !== 'guard-error') }
  info(fragment) { return this.logs.info.filter((line) => line.includes(fragment)) }
  lastAssistantBefore(at) {
    return this.trace.events
      .filter((e) => e.type === 'assistant/message' && e.at < at)
      .at(-1)?.data?.text
  }

  async perform(step) {
    switch (step.action) {
      case 'workerRequest':
        this.workerRequest(step.worker, step, step)
        return
      case 'turnStart':
        this.turn += 1
        this.emit(ROOT_ID, 'turn/start', { turn: this.turn }, { reverse: step.reverse === true })
        return
      case 'turnEnd':
        this.emit(ROOT_ID, 'turn/end', { turn: this.turn, reason: step.reason ?? 'complete' })
        return
      case 'assistant':
        this.emit(ROOT_ID, 'assistant/message',
          assistantEvent(this.turn, step.step ?? 1, step.text, 0))
        return
      case 'inboxResult':
        this.injectAgentMessage(step.text ?? 'worker 结果报告', step.kind ?? 'agent-message')
        return
      case 'decide':
        this.decide(step.card, step.outcome)
        return
      case 'abort': {
        const controller = this.controllers.get(step.worker)
        assert(controller !== undefined, `worker ${step.worker} 没有可中止的 signal`)
        controller.abort()
        return
      }
      case 'check':
        step.run(this)
        return
      default:
        throw new Error(`未知 action: ${step.action}`)
    }
  }

  /** 按脚本驱动一期场景；返回 trace。 */
  async run(spec = this.spec) {
    if (spec.turnOpen === true) {
      this.turn = 1
      this.emit(ROOT_ID, 'turn/start', { turn: 1 })
    } else {
      this.emit(ROOT_ID, 'turn/end', { turn: 0, reason: 'complete' })
    }
    for (const step of spec.script ?? []) {
      const wait = step.at - this.now()
      if (wait > 0) await delay(wait)
      await this.perform(step)
    }
    await Promise.race([
      Promise.all(this.trace.workerRequests.map((state) => state.done)),
      delay(spec.settleAfter ?? 500),
    ])
    return this.trace
  }
}

// ── 场景表（纯数据；每条注明现场来源） ─────────────────────────────────────────

export const SCENARIOS = [
  {
    // v5 / 第六轮+：v4 现场严格配对仅 1/4（建议 1→卡1→裁决1→建议2 之前先把后续建议
    // 全写完）。v5 把开始通知当队首凭证：卡 N 裁决之前不发 N+1 的通知。
    name: 'S1 通知延后配对环（建议→卡严格交替）',
    source: 'v5/第六轮+',
    config: { relayRetryWindowMs: 1200 },
    turnOpen: true,
    workers: ['worker-a', 'worker-b'],
    script: [
      { at: 20, action: 'workerRequest', worker: 'worker-a', toolName: 'bash', callId: 'call-a' },
      { at: 70, action: 'turnEnd' },
      { at: 100, action: 'turnStart' },
      { at: 150, action: 'assistant', text: 'advice-a' },
      { at: 210, action: 'workerRequest', worker: 'worker-b', toolName: 'bash', callId: 'call-b' },
      { at: 270, action: 'decide', card: 1, outcome: 'allowed-once' },
      { at: 300, action: 'turnEnd' },
      { at: 330, action: 'turnStart' },
      { at: 390, action: 'assistant', text: 'advice-b' },
      { at: 450, action: 'decide', card: 2, outcome: 'allowed-once' },
      { at: 500, action: 'turnEnd' },
    ],
    settleAfter: 700,
    expect(sim) {
      const notices = sim.startNotices()
      const cards = sim.cards()
      sim.check(notices.length === 2, `每请求恰一条开始通知，实际 ${notices.length}`)
      sim.check(cards.length === 2, `应恰好两张卡，实际 ${cards.length}`)
      // 卡打在根会话上（buildRelayPayload 的 agent=root），用 callId 认领 worker。
      sim.check(
        cards[0]?.callId === 'call-a' && cards[1]?.callId === 'call-b',
        `出卡顺序应为 A→B，实际 ${JSON.stringify(cards.map((c) => c.callId))}`,
      )
      // 严格交替：通知1 → 建议1 → 卡1 → 裁决1 → 通知2 → 建议2 → 卡2。
      const adviceA = sim.trace.events.find((e) => e.data?.text === 'advice-a')
      const adviceB = sim.trace.events.find((e) => e.data?.text === 'advice-b')
      sim.check(notices[0].at < adviceA.at && adviceA.at < cards[0].at,
        '通知1 → 建议1 → 卡1 的时序不成立')
      sim.check(cards[0].decidedAt < notices[1].at && notices[1].at < adviceB.at
        && adviceB.at < cards[1].at,
      '卡1 裁决 → 通知2 → 建议2 → 卡2 的时序不成立')
      sim.check(sim.lastAssistantBefore(cards[0].at) === 'advice-a',
        `卡1 的解除消息不是建议1（实际 ${sim.lastAssistantBefore(cards[0].at)}）`)
      sim.check(sim.lastAssistantBefore(cards[1].at) === 'advice-b',
        `卡2 的解除消息不是建议2（实际 ${sim.lastAssistantBefore(cards[1].at)}；v5 的关键断言）`)
      sim.check(sim.info('NOTIFY-DEFERRED').some((line) => line.includes('seq=2')),
        '第二个请求的通知必须被扣住并留 DEFERRED 日志')
      sim.check(sim.info('NOTIFY-RELEASED').some((line) => line.includes('reason=arrival')),
        '第一个请求的通知应在到达时放行')
      sim.check(sim.info('NOTIFY-RELEASED').some((line) => line.includes('seq=2')
        && line.includes('reason=after-decide')),
      '第二个请求的通知应在卡1裁决后放行')
      sim.check(sim.info('MULTITASK-APPROVAL-REPLAY-WAIT-MSG').length === 2,
        '两张卡都应走 assistant/message 解除路径')
      sim.check(sim.terminalNotices().length === 0, '正常裁决不该有终局通知')
    },
  },
  {
    // v4 / 第六轮（F2）：现场 B/C 因微任务唤醒顺序倒置出卡 A→C→B；v4 的 arrivalSeq
    // 让「到达序 = 出卡序」。本场景故意把 turn/start 的监听器按倒序派发来驱动乱序。
    name: 'S2 到达序 FIFO（唤醒微任务乱序不改出卡序）',
    source: 'v4/第六轮',
    config: { relayRetryWindowMs: 1500 },
    turnOpen: false,
    workers: ['worker-a', 'worker-b', 'worker-c'],
    script: [
      { at: 20, action: 'workerRequest', worker: 'worker-a', callId: 'call-a' },
      { at: 40, action: 'workerRequest', worker: 'worker-b', callId: 'call-b' },
      { at: 60, action: 'workerRequest', worker: 'worker-c', callId: 'call-c' },
      { at: 100, action: 'turnStart', reverse: true },
      { at: 150, action: 'assistant', text: 'advice-a' },
      { at: 200, action: 'decide', card: 1 },
      { at: 240, action: 'assistant', text: 'advice-b' },
      { at: 290, action: 'decide', card: 2 },
      { at: 330, action: 'assistant', text: 'advice-c' },
      { at: 380, action: 'decide', card: 3 },
      { at: 420, action: 'turnEnd' },
    ],
    settleAfter: 700,
    expect(sim) {
      const cards = sim.cards()
      sim.check(cards.length === 3, `应恰好三张卡，实际 ${cards.length}`)
      sim.check(
        JSON.stringify(cards.map((c) => c.callId)) === JSON.stringify(['call-a', 'call-b', 'call-c']),
        `出卡序必须等于到达序，实际 ${JSON.stringify(cards.map((c) => c.callId))}`,
      )
      const seqs = sim.info('MULTITASK-APPROVAL-QUEUE-ENTER')
        .map((line) => Number(/seq=(\d+)/.exec(line)?.[1]))
      // 首转呈按到达序 1,2,3；唤醒重放被故意反转成 3,2,1 —— 竞态确实被驱动了，
      // 但入队按 arrivalSeq 插入，出卡仍是 A→B→C（上一条断言）。
      sim.check(JSON.stringify(seqs) === JSON.stringify([1, 2, 3, 3, 2, 1]),
        `应观测到「到达序 1,2,3 + 乱序重入队 3,2,1」，实际 ${JSON.stringify(seqs)}`)
      for (const [index, text] of ['advice-a', 'advice-b', 'advice-c'].entries()) {
        sim.check(sim.lastAssistantBefore(cards[index].at) === text,
          `第 ${index + 1} 张卡应被 ${text} 解除，实际 ${sim.lastAssistantBefore(cards[index].at)}`)
      }
      sim.check(sim.info('MULTITASK-APPROVAL-REPLAY-WAIT-MSG').length === 3,
        '三张卡都应走 assistant/message 解除')
    },
  },
  {
    // v3/v4 / 第四轮：已知设计边界（不是期望行为）——等待只认「本闸开始后根会话
    // 下一条 assistant/message」，长回合里任何一段叙述都会解除。断言现行为。
    name: 'S3 叙述解锁边界（第一段叙述即解锁）',
    source: 'v3/v4/第四轮',
    config: { relayRetryWindowMs: 1500 },
    turnOpen: false,
    workers: ['worker-a'],
    script: [
      { at: 20, action: 'workerRequest', worker: 'worker-a', callId: 'call-a' },
      { at: 80, action: 'turnStart' },
      { at: 120, action: 'assistant', text: 'narrative-1' },
      { at: 160, action: 'assistant', text: 'narrative-2' },
      { at: 200, action: 'assistant', text: 'narrative-3' },
      { at: 240, action: 'decide', card: 1 },
      { at: 280, action: 'turnEnd' },
    ],
    settleAfter: 500,
    expect(sim) {
      const cards = sim.cards()
      sim.check(cards.length === 1, `应恰好一张卡，实际 ${cards.length}`)
      const n2 = sim.trace.events.find((e) => e.data?.text === 'narrative-2')
      sim.check(cards[0].at < n2.at,
        '现行为：卡在第一段叙述后即弹出（不会等到专门的审批建议）')
      sim.check(sim.lastAssistantBefore(cards[0].at) === 'narrative-1',
        `解除消息应是第一段叙述，实际 ${sim.lastAssistantBefore(cards[0].at)}`)
      sim.check(sim.info('MULTITASK-APPROVAL-REPLAY-WAIT-MSG').length === 1,
        '叙述同样走 MSG 解除路径')
    },
  },
  {
    // 第五轮：worker 结果回传是 agent/inbox/spliced → user/message 注入，不满足等待
    // 过滤；真正解除的是协调者对回传的确认（assistant/message）。断言现行为。
    name: 'S4 结果回传不解除等待、协调者确认解除',
    source: '第五轮',
    config: { relayRetryWindowMs: 1500 },
    turnOpen: false,
    workers: ['worker-a'],
    script: [
      { at: 20, action: 'workerRequest', worker: 'worker-a', callId: 'call-a' },
      { at: 80, action: 'turnStart' },
      { at: 120, action: 'inboxResult', text: 'worker A 的结果报告' },
      { at: 150, action: 'check', run(sim) {
        sim.check(sim.cards().length === 0, 'agent/inbox/spliced 注入不该直接出卡')
      } },
      { at: 200, action: 'assistant', text: 'worker A 已完成，我确认结果' },
      { at: 240, action: 'decide', card: 1 },
      { at: 280, action: 'turnEnd' },
    ],
    settleAfter: 500,
    expect(sim) {
      const cards = sim.cards()
      sim.check(cards.length === 1, `应恰好一张卡，实际 ${cards.length}`)
      const splice = sim.trace.events.find((e) => e.type === 'agent/inbox/spliced')
      const injected = sim.trace.events.find((e) => e.type === 'user/message')
      const confirm = sim.trace.events.find((e) => e.data?.text === 'worker A 已完成，我确认结果')
      sim.check(splice?.data?.inserted?.[0]?.source?.kind === 'agent-message',
        '回传必须是 agent/inbox/spliced 且 source.kind=agent-message')
      sim.check(injected?.data?.source?.kind === 'agent-message',
        '注入必须是 user/message 且 source.kind=agent-message')
      sim.check(splice.at < confirm.at && confirm.at < cards[0].at,
        '卡必须等协调者确认消息，不能跟在结果注入之后')
      sim.check(sim.info('MULTITASK-APPROVAL-REPLAY-WAIT-MSG').length === 1,
        '只有 assistant/message 触发一次 MSG 解除')
    },
  },
  {
    // 第五轮（第六轮复核）：4 请求（含同一 worker 的 echo 重发）各有完整生命周期，
    // 每请求恰好一条开始通知，不双发、不漏发、不串卡。
    name: 'S5 通知防双发/防漏发（4 请求含 echo 重发）',
    source: '第五轮',
    config: { relayRetryWindowMs: 1500 },
    turnOpen: false,
    workers: ['worker-a', 'worker-b', 'worker-c'],
    script: [
      { at: 20, action: 'workerRequest', worker: 'worker-a', callId: 'call-a' },
      { at: 40, action: 'workerRequest', worker: 'worker-b', callId: 'call-b' },
      { at: 60, action: 'workerRequest', worker: 'worker-c', callId: 'call-c' },
      // 同一 worker 自发重发（现场 B4 echo），独立 callId + 独立请求。
      { at: 80, action: 'workerRequest', worker: 'worker-b', callId: 'call-echo' },
      { at: 100, action: 'turnStart' },
      { at: 140, action: 'assistant', text: 'advice-a' },
      { at: 180, action: 'decide', card: 1 },
      { at: 220, action: 'assistant', text: 'advice-b' },
      { at: 260, action: 'decide', card: 2 },
      { at: 300, action: 'assistant', text: 'advice-c' },
      { at: 340, action: 'decide', card: 3 },
      { at: 380, action: 'assistant', text: 'advice-echo' },
      { at: 420, action: 'decide', card: 4 },
      { at: 460, action: 'turnEnd' },
    ],
    settleAfter: 700,
    expect(sim) {
      const notices = sim.startNotices()
      const cards = sim.cards()
      sim.check(notices.length === 4, `4 请求应有 4 条开始通知，实际 ${notices.length}`)
      const seqs = sim.info('MULTITASK-APPROVAL-NOTIFY-RELEASED')
        .map((line) => Number(/seq=(\d+)/.exec(line)?.[1]))
      sim.check(JSON.stringify(seqs) === JSON.stringify([1, 2, 3, 4]),
        `每条通知各放行一次（seq 1..4），实际 ${JSON.stringify(seqs)}`)
      // v5 修复后：parked 路径的通知记录跨 park 保留，直到该请求的卡被裁决才摘除。
      // 因此只有 seq=1 到达即发，seq=2..4 先扣住、各在前一张卡裁决后放行一次。
      sim.check(sim.info('MULTITASK-APPROVAL-NOTIFY-DEFERRED').length === 3,
        'batch 到达的另外三条请求应各留一条 DEFERRED 记录')
      for (const seq of [2, 3, 4]) {
        sim.check(sim.info('MULTITASK-APPROVAL-NOTIFY-DEFERRED').some((line) => line.includes(`seq=${seq}`)),
          `第 ${seq} 条通知应被扣住`)
        sim.check(sim.info('MULTITASK-APPROVAL-NOTIFY-RELEASED').some((line) => line.includes(`seq=${seq}`)
          && line.includes('reason=after-decide')),
        `第 ${seq} 条通知应在前一张卡裁决后放行`)
      }
      sim.check(sim.info('MULTITASK-APPROVAL-NOTIFY-RELEASED').some((line) => line.includes('seq=1')
        && line.includes('reason=arrival')), '第 1 条通知应到达即发')
      for (const [index, text] of ['advice-a', 'advice-b', 'advice-c', 'advice-echo'].entries()) {
        sim.check(sim.lastAssistantBefore(cards[index].at) === text,
          `第 ${index + 1} 张卡应由自己的 ${text} 解除`)
        if (notices[index + 1] !== undefined) {
          sim.check(cards[index].decidedAt < notices[index + 1].at,
            `卡 ${index + 1} 裁决后才应有通知 ${index + 2}`)
        }
      }
      sim.check(cards.length === 4, `应恰好四张卡，实际 ${cards.length}`)
      sim.check(JSON.stringify(cards.map((c) => c.callId)) ===
        JSON.stringify(['call-a', 'call-b', 'call-c', 'call-echo']),
      `四张卡应逐请求独立，实际 ${JSON.stringify(cards.map((c) => c.callId))}`)
      sim.check(cards.every((c) => c.status === 'decided'), '四张卡都应各自裁决')
      sim.check(sim.info('MULTITASK-APPROVAL-REPLAY-WAIT-START').length === 4
        && sim.info('MULTITASK-APPROVAL-REPLAY-WAIT-MSG').length === 4,
      '每条请求都应有独立的等待生命周期（START + MSG 各 4）')
      sim.check(sim.terminalNotices().length === 0, '全部裁决后不该有终局通知')
      sim.check(sim.trace.workerRequests.every((state) => state.outcome === 'allowed-once'
        && state.fallbackCalls === 0),
      '四条 worker 请求都应各自拿到裁决、没有回落 next()')
    },
  },
  {
    // 差异探针（第六轮 r6 现场形态）：协调者在第一张卡裁决前就把后续建议全写完。
    // v5 修复后通知延后覆盖 parked 路径：后三条通知被扣到各自前一张卡裁决后才发，
    // 早写的建议因此被空耗，真正的解除消息只能是裁决后新写的那一条。
    name: 'S5b r6 式提前建议（parked 路径同样延后）',
    source: 'v5 修复后 / 第六轮差异探针',
    config: { relayRetryWindowMs: 1500 },
    turnOpen: false,
    workers: ['worker-a', 'worker-b', 'worker-c'],
    script: [
      { at: 20, action: 'workerRequest', worker: 'worker-a', callId: 'call-a' },
      { at: 40, action: 'workerRequest', worker: 'worker-b', callId: 'call-b' },
      { at: 60, action: 'workerRequest', worker: 'worker-c', callId: 'call-c' },
      { at: 80, action: 'workerRequest', worker: 'worker-b', callId: 'call-echo' },
      { at: 100, action: 'turnStart' },
      { at: 140, action: 'assistant', text: 'advice-a' },
      // 卡1 仍待裁决时就把后三条建议写完（现场 r6 的写法）。
      { at: 150, action: 'assistant', text: 'advice-b' },
      { at: 160, action: 'assistant', text: 'advice-c' },
      { at: 170, action: 'assistant', text: 'advice-echo' },
      { at: 180, action: 'decide', card: 1 },
      { at: 220, action: 'assistant', text: 'advice-b-late' },
      { at: 260, action: 'decide', card: 2 },
      { at: 300, action: 'assistant', text: 'advice-c-late' },
      { at: 340, action: 'decide', card: 3 },
      { at: 380, action: 'assistant', text: 'advice-echo-late' },
      { at: 420, action: 'decide', card: 4 },
      { at: 460, action: 'turnEnd' },
    ],
    settleAfter: 700,
    expect(sim) {
      const cards = sim.cards()
      sim.check(JSON.stringify(cards.map((c) => c.callId)) ===
        JSON.stringify(['call-a', 'call-b', 'call-c', 'call-echo']),
      '即使建议错位，卡序仍应是到达序')
      sim.check(sim.startNotices().length === 4, `4 请求仍各一条通知，实际 ${sim.startNotices().length}`)
      sim.check(sim.info('MULTITASK-APPROVAL-NOTIFY-DEFERRED').length === 3,
        `parked 路径后三条通知应被扣住，实际 ${sim.info('MULTITASK-APPROVAL-NOTIFY-DEFERRED').length} 条 DEFERRED`)
      for (const seq of [2, 3, 4]) {
        sim.check(sim.info('MULTITASK-APPROVAL-NOTIFY-RELEASED').some((line) => line.includes(`seq=${seq}`)
          && line.includes('reason=after-decide')),
        `第 ${seq} 条通知应在前一张卡裁决后放行`)
      }
      sim.check(sim.lastAssistantBefore(cards[0].at) === 'advice-a',
        '卡1 仍由第一条建议解除')
      // 后三条早写建议被空耗：解除卡的是裁决后新写的消息，而不是它们自己。
      sim.check(sim.lastAssistantBefore(cards[1].at) === 'advice-b-late',
        `卡2 应被新消息解除，实际 ${sim.lastAssistantBefore(cards[1].at)}`)
      sim.check(sim.lastAssistantBefore(cards[2].at) === 'advice-c-late',
        `卡3 应被新消息解除，实际 ${sim.lastAssistantBefore(cards[2].at)}`)
      sim.check(sim.lastAssistantBefore(cards[3].at) === 'advice-echo-late',
        `卡4 应被新消息解除，实际 ${sim.lastAssistantBefore(cards[3].at)}`)
    },
  },
  {
    // 多轮（第三至第六轮共同机制）：turn/end 无消息 ⇒ 无卡收尾（重放无代价重挂），
    // attempts 退还，下一回合才是卡。
    name: 'S6a turn/end 无消息收尾（无卡重挂）',
    source: '多轮',
    config: { relayRetryWindowMs: 1500 },
    turnOpen: false,
    workers: ['worker-a'],
    script: [
      { at: 20, action: 'workerRequest', worker: 'worker-a', callId: 'call-a' },
      { at: 80, action: 'turnStart' },
      { at: 120, action: 'turnEnd' },
      { at: 150, action: 'check', run(sim) {
        sim.check(sim.cards().length === 0, '回合关了且没有消息时不该出卡')
      } },
      { at: 200, action: 'turnStart' },
      { at: 240, action: 'assistant', text: 'advice-a' },
      { at: 280, action: 'decide', card: 1 },
      { at: 320, action: 'turnEnd' },
    ],
    settleAfter: 500,
    expect(sim) {
      const cards = sim.cards()
      sim.check(cards.length === 1, `重挂后应恰好一张卡，实际 ${cards.length}`)
      sim.check(sim.lastAssistantBefore(cards[0].at) === 'advice-a',
        '重挂后的卡应由下一回合的建议解除')
      sim.check(sim.info('MULTITASK-APPROVAL-REPLAY-WAIT-TURNEND').length >= 1,
        '无消息收尾必须留 REPLAY-WAIT-TURNEND 日志')
      sim.check(sim.info('PARK-EXIT reason=turn-closed-again').length >= 1,
        '无代价重挂必须留 turn-closed-again 收尾（attempts 退还）')
      sim.check(sim.terminalNotices().length === 0, '无卡收尾不该发终局通知')
      sim.check(sim.info('MULTITASK-APPROVAL-RELAY-RETRY-FAILED reason=window-elapsed').length === 0,
        '还没到 deadline，不该按窗口耗尽收尾')
    },
  },
  {
    // 多轮：直接路径（到达时回合开着）= 通知 + park，等当前回合结束后再等下一条建议。
    name: 'S6b 直接路径通知 + park（当前回合先关）',
    source: '多轮',
    config: { relayRetryWindowMs: 1500 },
    turnOpen: true,
    workers: ['worker-a'],
    script: [
      { at: 20, action: 'workerRequest', worker: 'worker-a', callId: 'call-a' },
      { at: 80, action: 'turnEnd' },
      { at: 120, action: 'turnStart' },
      { at: 130, action: 'check', run(sim) {
        sim.check(sim.cards().length === 0, '当前回合结束后、建议到来前不该出卡')
      } },
      { at: 160, action: 'assistant', text: 'advice-a' },
      { at: 200, action: 'decide', card: 1 },
      { at: 240, action: 'turnEnd' },
    ],
    settleAfter: 500,
    expect(sim) {
      const cards = sim.cards()
      const end = sim.trace.events.find((e) => e.type === 'turn/end')
      sim.check(cards.length === 1, `应恰好一张卡，实际 ${cards.length}`)
      sim.check(sim.startNotices()[0]?.at < end.at,
        '直接路径的通知应在当前回合关闭之前发出')
      sim.check(sim.info('PARK-WAKE reason=current-turn-turn-end').length === 1,
        '直接路径应记录 current-turn-turn-end 唤醒')
      sim.check(sim.lastAssistantBefore(cards[0].at) === 'advice-a',
        '卡应由下一回合的建议解除')
      sim.check(sim.info('MULTITASK-APPROVAL-REPLAY-WAIT-TURNEND').length === 0,
        '这一支有建议，不该走无卡收尾')
    },
  },
  {
    // 多轮：等待窗口内始终没有消息 ⇒ deadline 终局通知恰好一次，随后 fail-closed 回落。
    name: 'S6c deadline 终局通知一次',
    source: '多轮',
    config: { relayRetryWindowMs: 400 },
    turnOpen: false,
    workers: ['worker-a'],
    script: [
      { at: 20, action: 'workerRequest', worker: 'worker-a', callId: 'call-a' },
      { at: 80, action: 'turnStart' },
    ],
    settleAfter: 900,
    expect(sim) {
      sim.check(sim.cards().length === 0, 'deadline 之前没有消息，不该出卡')
      sim.check(sim.startNotices().length === 1, '开始通知恰好一条')
      sim.check(sim.terminalNotices().length === 1,
        `终局通知必须恰好一条，实际 ${sim.terminalNotices().length}`)
      sim.check(sim.info('MULTITASK-APPROVAL-RELAY-RETRY-FAILED reason=window-elapsed').length === 1,
        '窗口耗尽要留一条可 grep 的 FAILED')
      sim.check(sim.trace.workerRequests[0]?.fallbackCalls === 1,
        'deadline 后应 fail-closed 回落 next()')
      sim.check(sim.info('MULTITASK-APPROVAL-REPLAY-WAIT-MSG').length === 0,
        '没有消息就不该有 MSG 解除')
    },
  },
  {
    // 多轮：等待期间 abort（模拟协调者打断 worker 调用）⇒ fail-closed 回落、不出卡、
    // 不发终局通知。同时验证模拟器的 abort 脚本能力。
    name: 'S6d 等待中 abort：fail-closed 无卡收尾',
    source: '多轮',
    config: { relayRetryWindowMs: 1500 },
    turnOpen: false,
    workers: ['worker-a'],
    script: [
      { at: 20, action: 'workerRequest', worker: 'worker-a', callId: 'call-a', abortable: true },
      { at: 80, action: 'turnStart' },
      { at: 120, action: 'abort', worker: 'worker-a' },
      { at: 160, action: 'check', run(sim) {
        sim.check(sim.cards().length === 0, '被中止的请求不该再出卡')
      } },
    ],
    settleAfter: 500,
    expect(sim) {
      sim.check(sim.cards().length === 0, `应没有卡，实际 ${sim.cards().length}`)
      sim.check(sim.info('MULTITASK-APPROVAL-REPLAY-WAIT-ABORT').length === 1,
        '等待闸应记录 ABORT 收尾')
      sim.check(sim.info('MULTITASK-APPROVAL-QUEUE-EXIT').some((line) => line.includes('reason=aborted'))
        && sim.info('MULTITASK-APPROVAL-RELAY-RETRY-SKIPPED reason=queue-aborted').length === 1,
      '排队门应以 aborted 收尾并 fail-closed 回落')
      sim.check(sim.terminalNotices().length === 0, 'abort 不该发终局通知')
      sim.check(sim.trace.workerRequests[0]?.fallbackCalls === 1,
        '被中止的请求应退回 next()')
    },
  },
  {
    // 开关：relayReplayMessageWaitMs=0 ⇒ 全链路退回 v1（回合开即出卡、无等待闸、
    // 通知到达即发；回合关则通知 + park，唤醒即出卡，不需要建议）。
    name: 'S7 relayReplayMessageWaitMs=0 全链路 v1 行为',
    source: '开关',
    config: { relayReplayMessageWaitMs: 0, relayRetryWindowMs: 1500 },
    turnOpen: true,
    workers: ['worker-a', 'worker-b'],
    script: [
      { at: 20, action: 'workerRequest', worker: 'worker-a', callId: 'call-a' },
      { at: 100, action: 'check', run(sim) {
        sim.check(sim.cards().length === 1, 'v1 行为：回合开时请求一到就出卡')
      } },
      { at: 140, action: 'decide', card: 1 },
      { at: 160, action: 'turnEnd' },
      { at: 200, action: 'workerRequest', worker: 'worker-b', callId: 'call-b' },
      { at: 260, action: 'check', run(sim) {
        sim.check(sim.cards().length === 1, '回合关时先 park，不该有卡')
        sim.check(sim.startNotices().length === 2, '两个请求的通知都到达即发')
      } },
      { at: 300, action: 'turnStart' },
      { at: 340, action: 'check', run(sim) {
        sim.check(sim.cards().length === 2, 'v1 行为：唤醒即出卡，不等 assistant/message')
      } },
      { at: 380, action: 'decide', card: 2 },
      { at: 420, action: 'turnEnd' },
    ],
    settleAfter: 500,
    expect(sim) {
      sim.check(sim.info('MULTITASK-APPROVAL-REPLAY-WAIT-').length === 0,
        `开关关闭时不该有任何 REPLAY-WAIT 日志，实际 ${sim.info('MULTITASK-APPROVAL-REPLAY-WAIT-').length}`)
      sim.check(sim.info('MULTITASK-APPROVAL-NOTIFY-DEFERRED').length === 0,
        '开关关闭时不该有通知延后')
      const cards = sim.cards()
      sim.check(cards.length === 2, `应恰好两张卡，实际 ${cards.length}`)
      sim.check(JSON.stringify(cards.map((c) => c.callId)) === JSON.stringify(['call-a', 'call-b']),
        'v1 行为也应保持先到先出卡')
      sim.check(sim.trace.events.every((e) => e.type !== 'assistant/message'),
        '本场景没有任何协调者消息；出卡不能依赖消息')
      sim.check(sim.terminalNotices().length === 0, 'v1 路径正常收尾不该有终局通知')
    },
  },
  {
    // S8（v5 缺口）：回合关着批量到达 4 个请求时，通知也必须按「对话环队首」逐个放行。
    // 修复前 v5 在首次 guard-error 的 finally 里就摘掉了通知记录，4 条通知全部到达即发；
    // 修复后只有第 1 条到达即发，其余等到各自前一张卡裁决才发，严格 1:1 交替。
    name: 'S8 关闭回合批量到达：4 请求通知延后与 1:1 严格配对',
    source: 'v5 缺口 / 本轮修复',
    config: { relayRetryWindowMs: 2500 },
    turnOpen: false,
    workers: ['worker-a', 'worker-b', 'worker-c'],
    script: [
      { at: 20, action: 'workerRequest', worker: 'worker-a', callId: 'call-a' },
      { at: 40, action: 'workerRequest', worker: 'worker-b', callId: 'call-b' },
      { at: 60, action: 'workerRequest', worker: 'worker-c', callId: 'call-c' },
      { at: 80, action: 'workerRequest', worker: 'worker-b', callId: 'call-echo' },
      { at: 100, action: 'check', run(sim) {
        sim.check(sim.startNotices().length === 1,
          `首卡待裁决时只应发出第 1 条通知，实际 ${sim.startNotices().length}`)
        sim.check(sim.cards().length === 0, '回合关着到达不该有卡')
      } },
      { at: 120, action: 'turnStart' },
      { at: 160, action: 'assistant', text: 'advice-a' },
      { at: 200, action: 'check', run(sim) {
        sim.check(sim.cards().length === 1, '只有队首出卡')
        sim.check(sim.lastAssistantBefore(sim.cards()[0].at) === 'advice-a', '卡1 由建议1解除')
      } },
      { at: 220, action: 'decide', card: 1 },
      { at: 240, action: 'check', run(sim) {
        sim.check(sim.startNotices().length === 2,
          `卡1裁决后只补发第 2 条通知，实际 ${sim.startNotices().length}`)
      } },
      { at: 250, action: 'turnEnd' },
      { at: 280, action: 'turnStart' },
      { at: 320, action: 'assistant', text: 'advice-b' },
      { at: 360, action: 'check', run(sim) {
        sim.check(sim.cards().length === 2 && sim.cards()[1].callId === 'call-b', '第二张卡属于 worker-b')
        sim.check(sim.lastAssistantBefore(sim.cards()[1].at) === 'advice-b', '卡2 由建议2解除')
      } },
      { at: 380, action: 'decide', card: 2 },
      { at: 400, action: 'check', run(sim) {
        sim.check(sim.startNotices().length === 3,
          `卡2裁决后只补发第 3 条通知，实际 ${sim.startNotices().length}`)
      } },
      { at: 410, action: 'turnEnd' },
      { at: 440, action: 'turnStart' },
      { at: 480, action: 'assistant', text: 'advice-c' },
      { at: 520, action: 'check', run(sim) {
        sim.check(sim.cards().length === 3 && sim.cards()[2].callId === 'call-c', '第三张卡属于 worker-c')
        sim.check(sim.lastAssistantBefore(sim.cards()[2].at) === 'advice-c', '卡3 由建议3解除')
      } },
      { at: 540, action: 'decide', card: 3 },
      { at: 560, action: 'check', run(sim) {
        sim.check(sim.startNotices().length === 4,
          `卡3裁决后只补发第 4 条通知，实际 ${sim.startNotices().length}`)
      } },
      { at: 570, action: 'turnEnd' },
      { at: 600, action: 'turnStart' },
      { at: 640, action: 'assistant', text: 'advice-echo' },
      { at: 680, action: 'check', run(sim) {
        sim.check(sim.cards().length === 4 && sim.cards()[3].callId === 'call-echo', '第四张卡属于 echo 重发')
        sim.check(sim.lastAssistantBefore(sim.cards()[3].at) === 'advice-echo', '卡4 由建议4解除')
      } },
      { at: 700, action: 'decide', card: 4 },
      { at: 740, action: 'turnEnd' },
    ],
    settleAfter: 900,
    expect(sim) {
      const notices = sim.startNotices()
      const cards = sim.cards()
      sim.check(notices.length === 4, `每请求恰一条开始通知，实际 ${notices.length}`)
      sim.check(cards.length === 4, `应恰好四张卡，实际 ${cards.length}`)
      sim.check(JSON.stringify(cards.map((c) => c.callId)) ===
        JSON.stringify(['call-a', 'call-b', 'call-c', 'call-echo']),
      `卡序必须等于到达序，实际 ${JSON.stringify(cards.map((c) => c.callId))}`)
      for (const [index, text] of ['advice-a', 'advice-b', 'advice-c', 'advice-echo'].entries()) {
        const advice = sim.trace.events.find((e) => e.data?.text === text)
        sim.check(notices[index].at < advice.at && advice.at < cards[index].at,
          `第 ${index + 1} 条通知 → 建议 → 卡的时序不成立`)
        if (notices[index + 1] !== undefined) {
          sim.check(cards[index].decidedAt < notices[index + 1].at,
            `卡 ${index + 1} 裁决后才应有通知 ${index + 2}（严格交替）`)
        }
      }
      sim.check(sim.info('MULTITASK-APPROVAL-NOTIFY-RELEASED').some((line) => line.includes('seq=1')
        && line.includes('reason=arrival')), '第 1 条通知应到达即发')
      for (const seq of [2, 3, 4]) {
        sim.check(sim.info('MULTITASK-APPROVAL-NOTIFY-DEFERRED').some((line) => line.includes(`seq=${seq}`)),
          `第 ${seq} 条通知应留下 DEFERRED 日志`)
        sim.check(sim.info('MULTITASK-APPROVAL-NOTIFY-RELEASED').some((line) => line.includes(`seq=${seq}`)
          && line.includes('reason=after-decide')),
        `第 ${seq} 条通知应在前一张卡裁决后放行`)
      }
      sim.check(sim.info('MULTITASK-APPROVAL-REPLAY-WAIT-MSG').length === 4,
        '四张卡都应走 assistant/message 解除')
      sim.check(sim.terminalNotices().length === 0, '正常裁决不该有终局通知')
      sim.check(sim.trace.workerRequests.every((state) => state.outcome === 'allowed-once'
        && state.fallbackCalls === 0), '四条请求都应各自拿到裁决、没有回落 next()')
    },
  },
  {
    // 第七轮现场缺陷：交错到达（不是 S8 的批量到达）—— B 先到、通知即发、卡待裁决时
    // A 才到。放行条件必须看「有没有更小 arrivalSeq 的非终局请求」，不能只看
    // 「有没有未通知的前置」。同时钉住卡面身份（worker 名 + 命令摘要），避免误拒。
    name: 'S9 交错到达：待裁决卡的前置未终局则后到通知被扣 + 卡面身份',
    source: '第七轮现场 / 本轮修复',
    config: { relayRetryWindowMs: 2500 },
    turnOpen: true,
    workers: ['worker-b', 'worker-a'],
    script: [
      { at: 20, action: 'workerRequest', worker: 'worker-b', toolName: 'bash',
        callId: 'call-b', reason: 'rm -rf /Users/sugar/dsh-gate-test-b' },
      { at: 40, action: 'turnEnd' },
      { at: 60, action: 'turnStart' },
      { at: 80, action: 'assistant', text: 'advice-b' },
      { at: 100, action: 'check', run(sim) {
        sim.check(sim.startNotices().length === 1,
          `B 到达即发 1 条通知，实际 ${sim.startNotices().length}`)
        sim.check(sim.cards().length === 1 && sim.cards()[0].status === 'pending',
          'B 卡应已展示且待裁决')
      } },
      // 关键交错点：B 卡未点时 A 才到达。
      { at: 120, action: 'workerRequest', worker: 'worker-a', toolName: 'bash',
        callId: 'call-a', reason: 'rm -rf /Users/sugar/dsh-gate-test-a' },
      { at: 150, action: 'check', run(sim) {
        sim.check(sim.startNotices().length === 1,
          `A 到达时 B 卡未裁决，A 通知必须被扣住（应仍为 1 条，实际 ${sim.startNotices().length}）`)
        sim.check(sim.info('NOTIFY-DEFERRED').some((line) => line.includes('seq=2')),
          'A 的通知应留 DEFERRED 日志（交错到达被扣）')
      } },
      { at: 180, action: 'decide', card: 1 },
      { at: 210, action: 'check', run(sim) {
        sim.check(sim.startNotices().length === 2,
          `B 裁决后 A 通知才放行（应为 2 条，实际 ${sim.startNotices().length}）`)
        sim.check(sim.info('NOTIFY-RELEASED').some((line) => line.includes('seq=2')
          && line.includes('reason=after-decide')),
        'A 通知应在 B 裁决后以 after-decide 放行')
      } },
      { at: 230, action: 'turnEnd' },
      { at: 260, action: 'turnStart' },
      { at: 290, action: 'assistant', text: 'advice-a' },
      { at: 330, action: 'check', run(sim) {
        sim.check(sim.cards().length === 2 && sim.cards()[1].callId === 'call-a',
          '第二张卡属于后到的 worker-a')
      } },
      { at: 360, action: 'decide', card: 2 },
      { at: 390, action: 'turnEnd' },
    ],
    settleAfter: 700,
    expect(sim) {
      const notices = sim.startNotices()
      const cards = sim.cards()
      sim.check(notices.length === 2, `每请求恰一条通知，实际 ${notices.length}`)
      sim.check(cards.length === 2, `应恰好两张卡，实际 ${cards.length}`)
      sim.check(JSON.stringify(cards.map((c) => c.callId)) === JSON.stringify(['call-b', 'call-a']),
        `卡序必须为 B→A，实际 ${JSON.stringify(cards.map((c) => c.callId))}`)
      sim.check(notices[0].at < cards[0].decidedAt && cards[0].decidedAt < notices[1].at,
        'A 通知必须在 B 卡裁决之后才发出（交错到达不得提前放行）')
      sim.check(sim.info('NOTIFY-RELEASED').some((line) => line.includes('seq=2')
        && line.includes('reason=arrival')) === false,
      'A 通知不得在到达时以 arrival 提前放行')
      // S10：卡面身份形状断言。宿主渲染契约（只读源码实测）：
      //   ApprovalPanel.tsx:11,14 → 正面 title = displayReason 经 resolveReason 解析，否则 reason；
      //   dsh-client-locale/src/client/index.ts:215-221 → resolveText 支持纯字符串与 {en,zh,...} 翻译映射；
      //   dsh-sandbox/src/locales.ts:49 → 宿主自身 escalationDisplayReason 也是 {en,zh,...}。
      // 所以合法形状是 reason: string + displayReason: {en:string, zh:string}，身份必须在该对象两语言的**开头**。
      // ⚠️ 本替身不渲染卡面：这里只断言 payload 形状，真实卡面需用户重启后目视核对。
      const expected = [
        { callId: 'call-b', worker: 'gate-b8', command: 'rm -rf /Users/sugar/dsh-gate-test-b' },
        { callId: 'call-a', worker: 'gate-a8', command: 'rm -rf /Users/sugar/dsh-gate-test-a' },
      ]
      for (const { callId, worker, command } of expected) {
        const card = cards.find((c) => c.callId === callId)
        sim.check(card !== undefined, `缺少 callId=${callId} 的卡`)
        const reason = card?.request?.reason
        const display = card?.request?.displayReason
        const identity = `${worker} · ${command}`
        // v6/v7 把身份写成 session id 前 8 位（a63e8561），用户看到的是「不知道哪个 worker」：
        // 必须是 subagents.namesOf(agent).self 的末段（descriptor 名），如 gate-b8。
        sim.check(typeof reason === 'string' && reason.includes(identity),
          `reason 必须是字符串且带 descriptor 身份（${callId}），实际 ${reason}`)
        sim.check(typeof display === 'object' && display !== null && !Array.isArray(display),
          `displayReason 必须是 locale 对象 {en,zh}（${callId}），实际 ${JSON.stringify(display)}`)
        sim.check(typeof display?.en === 'string' && display.en.startsWith(identity),
          `displayReason.en 必须以「worker 名 · 命令摘要」开头（${callId}），实际 ${display?.en}`)
        sim.check(typeof display?.zh === 'string' && display.zh.startsWith(identity),
          `displayReason.zh 必须以「worker 名 · 命令摘要」开头（${callId}），实际 ${display?.zh}`)
      }
      sim.check(sim.terminalNotices().length === 0, '正常裁决不该有终局通知')
    },
  },
  {
    // 第七轮现场的精确交错（S9 的盲区）：B 的通知到达即发、但卡**还没展示**（协调者
    // 没回应、回合先关了）；A 在这个空窗到达。此时 deferredCardPending 为假，唯一能
    // 扣住 A 的是「B 的通知已发、请求仍未终局」这条生命周期事实。v6 把「队首记录还
    // 在不在 / 是不是 deferred」当凭证，现场据此提前放行了 A。
    name: 'S9b 通知已发但卡未展示时的交错到达（现场精确时序）',
    source: '第七轮现场 / v7 放行条件',
    config: { relayRetryWindowMs: 2500 },
    turnOpen: true,
    workers: ['worker-b', 'worker-a'],
    script: [
      { at: 20, action: 'workerRequest', worker: 'worker-b', toolName: 'bash',
        callId: 'call-b', reason: 'rm -rf /Users/sugar/dsh-gate-test-b' },
      { at: 50, action: 'check', run(sim) {
        sim.check(sim.startNotices().length === 1,
          `B 到达即发 1 条通知，实际 ${sim.startNotices().length}`)
        sim.check(sim.cards().length === 0, 'B 的卡尚未展示（协调者还没回应）')
      } },
      // 回合在 B 出卡之前先关：B 已发通知、未出卡、未终局。
      { at: 70, action: 'turnEnd' },
      { at: 90, action: 'workerRequest', worker: 'worker-a', toolName: 'bash',
        callId: 'call-a', reason: 'rm -rf /Users/sugar/dsh-gate-test-a' },
      { at: 125, action: 'check', run(sim) {
        sim.check(sim.startNotices().length === 1,
          `A 到达时 B 卡仍未展示且未裁决，A 通知必须被扣（应仍为 1 条，实际 ${sim.startNotices().length}）`)
        sim.check(sim.info('NOTIFY-DEFERRED').some((line) => line.includes('seq=2')),
          'A 的通知应留下 DEFERRED 日志')
        sim.check(!sim.info('NOTIFY-RELEASED').some((line) => line.includes('seq=2')),
          'A 的通知不得在 B 未终局时提前 RELEASED')
      } },
      { at: 155, action: 'turnStart' },
      { at: 185, action: 'assistant', text: 'advice-b' },
      { at: 225, action: 'check', run(sim) {
        sim.check(sim.cards().length === 1 && sim.cards()[0].callId === 'call-b',
          '第一张卡属于先到的 worker-b')
      } },
      { at: 255, action: 'decide', card: 1 },
      { at: 285, action: 'check', run(sim) {
        sim.check(sim.startNotices().length === 2,
          `B 裁决后 A 通知才放行（应为 2 条，实际 ${sim.startNotices().length}）`)
        sim.check(sim.info('NOTIFY-RELEASED').some((line) => line.includes('seq=2')
          && line.includes('reason=after-decide')),
        'A 通知应在 B 裁决后以 after-decide 放行')
      } },
      { at: 315, action: 'turnEnd' },
      { at: 345, action: 'turnStart' },
      { at: 375, action: 'assistant', text: 'advice-a' },
      { at: 415, action: 'check', run(sim) {
        sim.check(sim.cards().length === 2 && sim.cards()[1].callId === 'call-a',
          '第二张卡属于后到的 worker-a')
      } },
      { at: 445, action: 'decide', card: 2 },
      { at: 475, action: 'turnEnd' },
    ],
    settleAfter: 700,
    expect(sim) {
      const notices = sim.startNotices()
      const cards = sim.cards()
      sim.check(notices.length === 2, `每请求恰一条通知，实际 ${notices.length}`)
      sim.check(cards.length === 2, `应恰好两张卡，实际 ${cards.length}`)
      sim.check(JSON.stringify(cards.map((c) => c.callId)) === JSON.stringify(['call-b', 'call-a']),
        `卡序必须为 B→A，实际 ${JSON.stringify(cards.map((c) => c.callId))}`)
      sim.check(notices[0].at < cards[0].decidedAt && cards[0].decidedAt < notices[1].at,
        'A 通知必须在 B 卡裁决之后才发出（已发通知但未出卡的前置同样要扣住）')
      sim.check(sim.info('NOTIFY-RELEASED').some((line) => line.includes('seq=2')
        && line.includes('reason=arrival')) === false,
      'A 通知不得在到达时以 arrival 提前放行')
      sim.check(sim.terminalNotices().length === 0, '正常裁决不该有终局通知')
      sim.check(sim.trace.workerRequests.every((state) => state.outcome === 'allowed-once'
        && state.fallbackCalls === 0), '两条请求都应各自拿到裁决、没有回落 next()')
    },
  },
]

// ── runner ─────────────────────────────────────────────────────────────────────

/** 跑一期场景，返回结构化结果（断言数 / 通过数 / 失败明细）。 */
export async function runScenario(spec) {
  const sim = new SessionSim(spec)
  const result = {
    name: spec.name, source: spec.source, assertions: 0, passed: 0,
    ok: true, error: undefined, trace: sim.trace,
  }
  try {
    await sim.run(spec)
    spec.expect(sim)
  } catch (error) {
    result.ok = false
    result.error = error instanceof Error ? error.message : String(error)
  }
  result.assertions = sim.assertions.length
  result.passed = sim.assertions.filter((row) => row.ok).length
  if (result.passed !== result.assertions) result.ok = false
  return result
}

/** 跑全部场景；任一失败置退出码。 */
export async function runAll(scenarios = SCENARIOS) {
  console.log('===== dsh-multitask 会话事件流模拟器（进程内 / 纯事件 / 不部署）=====')
  let total = 0
  let passed = 0
  let failedScenarios = 0
  const details = []
  for (const spec of scenarios) {
    const result = await runScenario(spec)
    total += result.assertions
    passed += result.passed
    if (!result.ok) failedScenarios += 1
    console.log(`  ${result.ok ? 'PASS' : 'FAIL'}  ${result.name} [${result.source}] ` +
      `${result.passed}/${result.assertions}`)
    if (!result.ok) console.log(`        ${result.error ?? '断言未全部通过'}`)
    details.push(result)
  }
  console.log(`\n会话事件流模拟器：${scenarios.length} 个场景，${total} 条断言，` +
    `${passed} 通过，${total - passed} 失败，${failedScenarios} 个场景失败。`)
  if (failedScenarios > 0) process.exitCode = 1
  return details
}

if (process.argv[1] && pathToFileURL(process.argv[1]).href === import.meta.url) {
  await runAll()
  // 失败场景可能留下宿主队列自身的长定时器（600000ms）；测试跑完就带走进程，
  // 不把「测试进程没退出」误报成场景失败。场景内的定时器泄漏由各断言自己钉。
  process.exit(process.exitCode ?? 0)
}
