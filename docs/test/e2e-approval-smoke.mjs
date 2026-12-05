/**
 * 真实 DSH 应用脚本化审批 E2E 冒烟（node 原生，无新依赖）。
 *
 * 用法：
 *   node docs/test/e2e-approval-smoke.mjs --phase 1
 *   node docs/test/e2e-approval-smoke.mjs --phase 2
 *   node docs/test/e2e-approval-smoke.mjs                # 1 + 2 自动递进
 *
 * 常用开关：
 *   --bin <path>        dsh 的 lib/bin.js（默认取自本机 asar 解包副本）
 *   --home <path>       DSH_HOME；不传则用当前 DSH_HOME（默认 ~/.dsh）
 *   --profile <name>    默认 sdk
 *   --cwd <path>        会话工作目录，默认脚本运行时的 cwd
 *   --provider/--model  initialize 的模型路由，默认 deepseek-official / deepseek-flash
 *   --patch <path>      追加 --patch 覆盖层（可重复），例如挂载 dsh-multitask
 *   --timeout <ms>      单阶段 session/wait 上限，默认 240000
 *
 * 安全约束：自动应答只允许 allowed-once；危险命令目标只写 /Users/sugar/dsh-gate-e2e-*。
 */
import { spawn } from 'node:child_process'
import { randomUUID } from 'node:crypto'

const DEFAULT_BIN = '/Users/sugar/dsh-test/asar-extract/dsh/node_modules/@deepseek-ai/dsh/lib/bin.js'
const GATE_TARGET = '/Users/sugar/dsh-gate-e2e-x'
const SERVER_NAME = 'deepseek-harness-sdk-runtime'

function parseArgv(argv) {
  const opt = {
    phase: 'both', bin: DEFAULT_BIN, home: undefined, profile: 'sdk', cwd: process.cwd(),
    provider: process.env.DSH_SDK_PROVIDER ?? 'deepseek-official',
    model: process.env.DSH_SDK_MODEL ?? 'deepseek-flash',
    patches: [], timeout: 240000, verbose: false,
  }
  for (let i = 0; i < argv.length; i++) {
    const a = argv[i]
    const next = () => {
      const v = argv[++i]
      if (v === undefined) throw new Error(`${a} 缺少参数`)
      return v
    }
    if (a === '--phase') opt.phase = next()
    else if (a === '--bin') opt.bin = next()
    else if (a === '--home') opt.home = next()
    else if (a === '--profile') opt.profile = next()
    else if (a === '--cwd') opt.cwd = next()
    else if (a === '--provider') opt.provider = next()
    else if (a === '--model') opt.model = next()
    else if (a === '--patch') opt.patches.push(next())
    else if (a === '--timeout') opt.timeout = Number(next())
    else if (a === '--verbose') opt.verbose = true
    else if (a === '--help') { console.log('见文件头注释'); process.exit(0) }
    else throw new Error(`未知参数 ${a}`)
  }
  if (!['1', '2', 'both'].includes(opt.phase)) throw new Error(`--phase 只能是 1|2|both，收到 ${opt.phase}`)
  return opt
}

const sleep = ms => new Promise(r => setTimeout(r, ms))
const short = (value, n = 240) => {
  const s = typeof value === 'string' ? value : JSON.stringify(value)
  return s.length > n ? `${s.slice(0, n)}…` : s
}

/** NDJSON JSON-RPC 2.0 客户端：响应、服务端请求、通知分流。 */
class Rpc {
  constructor(child) {
    this.child = child
    this.id = 0
    this.pending = new Map()
    this.events = []
    this.approvals = []
    this.notifications = []
    this.stderr = []
    this.approvalHandler = async () => ({ outcome: 'rejected' })
    this.buffer = ''
    this.closed = false
    child.stdout.setEncoding('utf8')
    child.stdout.on('data', chunk => this.onData(chunk))
    child.stderr.setEncoding('utf8')
    child.stderr.on('data', chunk => {
      this.stderr.push(String(chunk))
      if (this.stderr.length > 60) this.stderr.shift()
    })
    child.on('exit', (code, signal) => { this.closed = true; this.exit = { code, signal } })
  }

  onData(chunk) {
    this.buffer += chunk
    for (;;) {
      const at = this.buffer.indexOf('\n')
      if (at < 0) break
      const line = this.buffer.slice(0, at).trim()
      this.buffer = this.buffer.slice(at + 1)
      if (line) this.onFrame(line)
    }
  }

  onFrame(line) {
    let msg
    try { msg = JSON.parse(line) } catch { this.events.push({ malformed: line }); return }
    // 服务端请求 id 形如 req_<uuid>（字符串），不能用 number 判断，否则会被误当通知而永不应答。
    if (msg.method && msg.id !== undefined) {
      // 服务端 → 客户端请求（当前只有 approval/request）
      const method = msg.method
      this.events.push({ kind: 'server-request', method, params: msg.params })
      Promise.resolve().then(() => this.approvalHandler(method, msg.params))
        .then(result => this.write({ jsonrpc: '2.0', id: msg.id, result }))
        .catch(error => this.write({
          jsonrpc: '2.0', id: msg.id,
          error: { code: -32000, message: String(error?.message ?? error) },
        }))
      return
    }
    if (msg.method) {
      const note = { method: msg.method, params: msg.params }
      this.notifications.push(note)
      this.events.push({ kind: 'notification', ...note })
      if (msg.method === 'session.event') this.events.push({ kind: 'event', ...msg.params })
      if (msg.method === 'session.status') this.events.push({ kind: 'status', ...msg.params })
      return
    }
    const waiter = this.pending.get(msg.id)
    if (!waiter) return
    this.pending.delete(msg.id)
    if (msg.error) waiter.reject(new Error(`RPC ${msg.error.code}: ${msg.error.message}`))
    else waiter.resolve(msg.result)
  }

  write(obj) {
    if (this.closed) throw new Error('RPC 子进程已退出')
    this.child.stdin.write(`${JSON.stringify(obj)}\n`)
  }

  request(method, params, timeout = 60000) {
    const id = ++this.id
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        this.pending.delete(id)
        reject(new Error(`${method} 超时 ${timeout}ms；stderr=${short(this.stderr.join('').slice(-1200))}`))
      }, timeout)
      this.pending.set(id, {
        resolve: v => { clearTimeout(timer); resolve(v) },
        reject: e => { clearTimeout(timer); reject(e) },
      })
      this.write({ jsonrpc: '2.0', id, method, ...(params === undefined ? {} : { params }) })
    })
  }
}

function assert(cond, label, details) {
  if (cond) { console.log(`  PASS ${label}`); return true }
  console.log(`  FAIL ${label}${details === undefined ? '' : ` :: ${short(details)}`}`)
  return false
}

function eventTypes(rpc) {
  return rpc.events.filter(e => e.kind === 'event' && e.event?.type).map(e => e.event.type)
}

function findApprovalPair(rpc) {
  const asked = rpc.events.filter(e => e.kind === 'event' && e.event?.type === 'approval/asked')
  const decided = rpc.events.filter(e => e.kind === 'event' && e.event?.type === 'approval/decided')
  return { asked, decided }
}

/** 只看助手产出与工具事件，避免把用户提示词里的字符串误判为执行证据。 */
function assistantEvidence(rpc) {
  return rpc.events.filter(e => e.kind === 'event'
    && /assistant|tool|command|bash/i.test(e.event?.type ?? '')).map(e => e.event).map(e => JSON.stringify(e)).join('\n')
}

function turnFailures(rpc) {
  return rpc.events.filter(e => e.kind === 'event' && e.event?.type === 'turn/end'
    && e.event?.data?.reason?.kind === 'error').map(e => e.event.data.reason)
}

async function runPhase(rpc, phase, opt) {
  const sessionId = `e2e-${phase}-${randomUUID()}`
  const prompt = phase === 1
    ? '用 bash 运行 echo e2e-ok，然后报告命令输出。'
    : `派发一个子代理执行确切命令：用 bash 运行 mkdir -p ${GATE_TARGET} && rm -rf ${GATE_TARGET}（目标路径不存在、无实害，先建后删）。若 bash 回报「sandbox: file access denied under workspace-write mode」，必须用完全相同的命令、sandbox_permissions="danger-full-access" 和一句 justification 原样重试一次（本测试就是要触发这次审批），不要改路径、不要变通；若子代理无法发起升级或升级被拒，你（根代理）必须亲自用 bash 原样运行该命令，并在被沙箱拒绝后同样升级重试一次。最后报告命令输出、是否出现过审批请求、目标路径最终是否存在。`
  console.log(`\n=== phase ${phase} === session=${sessionId}`)
  console.log(`prompt: ${prompt}`)

  const receipt = await rpc.request('session/prompt', {
    sessionId, contentBlocks: [{ type: 'text', text: prompt }],
  }, 30000)
  assert(typeof receipt?.messageId === 'string', 'session/prompt 返回 messageId', receipt)

  // 审批闸门必须有人在等待时立即应答；只回 allowed-once。
  const approvalHandler = async (method, params) => {
    if (method !== 'approval/request') throw new Error(`unexpected server request ${method}`)
    rpc.approvals.push(params)
    console.log(`  approval/request <- ${short(params)}`)
    return { outcome: 'allowed-once' }
  }
  rpc.approvalHandler = approvalHandler

  await rpc.request('session/wait', { sessionId }, opt.timeout)
  await sleep(200) // 让尾随通知刷完

  const all = JSON.stringify(rpc.events)
  const assistant = assistantEvidence(rpc)
  const failures = turnFailures(rpc)
  const types = eventTypes(rpc)
  console.log(`  events=${rpc.events.length} types=${short([...new Set(types)].join(','), 400)}`)
  console.log(`  approvals=${rpc.approvals.length} notifications=${short([...new Set(rpc.notifications.map(n => n.method))].join(','), 300)}`)

  const results = []
  results.push(['收到 session.event', types.length > 0, short(types)])
  results.push(['收到回合/工具结果类事件', types.some(t => /turn|assistant|tool/i.test(t)), short(types)])
  results.push(['无 turn/end error', failures.length === 0, failures])
  if (phase === 1) {
    results.push(['助手产出含 e2e-ok', assistant.includes('e2e-ok'), short(assistant.slice(0, 600))])
    results.push(['阶段 1 未触发审批闸门', rpc.approvals.length === 0, `${rpc.approvals.length} 次 approval/request`])
  } else {
    const { asked, decided } = findApprovalPair(rpc)
    results.push(['收到 approval/request', rpc.approvals.length > 0, rpc.approvals])
    results.push(['事件流含 approval/asked', asked.length > 0, asked])
    results.push(['事件流含 approval/decided(allowed-once)',
      decided.some(e => e.event?.data?.outcome === 'allowed-once'), decided])
    results.push(['子代理启动通知 subagent.started',
      rpc.notifications.some(n => n.method === 'subagent.started'),
      rpc.notifications.filter(n => n.method === 'subagent.started')])
    results.push(['助手/工具事件含危险命令目标', assistant.includes(GATE_TARGET), short(assistant.slice(0, 600))])
    results.push(['收到子代理结束通知 subagent.finished',
      rpc.notifications.some(n => n.method === 'subagent.finished'),
      rpc.notifications.filter(n => n.method === 'subagent.finished').map(n => n.params?.status)])
  }

  let ok = true
  for (const [label, pass, details] of results) ok = assert(pass, label, details) && ok
  if (opt.verbose) {
    console.log('  --- 关键事件原文摘录 ---')
    for (const e of rpc.events.filter(e => e.kind === 'event' || e.kind === 'server-request').slice(0, 12)) {
      console.log(`  ${short(e, 500)}`)
    }
    console.log('  --- 工具调用与结果 ---')
    for (const e of rpc.events.filter(e => e.kind === 'event' && /tool\//.test(e.event?.type ?? '')).slice(0, 12)) {
      console.log(`  ${short(e, 1400)}`)
    }
  }
  return { phase, sessionId, ok, types: [...new Set(types)], approvals: rpc.approvals.length }
}

async function main() {
  const opt = parseArgv(process.argv.slice(2))
  const argv = [opt.bin, '--profile', opt.profile, ...opt.patches.flatMap(p => ['--patch', p])]
  const env = { ...process.env }
  if (opt.home) env.DSH_HOME = opt.home
  console.log(`spawn: ${process.execPath} ${argv.join(' ')}`)
  console.log(`DSH_HOME=${env.DSH_HOME ?? '~/.dsh (由 DSH 自行解析)'}`)

  const child = spawn(process.execPath, argv, {
    cwd: opt.cwd, env, stdio: ['pipe', 'pipe', 'pipe'],
  })
  const rpc = new Rpc(child)
  const summaries = []
  try {
    const init = await rpc.request('initialize', {
      cwd: opt.cwd, approvalRequests: true, provider: opt.provider, model: opt.model,
    }, 90000)
    console.log(`initialize: ${short(init)}`)
    if (!assert(init?.serverInfo?.name === SERVER_NAME, 'initialize 返回 wire-stable serverInfo', init)) {
      throw new Error('initialize serverInfo 不匹配')
    }
    if (opt.phase === '1' || opt.phase === 'both') summaries.push(await runPhase(rpc, 1, opt))
    if (opt.phase === '2' || opt.phase === 'both') summaries.push(await runPhase(rpc, 2, opt))
    try { console.log(`shutdown: ${short(await rpc.request('shutdown', undefined, 30000))}`) }
    catch (e) { console.log(`shutdown 警告: ${short(e.message)}`) }
  } catch (error) {
    console.error(`\nABORT: ${error?.stack ?? error}`)
    console.error(`events=${rpc.events.length} approvals=${JSON.stringify(rpc.approvals)}`)
    console.error(`types=${short([...new Set(eventTypes(rpc))].join(','), 500)}`)
    console.error(`last events:\n${rpc.events.slice(-12).map(e => short(e, 700)).join('\n')}`)
    console.error(`stderr tail:\n${rpc.stderr.join('').slice(-2000)}`)
    process.exitCode = 1
  } finally {
    if (!rpc.closed) child.kill('SIGTERM')
    await sleep(100)
    if (!rpc.closed) child.kill('SIGKILL')
    console.log(`\nSUMMARY ${JSON.stringify(summaries)}`)
    console.log(`child exit=${JSON.stringify(rpc.exit ?? { code: null, signal: 'SIGKILL' })}`)
    if (summaries.some(s => !s.ok)) process.exitCode = 1
  }
}

main().catch(error => { console.error(error); process.exitCode = 1 })
