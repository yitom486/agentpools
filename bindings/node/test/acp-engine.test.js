'use strict'

const test = require('node:test')
const assert = require('node:assert/strict')
const fs = require('node:fs')
const os = require('node:os')
const path = require('node:path')
const { AgentPool } = require('..')

const root = path.resolve(__dirname, '../../..')
const ext = process.platform === 'win32' ? '.exe' : ''
const mockEngine = path.join(root, 'target', 'debug', `agentpools-acp-engine-mock${ext}`)

function makeTmpDir(prefix) {
  return fs.mkdtempSync(path.join(os.tmpdir(), prefix))
}

function readLog(logPath) {
  return fs
    .readFileSync(logPath, 'utf8')
    .trim()
    .split(/\r?\n/)
    .filter(Boolean)
    .map(JSON.parse)
}

test(
  'acpEngine defaults to sharedProcess concurrent execution and supports explicit sharedProcess: false',
  { skip: !fs.existsSync(mockEngine) },
  async () => {
    const dir = makeTmpDir('agentpools-node-engine-')
    const sharedLog = path.join(dir, 'shared.log')
    const isolatedLog = path.join(dir, 'isolated.log')

    const sharedPool = new AgentPool({
      apiVersion: 2,
      maxQueued: 8,
      agents: [
        {
          runtime: 'acpEngine',
          program: mockEngine,
          cwd: dir,
          engineRuntime: 'codex-acp',
          env: { AGENTPOOLS_MOCK_LOG: sharedLog },
          model: 'gpt-5.4',
          effort: 'high',
          mode: 'code',
        },
        {
          runtime: 'acpEngine',
          program: mockEngine,
          cwd: dir,
          engineRuntime: 'codex-acp',
          env: { AGENTPOOLS_MOCK_LOG: sharedLog },
        },
      ],
    })

    try {
      const [l0, l1] = await Promise.all([sharedPool.acquire(0), sharedPool.acquire(1)])
      try {
        const started = Date.now()
        const [r0, r1] = await Promise.all([
          l0.ask('sleep:250:alpha'),
          l1.ask('sleep:250:beta'),
        ])
        assert.equal(r0.text, 'eng:alpha')
        assert.equal(r1.text, 'eng:beta')
        assert.ok(Date.now() - started < 480, 'shared acpEngine turns should execute in parallel')
      } finally {
        await l0.finish()
        await l1.finish()
      }
    } finally {
      await sharedPool.close({ drain: true })
    }

    const sharedEntries = readLog(sharedLog)
    const sharedPids = new Set(sharedEntries.map((e) => e.pid))
    assert.equal(sharedPids.size, 1)
    assert.equal(sharedEntries.filter((e) => e.method === 'client/connect').length, 1)
    assert.equal(sharedEntries.filter((e) => e.method === 'session/open').length, 2)

    const isolatedPool = new AgentPool({
      apiVersion: 2,
      sharedProcess: false,
      agents: [
        {
          runtime: 'acpEngine',
          program: mockEngine,
          cwd: dir,
          env: { AGENTPOOLS_MOCK_LOG: isolatedLog },
        },
        {
          runtime: 'acpEngine',
          program: mockEngine,
          cwd: dir,
          env: { AGENTPOOLS_MOCK_LOG: isolatedLog },
        },
      ],
    })
    try {
      const [i0, i1] = await Promise.all([isolatedPool.acquire(0), isolatedPool.acquire(1)])
      try {
        assert.equal((await i0.ask('iso-1')).text, 'eng:iso-1')
        assert.equal((await i1.ask('iso-2')).text, 'eng:iso-2')
      } finally {
        await i0.finish()
        await i1.finish()
      }
    } finally {
      await isolatedPool.close({ drain: true })
    }

    const isolatedEntries = readLog(isolatedLog)
    const isolatedPids = new Set(isolatedEntries.map((e) => e.pid))
    assert.equal(isolatedPids.size, 2)
    assert.equal(isolatedEntries.filter((e) => e.method === 'client/connect').length, 2)
    fs.rmSync(dir, { recursive: true, force: true })
  },
)

test(
  'acpEngine supports streaming, early-break cancellation, permissions, and multimodal blocks',
  { skip: !fs.existsSync(mockEngine) },
  async () => {
    const dir = makeTmpDir('agentpools-node-engine-stream-')
    const pool = new AgentPool({
      apiVersion: 2,
      agents: [
        {
          runtime: 'acpEngine',
          program: mockEngine,
          cwd: dir,
          autoApprovePermissions: true,
        },
      ],
    })

    try {
      const lease = await pool.acquire()
      try {
        const kinds = []
        let text = ''
        const gen = lease.stream({
          content: [
            { type: 'text', text: 'vision' },
            { type: 'image', mimeType: 'image/png', data: 'QUJD' },
          ],
        })
        while (true) {
          const step = await gen.next()
          if (step.done) {
            assert.equal(step.value.text, 'eng:vision+blocks=1')
            assert.deepEqual(step.value.usage, {
              inputTokens: 10,
              outputTokens: 5,
              totalTokens: 15,
            })
            break
          }
          kinds.push(step.value.kind)
          if (step.value.kind === 'text_delta') text += step.value.text
        }
        assert.equal(text, 'eng:vision+blocks=1')
        assert.equal(kinds[0], 'turn_started')
        assert.equal(kinds[kinds.length - 1], 'turn_ended')

        assert.equal((await lease.ask('perm:shell')).text, 'perm:selected:opt-allow')
        assert.equal((await lease.ask('perm-nonauto:shell')).text, 'perm:cancelled')

        const started = Date.now()
        for await (const event of lease.stream('wait:cancel-me')) {
          if (event.kind === 'turn_started') break
        }
        assert.ok(Date.now() - started < 2000, 'early break should cancel promptly')
        assert.equal((await lease.ask('after-break')).text, 'eng:after-break')
      } finally {
        await lease.finish()
      }
    } finally {
      await pool.close({ drain: true })
      fs.rmSync(dir, { recursive: true, force: true })
    }
  },
)

test('fresh leases reuse a turn context only inside one import', { skip: !fs.existsSync(mockEngine) }, async (t) => {
  const dir = makeTmpDir('agentpools-node-fresh-')
  t.after(() => fs.rmSync(dir, { recursive: true, force: true }))
  const log = path.join(dir, 'fresh.log')
  const pool = new AgentPool({
    apiVersion: 2,
    agents: [{ runtime: 'acpEngine', program: mockEngine, cwd: dir, engineRuntime: 'codex-native',
      env: { AGENTPOOLS_MOCK_LOG: log } }],
  })
  try {
    const warm = await pool.acquire()
    await warm.finish()
    const first = await pool.acquireFresh(0)
    try {
      await first.ask('chapter')
      await first.ask('review')
    } finally { await first.finish() }
    const next = await pool.acquire()
    await next.finish()
    assert.equal(readLog(log).filter(e => e.method === 'session/open').length, 3)
  } finally { await pool.close({ force: true }) }
})

function importPool(t, count) {
  const dir = makeTmpDir('agentpools-batch-')
  const log = path.join(dir, 'requests.log')
  const agents = Array.from({ length: count }, () => ({
    runtime: 'acpEngine', program: mockEngine, cwd: dir, engineRuntime: 'codex-native',
    env: { AGENTPOOLS_MOCK_LOG: log },
  }))
  const pool = new AgentPool({ apiVersion: 2, agents, maxQueued: 4 })
  t.after(async () => {
    try {
      const report = await pool.close({ force: true })
      assert.deepEqual(report.closeErrors, [])
      assert.equal(report.panickedWorkers, 0)
    } finally {
      fs.rmSync(dir, { recursive: true, force: true })
    }
  })
  return { pool, entries: method => fs.existsSync(log) ? readLog(log).filter(e => e.method === method) : [] }
}

async function until(predicate) {
  const end = Date.now() + 2500
  while (!predicate()) {
    assert.ok(Date.now() < end, 'condition timed out')
    await new Promise(resolve => setTimeout(resolve, 10))
  }
}
const batchOptions = { skip: !fs.existsSync(mockEngine), timeout: 8500 }

test('bounded imports preserve order, isolate pages and keep the pool usable', batchOptions, async t => {
  const { pool, entries } = importPool(t, 2)
  await assert.rejects(pool.askFreshBatch(['x'], { concurrency: 0 }), RangeError)
  const pages = ['sleep:160:chapter', {
    content: [{ type: 'text', text: 'exam' }, { type: 'image', mimeType: 'image/png', data: 'QUJD' }],
  }, 'check']
  const results = await pool.askFreshBatch(pages, { concurrency: 2 })
  assert.deepEqual(results.map(r => r.value?.text), ['eng:chapter', 'eng:exam+blocks=1', 'eng:check'])
  assert.equal(entries('session/open').length, 3)
  assert.equal(new Set(entries('session/prompt').map(e => e.params.sessionId)).size, 3)
  assert.equal(pool.status().active, 0)
})

test('stop an import while waiting without cancelling the holder', batchOptions, async t => {
  const { pool, entries } = importPool(t, 1)
  const holder = await pool.acquire()
  try {
    const c = new AbortController()
    const batch = pool.askFreshBatch(['a', 'b'], { signal: c.signal })
    await until(() => pool.status().queued === 1)
    c.abort()
    assert.deepEqual((await batch).map(r => r.status), ['not_started', 'not_started'])
    assert.equal((await holder.ask('kept')).text, 'eng:kept')
    assert.equal(entries('session/prompt').length, 1)
  } finally { await holder.finish() }
})

test('abort one batch, propagate unconfirmed stop and leave unrelated work intact', batchOptions, async t => {
  const { pool, entries } = importPool(t, 2)
  const c = new AbortController()
  const batch = pool.askFreshBatch(['wait:late-success', 'unsent'], { signal: c.signal })
  const neighbor = pool.askFreshBatch(['sleep:200:exam'])
  await until(() => entries('session/prompt').length === 2)
  c.abort()
  const [uncertain, skipped] = await batch
  assert.equal(uncertain.status, 'rejected')
  assert.match(uncertain.reason.message, /unconfirmed/)
  assert.equal(skipped.status, 'not_started')
  assert.equal((await neighbor)[0].value.text, 'eng:exam')
  assert.equal(entries('session/cancel').length, 1)
  assert.equal(entries('session/prompt').length, 2)
  assert.equal(pool.status().active, 0)
  assert.equal((await pool.askFreshBatch(['next']))[0].value.text, 'eng:next')
  assert.equal(entries('session/open').length, 3)
})

test('reject excess work before dispatch and stop a batch with two active workers', batchOptions, async t => {
  const { pool, entries } = importPool(t, 2)
  const c = new AbortController()
  const request = pool.askFreshBatch(['wait:one', 'wait:two', 'unused'], { signal: c.signal, concurrency: 2 })
  await until(() => entries('session/prompt').length === 2)
  await assert.rejects(pool.askFreshBatch(['overload']), /capacity/)
  c.abort()
  const results = await request
  assert.deepEqual(results.map(r => r.status), ['rejected', 'rejected', 'not_started'])
  for (const item of results.slice(0, 2)) assert.match(item.reason.message, /cancelled/)
  assert.equal(entries('session/cancel').length, 2)
  assert.deepEqual(await pool.askFreshBatch(['unused'], { signal: c.signal }), [{ status: 'not_started' }])
  assert.equal(entries('session/prompt').length, 2)
  assert.equal(pool.status().active, 0)
  assert.equal((await pool.askFreshBatch(['after']))[0].value.text, 'eng:after')
})

test('a shared engine exit rejects both imports without replay and permits a new session', { timeout: 15000 }, async t => {
  const dir = makeTmpDir('agentpools-engine-exit-')
  const log = path.join(dir, 'prompts')
  // Exit only this fixture, after both prompts were received and before either has replied.
  const fixture = path.join(dir, 'engine.cjs')
  fs.writeFileSync(fixture, `
    const fs = require('node:fs')
    let session = 0
    require('node:readline').createInterface({ input: process.stdin }).on('line', line => {
      const { id, method, params } = JSON.parse(line)
      let result = { success: true }
      if (method === 'client/connect') result.initResponse = {
        protocolVersion: 1, agentCapabilities: { sessionCapabilities: { close: {} } }
      }
      if (method === 'session/open') result.sessionId = 'session-' + (++session)
      if (method === 'session/prompt') {
        fs.appendFileSync('prompts', 'x')
        const count = fs.statSync('prompts').size
        if (count === 1) return
        if (count === 2) process.exit(23)
        const update = { sessionUpdate: 'agent_message_chunk', content: { type: 'text', text: 'recovered' } }
        process.stdout.write(JSON.stringify({ jsonrpc: '2.0', method: 'session/update',
          params: { sessionId: params.sessionId, update } }) + '\\n')
        result = { result: { stopReason: 'end_turn' } }
      }
      process.stdout.write(JSON.stringify({ jsonrpc: '2.0', id, result }) + '\\n')
    })
  `)
  const agent = { runtime: 'acpEngine', program: process.execPath, args: [fixture], cwd: dir,
    engineRuntime: 'codex-native', timeouts: { promptMs: 5000, closeMs: 1500 } }
  const pool = new AgentPool({ apiVersion: 2, agents: [agent, agent] })
  try {
    const result = await pool.askFreshBatch(['chapter', 'exam'], { concurrency: 2 })
    assert.deepEqual(result.map(r => r.status), ['rejected', 'rejected'])
    assert.equal(fs.readFileSync(log, 'utf8'), 'xx')
    assert.equal(pool.status().active, 0)
    const [next] = await pool.askFreshBatch(['new task'])
    assert.equal(next.status, 'fulfilled')
    assert.equal(next.value.stopReason, 'end_turn')
    assert.equal(next.value.text, 'recovered')
    assert.equal(fs.readFileSync(log, 'utf8'), 'xxx')
  } finally {
    try { await pool.close({ force: true }) }
    finally { fs.rmSync(dir, { recursive: true, force: true }) }
  }
})
