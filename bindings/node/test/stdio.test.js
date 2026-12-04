'use strict'

const test = require('node:test')
const assert = require('node:assert/strict')
const fs = require('node:fs')
const os = require('node:os')
const path = require('node:path')

const { AgentPool } = require('..')

const workspace = path.resolve(__dirname, '../../..')
const mockAgent = path.join(
  workspace,
  'target',
  'debug',
  `agentpools-acp-mock-agent${process.platform === 'win32' ? '.exe' : ''}`,
)

function fixture(scenario = '') {
  const directory = fs.mkdtempSync(path.join(os.tmpdir(), 'agentpools-node-'))
  const logPath = path.join(directory, 'acp.jsonl')
  const options = {
    apiVersion: 1,
    maxQueued: 8,
    agents: [
      {
        program: mockAgent,
        cwd: workspace,
        env: {
          AGENTPOOLS_MOCK_LOG: logPath,
          AGENTPOOLS_MOCK_SCENARIO: scenario,
        },
        mcpServers: [
          { name: 'caller-calculator', command: 'calculator-mcp', args: ['--readonly'] },
        ],
      },
    ],
  }
  return { directory, logPath, options }
}

test(
  'Promise API reuses one ACP session and forwards MCP configuration',
  { skip: !fs.existsSync(mockAgent) },
  async () => {
    const testCase = fixture()
    const pool = new AgentPool(testCase.options)
    try {
      const lease = await pool.acquire()
      assert.deepEqual(await lease.ask('first task'), {
        text: 'mock:first task', stopReason: 'end_turn',
      })
      assert.deepEqual(await lease.ask('second task'), {
        text: 'mock:second task', stopReason: 'end_turn',
      })
      await lease.finish()
      const report = await pool.close({ drain: true })
      assert.deepEqual(report, { closed: true, closeErrors: [], panickedWorkers: 0 })
      assert.deepEqual(pool.status(), { queued: 0, active: 0, closed: true })

      const messages = fs
        .readFileSync(testCase.logPath, 'utf8')
        .trim()
        .split(/\r?\n/)
        .map((line) => JSON.parse(line))
      const methods = messages.map((message) => message.method).filter(Boolean)
      assert.equal(methods.filter((method) => method === 'initialize').length, 1)
      assert.equal(methods.filter((method) => method === 'session/new').length, 1)
      assert.equal(methods.filter((method) => method === 'session/prompt').length, 2)
      assert.equal(methods.filter((method) => method === 'session/close').length, 1)
      assert.deepEqual(
        messages.find((message) => message.method === 'session/new').params.mcpServers,
        testCase.options.agents[0].mcpServers,
      )
    } finally {
      await pool.close({ drain: false })
      fs.rmSync(testCase.directory, { recursive: true, force: true })
    }
  },
)

test(
  'retry feedback stays on the same worker session',
  { skip: !fs.existsSync(mockAgent) },
  async () => {
    const testCase = fixture('recover-on-feedback')
    const pool = new AgentPool(testCase.options)
    try {
      const lease = await pool.acquire()
      await assert.rejects(() => lease.ask('initial'), /mock failure/)
      const response = await lease.ask('Attempt 1 failed: mock failure. Please retry.')
      assert.match(response.text, /mock failure/)
      await lease.finish()
      await pool.close({ drain: true })

      const messages = fs
        .readFileSync(testCase.logPath, 'utf8')
        .trim()
        .split(/\r?\n/)
        .map((line) => JSON.parse(line))
      const methods = messages.map((message) => message.method).filter(Boolean)
      assert.equal(methods.filter((method) => method === 'initialize').length, 1)
      assert.equal(methods.filter((method) => method === 'session/new').length, 1)
      assert.equal(methods.filter((method) => method === 'session/prompt').length, 2)
      assert.equal(methods.filter((method) => method === 'session/close').length, 1)
    } finally {
      await pool.close({ drain: false })
      fs.rmSync(testCase.directory, { recursive: true, force: true })
    }
  },
)

test(
  'external validation keeps a session leased until the caller finishes',
  { skip: !fs.existsSync(mockAgent) },
  async () => {
    const testCase = fixture()
    testCase.options.reuseSession = true
    const pool = new AgentPool(testCase.options)
    let lease
    try {
      lease = await pool.acquire()
      assert.equal(lease.agentIndex, 0)
      assert.deepEqual(await lease.ask('draft'), {
        text: 'mock:draft',
        stopReason: 'end_turn',
      })
      const queued = pool.acquire()
      // The caller validates the draft here, outside any agent call.
      assert.deepEqual(pool.status(), { queued: 1, active: 1, closed: false })
      assert.deepEqual(await lease.ask('correction'), {
        text: 'mock:correction',
        stopReason: 'end_turn',
      })
      assert.equal(pool.status().queued, 1)
      await lease.finish()
      lease = null
      const nextLease = await queued
      assert.deepEqual(await nextLease.ask('next task'), {
        text: 'mock:next task',
        stopReason: 'end_turn',
      })
      await nextLease.finish()
      await pool.close({ drain: true })

      const messages = fs.readFileSync(testCase.logPath, 'utf8').trim().split(/\r?\n/).map(JSON.parse)
      assert.equal(messages.filter((message) => message.method === 'session/new').length, 1)
      assert.deepEqual(
        messages.filter((message) => message.method === 'session/prompt')
          .map((message) => message.params.prompt[0].text),
        ['draft', 'correction', 'next task'],
      )
    } finally {
      if (lease) await lease.finish()
      await pool.close({ drain: false })
      fs.rmSync(testCase.directory, { recursive: true, force: true })
    }
  },
)

test('fresh leases keep a shared ACP process but not its old session', { skip: !fs.existsSync(mockAgent) }, async () => {
  const testCase = fixture()
  const { agents } = testCase.options
  agents[0].env.AGENTPOOLS_MOCK_MULTI_SESSION = '1'
  const pool = new AgentPool({ apiVersion: 2, sharedProcess: true, agents: [
    { ...agents[0], runtime: 'acp' },
  ] })
  try {
    const first = await pool.acquire()
    await first.ask('one')
    await first.ask('two')
    await first.finish()
    const next = await pool.acquire()
    await next.ask('three')
    await next.finish()
    const messages = fs.readFileSync(testCase.logPath, 'utf8').trim().split(/\r?\n/).map(JSON.parse)
    assert.equal(messages.filter((entry) => entry.method === 'initialize').length, 1)
    const sessions = messages.filter((entry) => entry.method === 'session/prompt')
      .map((entry) => entry.params.sessionId)
    assert.equal(sessions.length, 3)
    assert.equal(sessions[0], sessions[1])
    assert.notEqual(sessions[1], sessions[2])
  } finally {
    await pool.close({ force: true })
    fs.rmSync(testCase.directory, { recursive: true, force: true })
  }
})

test('queued acquire can be aborted and frees capacity before an active lease finishes', { skip: !fs.existsSync(mockAgent) }, async () => {
  const testCase = fixture()
  const pool = new AgentPool({ ...testCase.options, maxQueued: 1 })
  try {
    const active = await pool.acquire()
    const abort = new AbortController()
    const cancelled = pool.acquire(undefined, { signal: abort.signal })
    const rejected = assert.rejects(cancelled, { name: 'AbortError' })
    assert.equal(pool.status().queued, 1)
    abort.abort()
    await rejected
    assert.equal(pool.status().queued, 0)
    const next = pool.acquire()
    assert.equal(pool.status().queued, 1)
    await active.finish()
    await (await next).finish()
  } finally {
    await pool.close({ force: true })
    fs.rmSync(testCase.directory, { recursive: true, force: true })
  }
})

test('concurrent acquire does not block finish with a one-thread libuv pool', { skip: !fs.existsSync(mockAgent) }, () => {
  const { spawnSync } = require('node:child_process')
  const testCase = fixture()
  try {
    const script = `
      const assert = require('node:assert/strict')
      const { AgentPool } = require(${JSON.stringify(require.resolve('..'))})
      async function main() {
        const pool = new AgentPool(${JSON.stringify(testCase.options)})
        try {
          const active = await pool.acquire()
          const next = pool.acquire()
          assert.equal(pool.status().queued, 1)
          await active.finish()
          await (await next).finish()
        } finally { await pool.close({ force: true }) }
      }
      main().catch(error => { console.error(error); process.exitCode = 1 })
    `
    const child = spawnSync(process.execPath, ['-e', script], {
      encoding: 'utf8', timeout: 8000, env: { ...process.env, UV_THREADPOOL_SIZE: '1' },
    })
    assert.ifError(child.error)
    assert.equal(child.status, 0, child.stderr)
  } finally {
    fs.rmSync(testCase.directory, { recursive: true, force: true })
  }
})
