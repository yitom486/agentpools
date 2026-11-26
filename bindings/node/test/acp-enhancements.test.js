const test = require('node:test')
const assert = require('node:assert/strict')
const fs = require('node:fs')
const os = require('node:os')
const path = require('node:path')
const { AgentPool } = require('..')

const targetDir = path.join(__dirname, '..', '..', '..', 'target', 'debug')
const ext = process.platform === 'win32' ? '.exe' : ''
const mockAgent = path.join(targetDir, `agentpools-acp-mock-agent${ext}`)

function makeTmpDir(prefix) {
  return fs.mkdtempSync(path.join(os.tmpdir(), prefix))
}

test(
  'Node binding supports v2 sharedProcess ACP, effort, configOptions, usage, and rich activity',
  { skip: !fs.existsSync(mockAgent) },
  async () => {
    const dir = makeTmpDir('agentpools-node-acp-enh-')
    const logPath = path.join(dir, 'agent.log')
    const pool = new AgentPool({
      apiVersion: 2,
      sharedProcess: true,
      maxQueued: 4,
      agents: [
        {
          runtime: 'acp',
          program: mockAgent,
          cwd: dir,
          env: {
            AGENTPOOLS_MOCK_LOG: logPath,
            AGENTPOOLS_MOCK_SCENARIO: 'rich-activity',
            AGENTPOOLS_MOCK_MULTI_SESSION: '1',
          },
          model: 'gpt-5.4',
        },
        {
          runtime: 'acp',
          program: mockAgent,
          cwd: dir,
          env: {
            AGENTPOOLS_MOCK_LOG: logPath,
            AGENTPOOLS_MOCK_SCENARIO: 'rich-activity',
            AGENTPOOLS_MOCK_MULTI_SESSION: '1',
          },
          model: 'gpt-5.4',
        },
      ],
    })

    try {
      const lease1 = await pool.acquire(0)
      const lease2 = await pool.acquire(1)
      const response = await lease1.ask({
        content: [
          { type: 'text', text: 'check image' },
          { type: 'image', data: 'QUJD', mimeType: 'image/png' },
        ],
      })
      assert.equal(response.text, 'mock:check image+images=1')
      assert.equal(response.stopReason, 'end_turn')
      assert.deepEqual(response.usage, {
        inputTokens: 12,
        outputTokens: 7,
        totalTokens: 19,
      })

      const events = lease1.drainEvents()
      assert.equal(events[0].kind, 'turn_started')
      assert.equal(events[events.length - 1].kind, 'turn_ended')
      assert.ok(events.some((event) => event.detail === 'thought'))
      assert.ok(events.some((event) => event.detail === 'tool_call: search_docs'))
      assert.ok(events.some((event) => event.detail === 'usage_update'))

      assert.equal((await lease2.ask('second worker')).text, 'mock:second worker')
      await lease1.finish()
      await lease2.finish()
      await pool.close({ drain: true })

      const entries = fs.readFileSync(logPath, 'utf8').trim().split(/\r?\n/).map(JSON.parse)
      assert.equal(entries.filter((m) => m.method === 'initialize').length, 1)
      assert.equal(entries.filter((m) => m.method === 'session/new').length, 2)
    } finally {
      await pool.close({ force: true })
      fs.rmSync(dir, { recursive: true, force: true })
    }
  },
)

test(
  'Node binding supports lease.reset(), lease.finish({ reset: true }), and force close on leaked leases',
  { skip: !fs.existsSync(mockAgent) },
  async () => {
    const dir = makeTmpDir('agentpools-node-reset-force-')
    const logPath = path.join(dir, 'agent.log')
    const pool = new AgentPool({
      apiVersion: 2,
      agents: [
        {
          runtime: 'acp',
          program: mockAgent,
          cwd: dir,
          env: {
            AGENTPOOLS_MOCK_LOG: logPath,
            AGENTPOOLS_MOCK_SCENARIO: 'config-options',
            AGENTPOOLS_MOCK_MULTI_SESSION: '1',
          },
          model: 'gpt-5.4',
          effort: 'high',
          configOptions: { mode: 'code' },
        },
      ],
    })

    try {
      const lease = await pool.acquire()
      assert.equal((await lease.ask('turn 1')).text, 'mock:turn 1')
      await lease.reset()
      assert.equal((await lease.ask('turn 2')).text, 'mock:turn 2')
      await lease.finish({ reset: true })
      const lease2 = await pool.acquire()
      assert.equal((await lease2.ask('turn 3')).text, 'mock:turn 3')
      await lease2.finish()

      const entries = fs.readFileSync(logPath, 'utf8').trim().split(/\r?\n/).map(JSON.parse)
      assert.equal(entries.filter((m) => m.method === 'session/new').length, 3)
    } finally {
      await pool.close({ drain: true })
      fs.rmSync(dir, { recursive: true, force: true })
    }

    // Force close unblocks leaked lease without finish()
    const forceDir = makeTmpDir('agentpools-node-force-')
    const forceLog = path.join(forceDir, 'agent.log')
    const leakedPool = new AgentPool({
      apiVersion: 1,
      agents: [
        {
          program: mockAgent,
          cwd: forceDir,
          env: { AGENTPOOLS_MOCK_LOG: forceLog },
        },
      ],
    })
    const leaked = await leakedPool.acquire()
    assert.equal((await leaked.ask('before leak')).text, 'mock:before leak')
    // Intentionally never call leaked.finish()
    const started = Date.now()
    const report = await leakedPool.close({ force: true })
    assert.equal(report.closed, true)
    assert.ok(Date.now() - started < 5000, 'force close must not wait on leaked lease')
    fs.rmSync(forceDir, { recursive: true, force: true })
  },
)
