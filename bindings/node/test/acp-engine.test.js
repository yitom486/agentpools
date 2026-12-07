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
