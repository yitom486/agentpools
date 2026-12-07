'use strict'

const test = require('node:test')
const assert = require('node:assert/strict')
const fs = require('node:fs')
const path = require('node:path')
const { AgentPool } = require('..')

const root = path.resolve(__dirname, '../../..')
const mock = path.join(root, 'target', 'debug', process.platform === 'win32' ? 'mock_runtime.exe' : 'mock_runtime')

test('stream() yields real-time deltas across Codex, Pi RPC, and ACP', { skip: !fs.existsSync(mock) }, async () => {
  const pool = new AgentPool({
    apiVersion: 2,
    agents: [
      { runtime: 'codexAppServer', program: mock, args: ['codex'], cwd: root },
      { runtime: 'piRpc', program: mock, args: ['pi'], cwd: root },
      { runtime: 'acp', program: mock, args: ['acp'], cwd: root },
    ],
  })

  try {
    for (const [index, expected] of [[0, 'codex:hello:1'], [1, 'pi:hello:1'], [2, 'mock:hello']]) {
      const lease = await pool.acquire(index)
      try {
        const events = []
        for await (const ev of lease.stream('hello')) {
          events.push(ev)
        }
        assert.equal(events[0].kind, 'turn_started')
        assert.equal(events[events.length - 1].kind, 'turn_ended')
        const deltaText = events
          .filter((ev) => ev.kind === 'text_delta')
          .map((ev) => ev.text)
          .join('')
        assert.equal(deltaText, expected)
        if (index === 2) {
          assert.ok(events.some((ev) => ev.kind === 'thought_delta'))
          assert.ok(events.some((ev) => ev.kind === 'tool_call' && ev.detail === 'tool_call: search_docs'))
          assert.ok(events.some((ev) => ev.kind === 'usage' && ev.data && ev.data.totalTokens === 19))
        }
      } finally {
        await lease.finish()
      }
    }
  } finally {
    await pool.close()
  }
})

test('breaking out of stream() cancels the active turn promptly and keeps lease reusable', { skip: !fs.existsSync(mock) }, async () => {
  const pool = new AgentPool({
    apiVersion: 2,
    agents: [{ runtime: 'codexAppServer', program: mock, args: ['codex'], cwd: root }],
  })

  try {
    const lease = await pool.acquire()
    try {
      const started = Date.now()
      const seen = []
      for await (const ev of lease.stream('wait:hello')) {
        seen.push(ev.kind)
        if (ev.kind === 'turn_started') break
      }
      assert.deepEqual(seen, ['turn_started'])
      assert.ok(Date.now() - started < 2500, 'early break did not cancel turn promptly')
      const res = await lease.ask('again')
      assert.match(res.text, /^codex:again:/)
    } finally {
      await lease.finish()
    }
  } finally {
    await pool.close()
  }
})
