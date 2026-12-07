'use strict'

const path = require('node:path')

function nativeSuffix() {
  if (process.platform === 'win32') return `win32-${process.arch}-msvc`
  if (process.platform === 'darwin') return `darwin-${process.arch}`
  if (process.platform === 'linux') {
    const libc = process.report?.getReport()?.header?.glibcVersionRuntime ? 'gnu' : 'musl'
    return `linux-${process.arch}-${libc}`
  }
  throw new Error(`agentpools has no native build for ${process.platform}-${process.arch}`)
}

function loadNative() {
  const suffix = nativeSuffix()
  const binaries = [
    path.join(__dirname, `agentpools.${suffix}.node`),
    path.join(__dirname, 'agentpools.node'),
  ]
  for (const binary of binaries) {
    if (require('node:fs').existsSync(binary)) return require(binary)
  }
  try {
    return require(`agentpools-${suffix}`)
  } catch (error) {
    if (!error || error.code !== 'MODULE_NOT_FOUND') throw error
  }
  throw new Error(
    `agentpools native addon is missing for ${process.platform}-${process.arch}; ` +
      'build the matching target with `npm run build` or install its platform package',
  )
}

const native = loadNative()

function encodePrompt(prompt) {
  if (typeof prompt === 'string') {
    return JSON.stringify({ content: [{ type: 'text', text: prompt }] })
  }
  if (!prompt || !Array.isArray(prompt.content)) {
    throw new TypeError('prompt must be a string or a prompt with a content array')
  }
  return JSON.stringify(prompt)
}

class SessionLease {
  constructor(nativeLease, agentIndex) {
    this._native = nativeLease
    this.agentIndex = agentIndex
    this._tail = Promise.resolve()
    this._finishing = false
    this._finishPromise = null
  }

  async ask(prompt) {
    if (this._finishing) throw new Error('session lease is finished')
    const encoded = encodePrompt(prompt)
    const call = this._tail.then(() => this._native.ask(encoded))
    this._tail = call.then(() => undefined, () => undefined)
    return JSON.parse(await call)
  }

  stream(prompt) {
    if (this._finishing) {
      return (async function* () {
        throw new Error('session lease is finished')
      })()
    }
    const encoded = encodePrompt(prompt)
    const self = this
    let releaseTail
    const prevTail = this._tail
    this._tail = new Promise((resolve) => {
      releaseTail = resolve
    })

    return (async function* () {
      await prevTail
      let nativeStream = null
      let runPromise = null
      try {
        if (self._finishing) {
          throw new Error('session lease is finished')
        }
        nativeStream = self._native.openStream(encoded)
        runPromise = nativeStream.run()
        while (true) {
          const raw = await nativeStream.nextEvent()
          if (raw == null) break
          yield JSON.parse(raw)
        }
        const responseJson = await runPromise
        runPromise = null
        return JSON.parse(responseJson)
      } finally {
        if (nativeStream) {
          nativeStream.cancel()
        }
        if (runPromise) {
          await runPromise.catch(() => {})
        }
        releaseTail()
      }
    })()
  }

  cancel() {
    this._native.cancel()
  }

  drainEvents() {
    return JSON.parse(this._native.drainEvents())
  }

  async reset() {
    if (this._finishing) throw new Error('session lease is finished')
    const call = this._tail.then(() => this._native.reset())
    this._tail = call.then(() => undefined, () => undefined)
    await call
  }

  finish({ reset = false } = {}) {
    if (this._finishPromise) return this._finishPromise
    this._finishing = true
    this._finishPromise = this._tail
      .then(() => this._native.finish(reset))
      .then(() => undefined)
    return this._finishPromise
  }
}

class AgentPool {
  constructor(options) {
    if (!options || typeof options !== 'object') {
      throw new TypeError('pool options must be an object')
    }
    this._native = native.createPool(JSON.stringify(options))
  }

  async acquire(agentIndex) {
    const nativeLease = this._native.requestLease(agentIndex)
    try {
      const selectedAgent = await nativeLease.ready()
      return new SessionLease(nativeLease, selectedAgent)
    } catch (error) {
      nativeLease.cancel()
      throw error
    }
  }

  status() {
    return JSON.parse(this._native.statusJson())
  }

  async close({ drain = true, force = false } = {}) {
    return JSON.parse(await this._native.close(drain, force))
  }
}

module.exports = { AgentPool, SessionLease }
