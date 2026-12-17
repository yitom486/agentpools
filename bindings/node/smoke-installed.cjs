'use strict'

// The final npm layout has a separate platform package, unlike a local napi build.
const { resolve } = require('node:path')
const root = resolve(process.argv[2])
const { AgentPool } = require(root)
if (typeof AgentPool.prototype.acquireFresh !== 'function' ||
    typeof AgentPool.prototype.askFreshBatch !== 'function') {
  throw new Error('Incomplete AgentPools package')
}
console.log('Loaded the packaged AgentPools native addon')
