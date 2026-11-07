'use strict'

const { test } = require('node:test')
const assert = require('node:assert/strict')
const { EventEmitter } = require('node:events')
const fs = require('node:fs')
const vm = require('node:vm')

const source = fs.readFileSync('shareweb/app.js', 'utf8')
const code = source.slice(source.indexOf('function hasP2P(t)'), source.indexOf('// ih 的 have'))

function scenario() {
  const torrent = new EventEmitter()
  torrent.wires = []
  const context = { setTimeout, clearTimeout, st: { have: new Set() }, addTorrentP: async () => torrent, p2pWaitMs: async () => 60 }
  vm.createContext(context)
  vm.runInContext(code, context)
  return { torrent, context }
}

test('等待完整做种者的 have-all，即使 tracker 没有报告种子数', async () => {
  const { torrent, context } = scenario()
  const result = context.pickSource({ entry: { ih: 'a' } })
  const wire = new EventEmitter()
  wire.peerPieces = { buffer: new Uint8Array() }
  setTimeout(() => { torrent.wires.push(wire); torrent.emit('wire', wire); wire.emit('have-all') }, 20)
  assert.equal(await result, 'peer')
  assert.equal(wire.listenerCount('have-all'), 0)
})

test('无源回退后，其他文件仍等待并连接到 peer', async () => {
  const { torrent, context } = scenario()
  assert.equal(await context.pickSource({ entry: { ih: 'a' } }), 'http')
  assert.equal(await context.pickSource({ entry: { ih: 'b' } }), 'http')
  const result = context.pickSource({ entry: { ih: 'c' } })
  const wire = new EventEmitter()
  wire.peerPieces = { buffer: Uint8Array.of(128) }
  setTimeout(() => { torrent.wires.push(wire); torrent.emit('wire', wire) }, 20)
  assert.equal(await result, 'peer')
  assert.equal(torrent.listenerCount('wire'), 0)
})
