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

test('tracker 报告池内无其他 peer 时立刻回退 HTTP，不干等超时', async () => {
  const { torrent, context } = scenario()
  const tracker = new EventEmitter()
  torrent.discovery = { tracker }
  const t0 = Date.now()
  const result = context.pickSource({ entry: { ih: 'empty' } })
  setTimeout(() => tracker.emit('update', { complete: 0, incomplete: 1 }), 5)
  assert.equal(await result, 'http')
  assert.ok(Date.now() - t0 < 45, '应提前回退而非等满 60ms 超时')
  assert.equal(tracker.listenerCount('update'), 0)
})

test('tracker 报告有其他 seed 或 leech 时继续等待 peer 建链', async () => {
  const { torrent, context } = scenario()
  const tracker = new EventEmitter()
  torrent.discovery = { tracker }
  const result = context.pickSource({ entry: { ih: 'has-peer' } })
  setTimeout(() => tracker.emit('update', { complete: 0, incomplete: 2 }), 5)
  setTimeout(() => tracker.emit('update', { complete: 1, incomplete: 1 }), 10)
  setTimeout(() => {
    const wire = new EventEmitter()
    wire.peerPieces = { buffer: new Uint8Array() }
    torrent.wires.push(wire)
    torrent.emit('wire', wire)
    wire.emit('have-all')
  }, 20)
  assert.equal(await result, 'peer')
  assert.equal(tracker.listenerCount('update'), 0)
})

test('服务器带宽/性能冗余（p2pWaitMs=0）时跳过建池直接走 HTTP', async () => {
  const torrent = new EventEmitter()
  torrent.wires = []
  let added = 0
  const context = {
    setTimeout, clearTimeout,
    st: { have: new Set(), torrents: new Map() },
    addTorrentP: async () => { added++; return torrent },
    p2pWaitMs: async () => 0,
  }
  vm.createContext(context)
  vm.runInContext(code, context)
  const file = { entry: { ih: 'redundant' } }
  assert.equal(await context.pickSource(file), 'http')
  assert.equal(file.p2pReason, 'direct')
  assert.equal(added, 0)
})

test('p2pWaitMs=0 但本地已有活跃 peer 连接时仍可直接复用 P2P', async () => {
  const torrent = new EventEmitter()
  const wire = new EventEmitter()
  wire.isSeeder = true
  torrent.wires = [wire]
  const context = {
    setTimeout, clearTimeout,
    st: { have: new Set(), torrents: new Map([['warm', torrent]]) },
    addTorrentP: async () => torrent,
    p2pWaitMs: async () => 0,
  }
  vm.createContext(context)
  vm.runInContext(code, context)
  assert.equal(await context.pickSource({ entry: { ih: 'warm' } }), 'peer')
})
