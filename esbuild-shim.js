// 浏览器垫片：webtorrent 及其依赖假定 node 全局存在
import process from 'process'
import { Buffer } from 'buffer'
// self 全浏览器可用（主线程/worker、老核都是）；globalThis 要 Chromium 71+，
// 老核在这里 ReferenceError 会让整个 bundle 一行不执行
self.process = process
self.Buffer = Buffer
export { process, Buffer }
