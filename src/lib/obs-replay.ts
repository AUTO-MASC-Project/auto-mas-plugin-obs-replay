import { createHash, randomUUID } from 'node:crypto'
import { resolve } from 'node:path'
import WebSocket, { type RawData } from 'ws'

type Message = { op: number; d: Record<string, unknown> }
type Connection = { port: number; password: string }

function object(value: unknown): Record<string, unknown> {
  return value && typeof value === 'object' && !Array.isArray(value) ? value as Record<string, unknown> : {}
}

function awaitMessage(socket: WebSocket, signal: AbortSignal, match: (message: Message) => boolean, send?: Message): Promise<Message> {
  return new Promise((accept, reject) => {
    const detach = () => {
      socket.off('message', received)
      socket.off('error', failed)
      socket.off('close', closed)
      signal.removeEventListener('abort', aborted)
    }
    const fail = (message: string) => { detach(); reject(new Error(message)) }
    const failed = () => fail('无法连接本机 OBS WebSocket')
    const closed = (code: number) => fail(code === 4009 ? 'OBS WebSocket 密码不正确' : 'OBS WebSocket 已断开')
    const aborted = () => fail('等待 OBS 响应超时或已取消')
    const received = (data: RawData, binary: boolean) => {
      if (binary) return fail('OBS 返回了不受支持的消息格式')
      let envelope: Record<string, unknown>
      try { envelope = object(JSON.parse(data.toString())) }
      catch { return fail('OBS 返回的消息格式无效') }
      if (typeof envelope.op !== 'number') return fail('OBS 返回的消息格式无效')
      const message = { op: envelope.op, d: object(envelope.d) }
      if (match(message)) { detach(); accept(message) }
    }
    if (signal.aborted) return aborted()
    if (socket.readyState > WebSocket.OPEN) return closed(1006)
    socket.on('message', received)
    socket.once('error', failed)
    socket.once('close', closed)
    signal.addEventListener('abort', aborted, { once: true })
    if (send) {
      try { socket.send(JSON.stringify(send), error => { if (error) failed() }) }
      catch { failed() }
    }
  })
}

async function request(socket: WebSocket, signal: AbortSignal, requestType: string, allowFailure = false) {
  const requestId = randomUUID()
  const { d } = await awaitMessage(socket, signal, message => message.op === 7 && message.d.requestId === requestId,
    { op: 6, d: { requestType, requestId } })
  if (d.requestType !== requestType) throw new Error('OBS 返回的请求类型不匹配')
  const status = object(d.requestStatus)
  if (status.result !== true) {
    if (allowFailure) return undefined
    throw new Error('OBS 请求失败 (' + requestType + (typeof status.code === 'number' ? ', ' + status.code : '') + ')')
  }
  return object(d.responseData)
}

async function withConnection<T>(connection: Connection, cancelled: AbortSignal, use: (socket: WebSocket, signal: AbortSignal) => Promise<T>): Promise<T> {
  cancelled.throwIfAborted()
  if (!connection.password) throw new Error('请配置 OBS WebSocket 密码')
  if (!Number.isInteger(connection.port) || connection.port < 1 || connection.port > 65535) throw new Error('OBS WebSocket 端口无效')
  const signal = AbortSignal.any([cancelled, AbortSignal.timeout(15_000)])
  const socket = new WebSocket('ws://127.0.0.1:' + connection.port, 'obswebsocket.json', {
    followRedirects: false, handshakeTimeout: 4_000, maxPayload: 64 * 1024, perMessageDeflate: false,
  })
  // A failed or cancelled handshake can emit an error during termination.
  socket.on('error', () => {})
  try {
    const { d } = await awaitMessage(socket, signal, message => message.op === 0)
    const { salt, challenge } = object(d.authentication)
    if (typeof salt !== 'string' || !salt || typeof challenge !== 'string' || !challenge ||
      typeof d.rpcVersion !== 'number' || d.rpcVersion < 1) throw new Error('本机 OBS 必须使用启用密码认证的 WebSocket 5')
    const digest = (value: string) => createHash('sha256').update(value).digest('base64')
    const authentication = digest(digest(connection.password + salt) + challenge)
    await awaitMessage(socket, signal, message => message.op === 2 && message.d.negotiatedRpcVersion === 1,
      { op: 1, d: { rpcVersion: 1, authentication, eventSubscriptions: 1 << 6 } })
    return await use(socket, signal)
  } finally { socket.terminate() }
}

export function replayBufferActive(connection: Connection, signal: AbortSignal) {
  return withConnection(connection, signal, async (socket, connected) =>
    (await request(socket, connected, 'GetReplayBufferStatus'))?.outputActive === true)
}

function filenameKey(value: unknown) {
  if (typeof value !== 'string' || !value) return ''
  const path = resolve(value)
  return process.platform === 'win32' ? path.toLowerCase() : path
}

export function saveReplayBuffer(connection: Connection, signal: AbortSignal) {
  return withConnection(connection, signal, async (socket, connected) => {
    const status = await request(socket, connected, 'GetReplayBufferStatus')
    if (status?.outputActive !== true) throw new Error('OBS 重放缓冲区尚未运行')
    const previous = await request(socket, connected, 'GetLastReplayBufferReplay', true)
    const started = Date.now()
    const previousPath = filenameKey(previous?.savedReplayPath)
    const savedEvent = awaitMessage(socket, connected, message => {
      if (message.op !== 5 || message.d.eventType !== 'ReplayBufferSaved') return false
      const path = filenameKey(object(message.d.eventData).savedReplayPath)
      return !!path && path !== previousPath
    })
    const [, saved] = await Promise.all([request(socket, connected, 'SaveReplayBuffer'), savedEvent])
    const path = object(saved.d.eventData).savedReplayPath as string
    const latest = await request(socket, connected, 'GetLastReplayBufferReplay')
    if (filenameKey(path) !== filenameKey(latest?.savedReplayPath)) throw new Error('OBS 返回的回放文件与本次保存事件不一致')
    return { path, started }
  })
}
