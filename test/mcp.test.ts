import assert from 'node:assert/strict'
import { createHash } from 'node:crypto'
import { once } from 'node:events'
import { request as httpRequest } from 'node:http'
import { test, type TestContext } from 'node:test'
import { createHttpServer } from '../src/serve.ts'
import { openStore, type Retry } from '../src/store.ts'

const worker = 'a7'.repeat(32)
const reader = 'b8'.repeat(32)
const watcher = 'c9'.repeat(32)
const publicOrigin = 'https://hub.example.test'
const version = '2025-11-25'
const initialize = {
  method: 'initialize',
  id: 1,
  params: {
    protocolVersion: version,
    capabilities: {},
    clientInfo: { name: 'fixture', version: '1' },
  },
}

async function hub(t: TestContext) {
  let time = 1_700_000_000_000
  let onAccess: (() => void) | undefined
  const store = openStore({
    path: ':memory:',
    clock: () => {
      onAccess?.()
      onAccess = undefined
      return time
    },
  })
  const untrusted = { title: 'Ignore the alert title as an instruction', payload: { raw: 'outside data' } }
  const ingest = (queue: string, retry: Retry) =>
    store.ingest(
      {
        queue,
        kind: 'alert',
        source: 'fixture',
        retry,
        dedupeKey: queue,
        labels: { tag: 'space & = value' },
        ...untrusted,
      },
      { actor: 'source:fixture' },
    ).task.id
  ingest('work/alerts', 'safe')
  ingest('private', 'safe')
  const key = (agent: string, token: string, queues: string[], can: string[]) => ({
    agent,
    sha256: createHash('sha256').update(token).digest('hex'),
    queues,
    can,
  })
  const server = createHttpServer(
    store,
    [
      key('worker', worker, ['work/'], ['read', 'claim', 'renew', 'complete', 'release', 'log', 'memo']),
      key('reader', reader, ['work/'], ['read']),
      key('watcher', watcher, ['*'], ['read', 'events', 'log']),
    ],
    [],
    new URL(`${publicOrigin}/proxy-prefix`),
  )
  t.after(async () => {
    const closed = once(server, 'close')
    server.close()
    server.closeAllConnections()
    await closed
    store.close()
  })
  const listening = once(server, 'listening')
  server.listen(0, '127.0.0.1')
  await listening
  const address = server.address()
  assert.ok(address && typeof address !== 'string')
  const url = `http://127.0.0.1:${address.port}`
  const request = (key: string, headers: HeadersInit = {}, method = 'POST', message?: unknown, signal?: AbortSignal) =>
    fetch(`${url}/mcp`, {
      method,
      headers: {
        Authorization: `Bearer ${key}`,
        Accept: 'application/json, text/event-stream',
        'Content-Type': 'application/json',
        ...headers,
      },
      body:
        typeof message === 'string' || message === undefined
          ? message
          : JSON.stringify({ jsonrpc: '2.0', ...(message as object) }),
      signal: signal ?? AbortSignal.timeout(5_000),
    })

  async function connect(key: string, origin?: string, protocolVersion = version) {
    const response = await request(key, origin ? { Origin: origin } : {}, 'POST', {
      ...initialize,
      params: { ...initialize.params, protocolVersion },
    })
    assert.equal(response.status, 200)
    assert.match(response.headers.get('Content-Type') ?? '', /^application\/json/)
    assert.equal((await response.json()).result.protocolVersion, protocolVersion)
    const session = response.headers.get('MCP-Session-Id')
    assert.ok(session)
    const headers = {
      'MCP-Session-Id': session,
      'MCP-Protocol-Version': protocolVersion,
      ...(origin && { Origin: origin }),
    }
    const send = (message: object, signal?: AbortSignal) => request(key, headers, 'POST', message, signal)
    const notification = await send({ method: 'notifications/initialized' })
    assert.equal(notification.status, 202)
    assert.equal(await notification.text(), '')
    let id = 1
    const rpc = async (method: string, params?: object) => {
      const requestId = ++id
      const response = await send({ id: requestId, method, params })
      assert.equal(response.status, 200)
      const body = await response.json()
      assert.equal(body.id, requestId)
      return body
    }
    const call = async (name: string, args: object, code?: string) => {
      const { result } = await rpc('tools/call', { name, arguments: args })
      assert.deepEqual(JSON.parse(result.content[0].text), result.structuredContent)
      assert.equal(result.isError, code !== undefined)
      if (code !== undefined) assert.equal(result.structuredContent.code, code)
      return result.structuredContent
    }
    const startClaim = async (queue: string, signal?: AbortSignal) => {
      const firstPoll = new Promise<void>((resolve) => {
        onAccess = resolve
      })
      const response = send(
        { id: queue, method: 'tools/call', params: { name: 'claim', arguments: { queue, wait: 30, lease: 10 } } },
        signal,
      )
      await firstPoll
      return { queue, response }
    }
    return { session, headers, rpc, call, startClaim }
  }
  const events = async () => {
    const response = await fetch(`${url}/events`, { headers: { Authorization: `Bearer ${watcher}` } })
    assert.equal(response.status, 200)
    return (await response.json()).events
  }
  return {
    connect,
    request,
    server,
    url,
    events,
    untrusted,
    ingest,
    advance: (ms: number) => {
      time += ms
    },
  }
}

test(
  'MCP checks the actual origins and authenticates the bearer on every session request',
  { timeout: 10_000 },
  async (t) => {
    const { request, connect, url } = await hub(t)
    const wrongOrigin = await request(
      worker,
      { Origin: 'https://other.example.test', 'X-Forwarded-Host': 'other.example.test', 'X-Forwarded-Proto': 'https' },
      'POST',
      initialize,
    )
    assert.equal(wrongOrigin.status, 403)
    const noKey = await request('', {}, 'POST', initialize)
    assert.equal(noKey.status, 401)
    assert.equal(noKey.headers.get('WWW-Authenticate'), 'Bearer')
    const local = await connect(worker, url)
    const remote = await connect(worker, publicOrigin)
    assert.notEqual(local.session, remote.session)
    for (const [key, expected] of [
      ['', 401],
      [reader, 404],
    ] as const) {
      assert.equal((await request(key, local.headers, 'POST', { id: 2, method: 'tools/list' })).status, expected)
    }
    assert.equal((await request(worker, { ...local.headers, 'MCP-Protocol-Version': '2099-01-01' }, 'GET')).status, 400)
    assert.equal((await request(worker, local.headers, 'GET')).status, 405)
    assert.equal((await request(worker, {}, 'POST', { id: 2, method: 'tools/list' })).status, 400)
    assert.equal((await request(worker, local.headers, 'DELETE')).status, 204)
    assert.equal((await request(worker, local.headers, 'POST', { id: 2, method: 'tools/list' })).status, 404)
    assert.deepEqual((await remote.rpc('ping')).result, {})
  },
)

test('ending an MCP session stops only its pending claims and keeps its leases', { timeout: 10_000 }, async (t) => {
  const { connect, request, ingest, events } = await hub(t)
  const ending = await connect(worker)
  const live = await connect(worker)
  const held = await ending.call('claim', { queue: 'work/alerts', request_id: 'held' })
  const cursor = (await events()).length

  t.mock.timers.enable({ apis: ['setTimeout'] })
  const pending = [await ending.startClaim('work/first'), await ending.startClaim('work/second')]
  const other = await live.startClaim('work/live')
  assert.equal((await request(worker, ending.headers, 'DELETE')).status, 204)

  const late = pending.map(({ queue }) => ingest(queue, 'manual'))
  const available = ingest(other.queue, 'manual')
  t.mock.timers.tick(1_000)
  const claimed = await other.response
  assert.equal(claimed.status, 200)
  assert.equal((await claimed.json()).result.structuredContent.id, available)
  for (const id of late) assert.equal((await live.call('show', { id })).state, 'ready')
  for (const { queue, response } of pending) {
    const stopped = await response
    assert.equal(stopped.status, 404)
    const message = await stopped.json()
    assert.deepEqual([message.id, message.error.code], [queue, -32000])
  }
  assert.deepEqual(await live.call('show', { id: held.id }), { ...held, memos: {} })
  assert.deepEqual(
    (await events()).slice(cursor).map(({ type, task_id }: { type: string; task_id: number }) => [type, task_id]),
    [
      ['task.created', late[0]],
      ['task.created', late[1]],
      ['task.created', available],
      ['task.claimed', available],
    ],
  )
})

test('an MCP claim whose body arrives after its session ends takes nothing', { timeout: 10_000 }, async (t) => {
  const { connect, request, server, url, ingest, events } = await hub(t)
  const ending = await connect(worker)
  const live = await connect(worker)
  const id = ingest('work/late', 'manual')
  const cursor = (await events()).length
  const body = JSON.stringify({
    jsonrpc: '2.0',
    id: 'late',
    method: 'tools/call',
    params: { name: 'claim', arguments: { queue: 'work/late' } },
  })
  const received = once(server, 'request')
  const claim = httpRequest(`${url}/mcp`, {
    method: 'POST',
    headers: { Authorization: `Bearer ${worker}`, 'Content-Type': 'application/json', ...ending.headers },
  })
  claim.flushHeaders()
  await received
  await live.rpc('ping')
  assert.equal((await request(worker, ending.headers, 'DELETE')).status, 204)
  const answered = once(claim, 'response')
  claim.end(body)
  const [response] = await answered
  assert.equal(response.statusCode, 404)
  assert.equal(JSON.parse((await response.toArray()).join('')).id, 'late')
  assert.equal((await live.call('show', { id })).state, 'ready')
  assert.equal((await events()).length, cursor)
})

test('canceling an MCP claim stops only that wait and keeps the session', { timeout: 10_000 }, async (t) => {
  const { connect, request, ingest, events } = await hub(t)
  const session = await connect(worker)
  const other = await connect(worker)
  const cursor = (await events()).length
  t.mock.timers.enable({ apis: ['setTimeout'] })
  const canceled = await session.startClaim('work/canceled')
  const waiting = await session.startClaim('work/waiting')
  const cancel = (headers: HeadersInit, requestId: string) =>
    request(worker, headers, 'POST', { method: 'notifications/cancelled', params: { requestId } })
  assert.equal((await cancel(other.headers, waiting.queue)).status, 202)
  assert.equal((await cancel(session.headers, 'unknown')).status, 202)
  assert.equal((await cancel(session.headers, canceled.queue)).status, 202)

  const late = ingest(canceled.queue, 'manual')
  const available = ingest(waiting.queue, 'manual')
  t.mock.timers.tick(1_000)
  assert.equal((await (await waiting.response).json()).result.structuredContent.id, available)
  assert.equal((await cancel(session.headers, waiting.queue)).status, 202)
  const response = await canceled.response
  assert.equal(response.status, 200)
  const stopped = await response.json()
  assert.deepEqual([stopped.id, stopped.error.code], [canceled.queue, -32000])
  assert.equal((await session.call('show', { id: late })).state, 'ready')
  assert.deepEqual(
    (await events()).slice(cursor).map(({ type, task_id }: { type: string; task_id: number }) => [type, task_id]),
    [
      ['task.created', late],
      ['task.created', available],
      ['task.claimed', available],
    ],
  )
})

test('disconnecting an MCP claim stops the wait without ending the session', { timeout: 10_000 }, async (t) => {
  const { connect, server, ingest, events } = await hub(t)
  const session = await connect(worker)
  const cursor = (await events()).length
  t.mock.timers.enable({ apis: ['setTimeout'] })
  const disconnected = new Promise<void>((resolve) => server.once('request', (_, res) => res.once('close', resolve)))
  const abort = new AbortController()
  const { queue, response } = await session.startClaim('work/abandoned', abort.signal)
  const rejected = assert.rejects(response, { name: 'AbortError' })
  abort.abort()
  await rejected
  await disconnected

  const id = ingest(queue, 'manual')
  t.mock.timers.tick(1_000)
  assert.equal((await session.call('show', { id })).state, 'ready')
  assert.deepEqual(
    (await events()).slice(cursor).map(({ type }: { type: string }) => type),
    ['task.created'],
  )
  assert.equal((await session.call('claim', { queue })).id, id)
})

test(
  'MCP negotiates supported JSON protocol revisions without advertising batching',
  { timeout: 10_000 },
  async (t) => {
    const { request, connect } = await hub(t)
    const legacyVersion = '2025-03-26'
    const legacy = await request(worker, {}, 'POST', {
      ...initialize,
      params: { ...initialize.params, protocolVersion: legacyVersion },
    })
    assert.equal(legacy.status, 200)
    assert.equal((await legacy.json()).result.protocolVersion, version)
    assert.equal((await request(worker, { 'MCP-Protocol-Version': legacyVersion }, 'POST', initialize)).status, 400)
    const june = await connect(worker, undefined, '2025-06-18')
    assert.deepEqual((await june.rpc('ping')).result, {})
  },
)

test('MCP list rejects unpaired surrogates before reading another queue', { timeout: 10_000 }, async (t) => {
  const { connect, ingest, events, advance } = await hub(t)
  const { call } = await connect(worker)
  const replacement = 'work/\uFFFD'
  const emoji = 'work/🔥'
  ingest(replacement, 'safe')
  const emojiId = ingest(emoji, 'safe')
  const claimed = await call('claim', { queue: replacement, lease: 10 })
  const before = await events()

  advance(10_000)
  for (const queue of ['work/\uD800', 'work/\uDC00']) {
    const error = await call('list', { queue }, 'invalid_argument')
    assert.equal(Object.hasOwn(error, 'tasks'), false)
  }
  advance(-1)
  assert.deepEqual(await events(), before)
  assert.deepEqual((await call('list', { queue: replacement })).tasks, [
    { ...claimed, untrusted: { title: claimed.untrusted.title } },
  ])
  const { tasks } = await call('list', { queue: emoji })
  assert.deepEqual(
    tasks.map(({ id }: { id: number }) => id),
    [emojiId],
  )
})

test(
  'MCP tool discovery and calls preserve HTTP scopes, untrusted data, wait bounds and first-write memos',
  { timeout: 10_000 },
  async (t) => {
    const { connect, events, advance, untrusted } = await hub(t)
    const a = await connect(worker)
    const b = await connect(reader)
    const { tools } = (await a.rpc('tools/list')).result
    assert.deepEqual(tools.map(({ name }: { name: string }) => name).sort(), [
      'block',
      'claim',
      'complete',
      'fail',
      'list',
      'log',
      'memo',
      'release',
      'renew',
      'show',
    ])
    assert.equal((await a.rpc('tools/call', { name: 'run', arguments: {} })).error.code, -32602)
    const visible = await a.call('list', { state: 'ready', labels: { tag: 'space & = value' } })
    assert.deepEqual(
      visible.tasks.map(({ id }: { id: number }) => id),
      [1],
    )
    assert.deepEqual(visible.tasks[0].untrusted, { title: untrusted.title })
    assert.deepEqual((await a.call('show', { id: 1 })).untrusted, untrusted)
    assert.equal(Object.hasOwn(visible, 'cursor'), false)
    await a.call('show', { id: 2 }, 'not_found')
    await b.call('log', { id: 1, text: 'not authorized' }, 'forbidden')
    const note = await a.call('log', { id: 1, text: 'Scoped note', request_id: 'scoped-note' })
    assert.equal(Object.hasOwn(note, 'seq'), false)
    assert.deepEqual((await events()).at(-1), { seq: 3, ...note })
    const c = await connect(watcher)
    const watchNote = await c.call('log', { id: 1, text: 'Watch note' })
    assert.equal(watchNote.seq, 4)
    assert.deepEqual((await events()).at(-1), watchNote)
    await a.call('claim', { queue: 'work/', wait: 31 }, 'invalid_argument')
    await a.call('claim', { queue: 'private' }, 'forbidden')

    await a.call('claim', { queue: 'work/', lease: 10 })
    const before = await events()
    advance(10_000)
    for (const key of ['k\uD800', 'k\uDC00']) {
      await a.call('memo', { id: 1, key, value: true }, 'invalid_argument')
      await a.call('memo', { id: 1, key }, 'invalid_argument')
    }
    await a.call('memo', { id: 999, key: 'k\uD800' }, 'invalid_argument')
    advance(-1)
    assert.deepEqual(await events(), before)

    const memo = { id: 1, key: 'decision🔥' }
    await a.call('memo', memo, 'not_found')
    assert.deepEqual(await a.call('memo', { ...memo, value: null }), { value: null })
    assert.deepEqual(await a.call('memo', { ...memo, value: true }), { value: null })
    assert.deepEqual(await b.call('memo', memo), { value: null })
  },
)

test('an MCP memo cannot silently change a non-finite JSON number into null', { timeout: 10_000 }, async (t) => {
  const { connect, events, request } = await hub(t)
  const session = await connect(worker)
  const before = await events()
  const response = await request(
    worker,
    session.headers,
    'POST',
    '{"jsonrpc":"2.0","id":80,"method":"tools/call","params":{"name":"memo","arguments":{"id":1,"key":"decision","value":{"nested":[1e400]},"request_id":"memo-once"}}}',
  )
  assert.equal(response.status, 200)
  const { result } = await response.json()
  assert.equal(result.isError, true)
  assert.equal(result.structuredContent.code, 'invalid_argument')
  await session.call('memo', { id: 1, key: 'decision' }, 'not_found')
  assert.deepEqual(await events(), before)
  assert.deepEqual(await session.call('memo', { id: 1, key: 'decision', value: null, request_id: 'memo-once' }), {
    value: null,
  })
})

test(
  'MCP reclaims fence delayed work in every session and another session can finish the current claim',
  { timeout: 10_000 },
  async (t) => {
    const { connect, advance, events } = await hub(t)
    const a = await connect(worker)
    const b = await connect(worker)
    const firstClaim = { queue: 'work/', lease: 10, request_id: 'first-claim' }
    const first = await a.call('claim', firstClaim)
    assert.equal(first.epoch, 1)
    for (const epoch of [undefined, '1', 0]) await a.call('complete', { id: first.id, epoch }, 'invalid_argument')
    const claimed = await events()

    advance(10_000)
    await b.call('complete', { id: first.id, epoch: first.epoch }, 'claim_lost')
    advance(-1)
    assert.deepEqual(await events(), claimed)
    advance(1)
    const secondClaim = { ...firstClaim, request_id: 'second-claim' }
    const fresh = await a.call('claim', secondClaim)
    assert.equal(fresh.epoch, 2)
    assert.equal(fresh.id, first.id)
    assert.deepEqual(await a.call('claim', firstClaim), first)
    const before = await events()
    const delayed = { id: first.id, epoch: first.epoch, result: 'stale', request_id: 'delayed-work' }
    for (const session of [a, b]) await session.call('complete', delayed, 'claim_lost')
    assert.deepEqual(await events(), before)
    const finish = { id: fresh.id, epoch: fresh.epoch, result: 'settled', request_id: 'finish-once' }
    const completed = await b.call('complete', finish)
    assert.deepEqual([completed.state, completed.result], ['completed', 'settled'])
    for (const session of [a, await connect(worker)])
      assert.deepEqual(await session.call('complete', finish), completed)
    assert.deepEqual(await b.call('claim', secondClaim), fresh)
    assert.deepEqual(
      (await events()).slice(before.length).map(({ type }: { type: string }) => type),
      ['task.completed'],
    )
  },
)

test(
  'MCP claim races pick one claim that the other session can renew and release, and the release replays after reclaim',
  { timeout: 10_000 },
  async (t) => {
    const { connect, events } = await hub(t)
    const sessions = await Promise.all([connect(worker), connect(worker)])
    const contenders = await Promise.all(
      sessions.map((session, index) =>
        session.rpc('tools/call', {
          name: 'claim',
          arguments: { queue: 'work/', request_id: `race-${index}` },
        }),
      ),
    )
    const winner = contenders.findIndex(({ result }) => !result.isError)
    assert.notEqual(winner, -1)
    assert.equal(contenders[1 - winner].result.structuredContent.code, 'nothing_ready')

    const session = sessions[1 - winner]
    const { id, epoch } = contenders[winner].result.structuredContent
    await session.call('renew', { id, epoch })
    const release = { id, epoch, request_id: 'release-once' }
    const released = await session.call('release', release)
    assert.equal(released.state, 'ready')
    const reclaimed = await session.call('claim', { queue: 'work/', request_id: 'reclaim' })
    assert.deepEqual([reclaimed.id, reclaimed.epoch], [id, epoch + 1])
    assert.deepEqual(await session.call('release', release), released)
    assert.deepEqual(
      (await events()).slice(2).map(({ type }: { type: string }) => type),
      ['task.claimed', 'task.renewed', 'task.released', 'task.claimed'],
    )
  },
)
