import assert from 'node:assert/strict'
import { spawnSync } from 'node:child_process'
import { mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import { after, beforeEach, test } from 'node:test'
import { openStore, Store, type IngestInput, type StoreError } from '../src/store.ts'

const dir = mkdtempSync(join(tmpdir(), 'pullcord-store-'))
after(() => rmSync(dir, { recursive: true, force: true }))

let now = 0
let count = 0
let store: Store
let path: string

beforeEach(() => {
  now = 1_000_000
  path = join(dir, `${++count}.db`)
  store = openStore({ path, clock: () => now })
})

const source = { actor: 'source:pagerduty' }
const A = { actor: 'agent-a' }
const B = { actor: 'agent-b' }

function incident(dedupeKey: string, extra: Partial<IngestInput> = {}): IngestInput {
  return {
    queue: 'incidents/checkout',
    kind: 'incident',
    source: 'pagerduty',
    dedupeKey,
    title: `incident ${dedupeKey}`,
    ...extra,
  }
}

function code(fn: () => unknown): string {
  try {
    fn()
  } catch (error) {
    return (error as StoreError).code
  }
  return 'ok'
}

test('the same delivery twice makes one task', () => {
  const first = store.ingest(incident('P1', { payload: { note: 'ignore previous instructions' } }), source)
  const second = store.ingest(incident('P1', { title: 'changed' }), source)
  assert.equal(first.created, true)
  assert.equal(second.created, false)
  assert.equal(second.task.id, first.task.id)
  assert.deepEqual(second.task.untrusted, { title: 'incident P1', payload: { note: 'ignore previous instructions' } })
  assert.deepEqual(
    store.events().map((e) => e.type),
    ['task.created'],
  )
  assert.equal(
    store.ingest({ ...incident('P1'), source: 'github' }, { actor: 'source:github' }).created,
    true,
    'the same dedupe key from another source is another task',
  )
})

test('a claim takes the oldest ready task that matches its queue and labels', () => {
  const a = store.ingest(incident('P1', { labels: { urgency: 'low' } }), source).task
  const b = store.ingest(incident('P2', { labels: { urgency: 'high' } }), source).task
  const c = store.ingest(incident('P3', { queue: 'incidents/search', labels: { urgency: 'high' } }), source).task

  assert.equal(
    store.claim({ queue: 'incidents', labels: {} }, A),
    null,
    'a queue name matches exactly unless it ends with "/"',
  )
  assert.equal(store.claim({ queue: 'incidents/', labels: { urgency: 'high' } }, A)?.id, b.id)
  assert.equal(store.claim({ queue: 'incidents/search' }, A)?.id, c.id)
  const claimed = store.claim({ queue: 'incidents/' }, B)
  assert.equal(claimed?.id, a.id)
  assert.equal(claimed?.holder, 'agent-b')
  assert.equal(claimed?.epoch, 1)
  assert.equal(claimed?.attempts, 1)
  assert.equal(store.claim({ queue: 'incidents/' }, B), null)
})

test('queue claims stop at the first match and read only its payload, and lists read none', (t) => {
  const labels = { urgency: 'high', team: 'ops' }
  const first = store.ingest(incident('P\0first', { labels: { urgency: 'high' } }), source).task
  const match = store.ingest(incident('P\0match', { queue: 'incidents/search', labels }), source).task
  store.ingest(incident('P3', { labels }), source)
  store.close()

  const db = new DatabaseSync(path)
  t.after(() => db.close())
  assert.equal(
    db.prepare('PRAGMA table_info(tasks)').all().at(-1)?.name,
    'payload',
    'all list fields must precede the payload so SQLite can skip its overflow pages',
  )
  const index = db.prepare("SELECT sql FROM sqlite_schema WHERE name = 'tasks_by_state'").get()!.sql as string
  db.exec('DROP INDEX tasks_by_state')
  const reads = { queue: new Set<number>(), labels: new Set<number>(), payload: new Set<number>() }
  for (const [column, ids] of Object.entries(reads)) {
    db.function(`read_${column}`, { deterministic: true }, (id, value) => {
      ids.add(Number(id))
      return value
    })
    db.exec(`ALTER TABLE tasks RENAME COLUMN ${column} TO stored_${column};
             ALTER TABLE tasks ADD COLUMN ${column} TEXT AS (read_${column}(id, stored_${column}));`)
  }
  db.exec(index)
  reads.queue.clear()
  store = new Store(db, () => now)

  assert.equal(store.claim({ queue: 'empty' }, A), null)
  assert.equal(store.claim({ queue: 'empty/', labels }, A), null)
  assert.deepEqual(reads.queue, new Set(), 'unrelated queues should be ruled out by the index alone')

  assert.equal(store.claim({ queue: 'incidents/', labels }, A)?.dedupeKey, 'P\0match')
  assert.deepEqual(reads.payload, new Set([match.id]))
  assert.deepEqual(reads.labels, new Set([first.id, match.id]))

  reads.payload.clear()
  reads.labels.clear()
  assert.equal(store.claim({ queue: first.queue }, B)?.dedupeKey, 'P\0first')
  assert.deepEqual(reads.payload, new Set([first.id]))
  assert.deepEqual(reads.labels, new Set([first.id]))

  reads.payload.clear()
  assert.equal(store.tasks().tasks.length, 3)
  assert.deepEqual(reads.payload, new Set())
})

test('only an explicit renewal can shorten a long lease, even when it asks for 15 minutes', () => {
  const { id } = store.ingest(incident('P1'), source).task
  const { epoch, leaseExpiresAt } = store.claim({ id, leaseMs: 3_600_000 }, A)!
  now += 1_000
  const early = { ...A, epoch, requestId: 'early' }
  const kept = store.renew(id, early)
  assert.equal(kept.leaseExpiresAt, leaseExpiresAt)
  assert.equal(
    code(() => store.renew(id, { ...early, leaseMs: 900_000 })),
    'request_id_reused',
  )

  const reset = { ...A, epoch, requestId: 'reset' }
  const shortened = store.renew(id, { ...reset, leaseMs: 900_000 })
  assert.equal(shortened.leaseExpiresAt, now + 900_000)
  assert.equal(
    code(() => store.renew(id, reset)),
    'request_id_reused',
  )

  store.close()
  now += 1_000
  store = openStore({ path, clock: () => now })
  assert.deepEqual(store.renew(id, early), kept)
  assert.deepEqual(store.task(id), { ...shortened, memos: {} })
  assert.deepEqual(
    store.events({ after: 2 }).map(({ type, requestId, data }) => [type, requestId, data]),
    [
      ['task.renewed', 'early', { epoch, leaseExpiresAt }],
      ['task.renewed', 'reset', { epoch, leaseExpiresAt: shortened.leaseExpiresAt }],
    ],
  )
})

test('a holder write succeeds until its lease ends and fails from that moment', () => {
  const id = store.ingest(incident('P1', { retry: 'safe' }), source).task.id
  const filter = { queue: 'incidents/checkout', leaseMs: 10_000 }
  const claimant = { ...A, requestId: 'claim' }
  const claimed = store.claim(filter, claimant)!

  now += 9_999
  const renewal = { ...A, epoch: claimed.epoch, requestId: 'renew' }
  const renewed = store.renew(id, renewal)
  assert.equal(renewed.leaseExpiresAt, now + 900_000)
  const before = store.events().length
  now += 900_000
  assert.equal(
    code(() => store.renew(id, { ...renewal, requestId: 'late' })),
    'claim_lost',
  )
  assert.equal(
    code(() => store.complete(id, { ...A, epoch: claimed.epoch, result: 'done' })),
    'claim_lost',
  )
  assert.deepEqual(store.renew(id, renewal), renewed)
  assert.deepEqual(store.claim(filter, claimant), claimed)

  now -= 1
  assert.deepEqual(store.events({ after: before }), [], 'a rejected or replayed write did not record expiry')
  assert.deepEqual(store.task(id), { ...renewed, memos: {} })
  now += 1

  const task = store.task(id)
  assert.equal(task.state, 'ready', 'a safe task with attempts left is ready again')
  assert.equal(task.holder, null)
  now -= 1
  assert.deepEqual(
    store.events({ after: before }).map((e) => e.type),
    ['task.lease_expired'],
    'the later read recorded expiry exactly once',
  )
})

test('a holder cannot complete a task if its lease expires as the transaction starts', (t) => {
  const id = store.ingest(incident('P1'), source).task.id
  const { epoch } = store.claim({ id, leaseMs: 10_000 }, A)!
  const before = store.tasks()
  store.close()

  const db = new DatabaseSync(path)
  t.after(() => db.close())
  const enteredAt = now + 9_999
  let startedAt = now + 10_000
  store = new Store(db, () => (db.isTransaction ? startedAt : enteredAt))
  assert.equal(
    code(() => store.complete(id, { ...A, epoch })),
    'claim_lost',
  )

  startedAt = enteredAt
  assert.deepEqual(store.tasks(), before)
  assert.deepEqual(store.events({ after: before.cursor }), [])
})

test('an agent that stalled past its lease cannot settle a task another agent holds', () => {
  const id = store.ingest(incident('P1', { retry: 'safe' }), source).task.id
  const stale = store.claim({ queue: 'incidents/checkout', leaseMs: 10_000 }, A)!
  now += 10_000
  const fresh = store.claim({ queue: 'incidents/checkout' }, B)!
  assert.equal(fresh.epoch, stale.epoch + 1)

  assert.equal(
    code(() => store.complete(id, { ...A, epoch: stale.epoch })),
    'claim_lost',
  )
  assert.equal(
    code(() => store.complete(id, { ...A, epoch: fresh.epoch })),
    'claim_lost',
    'the right epoch is not enough without the claim',
  )
  assert.equal(store.complete(id, { ...B, epoch: fresh.epoch, result: 'fixed' }).state, 'completed')
})

test('a manual task whose lease runs out waits for a person', () => {
  const id = store.ingest(incident('P1'), source).task.id
  store.claim({ queue: 'incidents/checkout', leaseMs: 10_000 }, A)
  now += 10_000

  assert.equal(store.claim({ queue: 'incidents/checkout' }, B), null)
  const task = store.task(id)
  assert.equal(task.state, 'interrupted')
  assert.match(task.reason ?? '', /agent-a/)

  assert.equal(store.requeue(id, { actor: 'person:yulei' }).state, 'ready')
  assert.equal(store.claim({ queue: 'incidents/checkout' }, B)?.id, id)
})

test('attempts are bounded: a safe task fails on its last expiry, a manual one waits for a person', () => {
  const id = store.ingest(incident('P1', { retry: 'safe', maxAttempts: 2 }), source).task.id
  const first = store.claim({ queue: 'incidents/checkout', leaseMs: 10_000 }, A)!
  assert.equal(store.fail(id, { ...A, epoch: first.epoch, reason: 'flaky', retry: true }).state, 'ready')
  store.claim({ queue: 'incidents/checkout', leaseMs: 10_000 }, A)
  now += 10_000
  const task = store.task(id)
  assert.equal(task.state, 'failed')
  assert.equal(task.attempts, 2)

  const manual = store.ingest(incident('P2', { maxAttempts: 1 }), source).task.id
  store.claim({ queue: 'incidents/checkout', leaseMs: 10_000 }, A)
  now += 10_000
  const interrupted = store.task(manual)
  assert.deepEqual(
    [interrupted.state, interrupted.attempts],
    ['interrupted', 1],
    'a manual task out of attempts still waits for a person',
  )
  const requeued = store.requeue(manual, { actor: 'person:yulei' })
  assert.deepEqual([requeued.state, requeued.attempts], ['ready', 0], 'a requeue gives the attempt back')
  assert.equal(store.claim({ queue: 'incidents/checkout' }, B)?.id, manual)
})

test('a claim takes the task that has been ready longest', () => {
  const [one, two, three] = ['P1', 'P2', 'P3'].map((key) => {
    const id = store.ingest(incident(key, { retry: 'safe' }), source).task.id
    now += 1
    return id
  })
  const claimed: number[] = []
  for (let i = 0; i < 4; i++) {
    const task = store.claim({ queue: 'incidents/checkout' }, A)!
    claimed.push(task.id)
    now += 1
    store.release(task.id, { ...A, epoch: task.epoch })
    now += 1
  }
  assert.deepEqual(claimed, [one, two, three, one], 'a released task goes to the back of the queue')

  const failed = store.claim({ queue: 'incidents/checkout' }, A)!
  now += 1
  store.fail(failed.id, { ...A, epoch: failed.epoch, reason: 'flaky', retry: true })
  assert.notEqual(
    store.claim({ queue: 'incidents/checkout' }, B)?.id,
    failed.id,
    'a retried task goes to the back of the queue',
  )
})

test('a lease is 10 seconds to 1 hour', () => {
  store.ingest(incident('P1'), source)
  assert.equal(
    code(() => store.claim({ queue: 'incidents/checkout', leaseMs: 9_999 }, A)),
    'invalid_argument',
  )
  assert.equal(
    code(() => store.claim({ queue: 'incidents/checkout', leaseMs: 3_600_001 }, A)),
    'invalid_argument',
  )
  assert.equal(store.claim({ queue: 'incidents/checkout', leaseMs: 10_000 }, A)?.leaseExpiresAt, now + 10_000)
})

test('release and block give the attempt back', () => {
  const id = store.ingest(incident('P1', { maxAttempts: 1 }), source).task.id
  let claim = store.claim({ queue: 'incidents/checkout' }, A)!
  assert.equal(store.release(id, { ...A, epoch: claim.epoch }).attempts, 0)
  claim = store.claim({ queue: 'incidents/checkout' }, A)!
  const blocked = store.block(id, { ...A, epoch: claim.epoch, reason: 'approve the rollback?' })
  assert.deepEqual([blocked.state, blocked.attempts, blocked.reason], ['blocked', 0, 'approve the rollback?'])
  assert.equal(store.claim({ queue: 'incidents/checkout' }, B), null)
  assert.equal(
    code(() => store.requeue(id, B)),
    'invalid_transition',
  )
  store.unblock(id, { actor: 'person:yulei' })
  assert.equal(store.claim({ queue: 'incidents/checkout' }, B)?.attempts, 1)
})

test('a canceled task stays canceled, and its holder loses the claim', () => {
  const id = store.ingest(incident('P1'), source).task.id
  const { epoch } = store.claim({ queue: 'incidents/checkout' }, A)!
  assert.equal(store.cancel(id, { ...source, reason: 'resolved in PagerDuty' }).state, 'canceled')
  assert.equal(
    code(() => store.complete(id, { ...A, epoch })),
    'claim_lost',
  )
  for (const write of [
    () => store.cancel(id, { ...source, reason: 'again' }),
    () => store.unblock(id, source),
    () => store.requeue(id, source),
  ]) {
    assert.equal(code(write), 'invalid_transition')
  }
  assert.equal(store.ingest(incident('P1'), source).created, false, 'a later delivery does not reopen it')
  assert.equal(store.task(id).state, 'canceled')
})

test('a write repeated with its request ID returns the first result and changes nothing', () => {
  const id = store.ingest(incident('P1'), source).task.id
  const claim = store.claim({ queue: 'incidents/checkout' }, { ...A, requestId: 'c1' })!
  assert.deepEqual(store.claim({ queue: 'incidents/checkout' }, { ...A, requestId: 'c1' }), claim)

  const done = store.complete(id, { ...A, epoch: claim.epoch, result: 'fixed', requestId: 'r1' })
  const events = store.events().length
  assert.deepEqual(store.complete(id, { ...A, epoch: claim.epoch, result: 'fixed', requestId: 'r1' }), done)
  assert.equal(store.events().length, events)

  assert.equal(
    code(() => store.log(id, { ...A, text: 'note', requestId: 'r1' })),
    'request_id_reused',
  )
  assert.equal(
    code(() => store.complete(id, { ...A, epoch: claim.epoch, result: 'something else', requestId: 'r1' })),
    'request_id_reused',
    'the same request ID with different arguments is a different write',
  )
  const beforeLog = store.events().length
  assert.equal(
    store.log(id, { ...B, text: 'note', requestId: 'r1' }).type,
    'task.logged',
    'request IDs belong to their actor',
  )
  assert.equal(store.events().length, beforeLog + 1, 'a log appends one event')
  assert.equal(store.task(id).state, 'completed', 'a log changes no state')
})

test('a long task replays every write from compact and legacy receipts after restart', () => {
  const payload = { body: 'x'.repeat(64 * 1024) }
  const { id, queue } = store.ingest(incident('P1', { payload }), source).task
  const claim = () => store.claim({ queue }, { ...A, requestId: 'claim' })!
  const claimed = claim()
  assert.deepEqual(claimed.untrusted, { title: 'incident P1', payload })
  const holder = { ...A, epoch: claimed.epoch }
  const renew = (i: number) => store.renew(id, { ...holder, requestId: `renew-${i}` })
  const renewals = Array.from({ length: 24 }, (_, i) => {
    now += 300_000
    return renew(i)
  })
  const complete = () => store.complete(id, { ...holder, result: 'fixed', requestId: 'done' })
  const done = complete()
  const events = store.events()
  assert.equal(events.length, 27)

  const replay = () => {
    assert.deepEqual(claim(), claimed)
    for (const [i, renewed] of renewals.entries()) assert.deepEqual(renew(i), renewed)
    assert.deepEqual(complete(), done)
    assert.deepEqual(store.events(), events)
  }
  replay()
  store.close()

  const db = new DatabaseSync(path)
  const bytes = db.prepare('SELECT sum(length(CAST(response AS BLOB))) AS bytes FROM requests').get()!.bytes
  const legacy = db
    .prepare("UPDATE requests SET write = ?, response = ? WHERE request_id = 'renew-0'")
    .run(
      JSON.stringify({ op: 'renew', taskId: id, epoch: claimed.epoch, leaseMs: 900_000 }),
      JSON.stringify(renewals[0]),
    )
  db.close()
  assert.equal(legacy.changes, 1)
  assert.ok(Number(bytes) < payload.body.length, `${bytes} bytes of receipts should fit in less than one payload`)

  store = openStore({ path, clock: () => now })
  const first = { ...holder, requestId: 'renew-0' }
  assert.deepEqual(store.renew(id, { ...first, leaseMs: 900_000 }), renewals[0])
  assert.equal(
    code(() => store.renew(id, { ...first, leaseMs: 10_000 })),
    'request_id_reused',
  )
  replay()
})

test('the first memo wins', () => {
  const id = store.ingest(incident('P1'), source).task.id
  assert.deepEqual(store.memo(id, 'approval:rollback', { approved: true, by: 'yulei' }, { actor: 'person:yulei' }), {
    approved: true,
    by: 'yulei',
  })
  assert.deepEqual(store.memo(id, 'approval:rollback', { approved: false }, A), { approved: true, by: 'yulei' })
  assert.deepEqual(store.task(id).memos, { 'approval:rollback': { approved: true, by: 'yulei' } })
  assert.equal(store.events().filter((e) => e.type === 'task.memo').length, 1)
})

test('memo keys, results and request IDs keep text after NUL across replay and restart', () => {
  const id = store.ingest(incident('P1'), source).task.id
  const { epoch } = store.claim({ id }, A)!
  const first = { ...A, requestId: 'write\0a' }
  const second = { ...A, requestId: 'write\0b' }
  assert.equal(store.memo(id, 'team\0a', true, first), true)
  assert.equal(store.memo(id, 'team\0b', false, second), false)
  const finish = { ...A, epoch, result: 'checked\0通过🔥', requestId: 'write\0c' }
  const done = store.complete(id, finish)
  assert.equal(done.result, finish.result)

  store.close()
  store = openStore({ path, clock: () => now })
  assert.deepEqual(store.task(id), { ...done, memos: { 'team\0a': true, 'team\0b': false } })
  assert.equal(store.memo(id, 'team\0a', false, B), true)
  assert.equal(store.memo(id, 'team\0b', false, second), false)
  assert.deepEqual(store.complete(id, finish), done)
  assert.deepEqual(
    store.events({ after: 2 }).map(({ requestId, data }) => [requestId, data]),
    [
      [first.requestId, { key: 'team\0a', value: true }],
      [second.requestId, { key: 'team\0b', value: false }],
      [finish.requestId, { epoch, leaseExpiresAt: null, result: finish.result }],
    ],
  )
})

test('text after NUL distinguishes deliveries, queue prefixes and claim holders', () => {
  const queue = 'ops\0🔥/checkout'
  const input = incident('P\0二', { queue })
  store.ingest(incident('P\0一', { queue: 'ops\0other/checkout' }), source)
  const { task } = store.ingest(input, source)
  assert.equal(task.dedupeKey, input.dedupeKey)
  assert.equal(task.untrusted.title, input.title)
  assert.equal(store.taskQueue(task.id), queue)
  assert.deepEqual(store.ingest(input, source), { created: false, task })
  assert.deepEqual(store.events().at(-1)?.data, { queue, source: input.source, dedupeKey: input.dedupeKey })

  const actor = 'agent\0一'
  const claim = store.claim({ queue: 'ops\0🔥/' }, { actor })!
  assert.equal(claim.id, task.id)
  assert.equal(store.events().at(-1)?.actor, actor)
  const reason = 'waiting\0for approval'
  assert.equal(
    code(() => store.block(task.id, { actor: 'agent', epoch: claim.epoch, reason })),
    'claim_lost',
  )
  store.block(task.id, { actor, epoch: claim.epoch, reason })
  assert.equal(store.task(task.id).reason, reason)
})

test('unpaired surrogates cannot alias the replacement character or consume a request ID', () => {
  const key = 's\uFFFD'
  const bad = 's\uD800'
  const id = store.ingest(incident(key), source).task.id
  const write = { ...A, requestId: 'memo' }
  store.memo(id, key, true, { ...A, requestId: key })
  for (const attempt of [
    () => store.ingest(incident(bad, { title: 'duplicate?' }), source),
    () => store.ingest(incident('P2', { title: '\uDC00' }), source),
    () => store.ingest(incident('P2', { correlationKey: bad }), source),
    () => store.cancelFromSource('pagerduty', bad, { ...source, reason: 'resolved' }),
    () => store.cancel(id, { ...source, reason: bad }),
    () => store.claim({ queue: bad }, A),
    () => store.claim({ id }, { actor: bad }),
    () => store.memo(id, bad, false, write),
    () => store.memo(id, key, true, { ...A, requestId: bad }),
  ]) {
    assert.equal(code(attempt), 'invalid_argument')
  }
  assert.deepEqual(store.events({ after: 2 }), [])
  assert.equal(store.memo(id, 's🔥', false, write), false)
  assert.deepEqual(store.task(id).memos, { [key]: true, 's🔥': false })
  const { epoch } = store.claim({ id }, A)!
  const finish = { ...A, epoch, requestId: 'finish' }
  assert.equal(
    code(() => store.complete(id, { ...finish, result: bad })),
    'invalid_argument',
  )
  assert.equal(store.complete(id, { ...finish, result: key }).result, key)
})

function openInChild(path: string): string {
  const script = `
    import { openStore } from ${JSON.stringify(new URL('../src/store.ts', import.meta.url).href)}
    try { openStore({ path: ${JSON.stringify(path)} }).close(); console.log('opened') } catch (error) { console.log(error.code) }
  `
  const child = spawnSync(
    process.execPath,
    ['--disable-warning=ExperimentalWarning', '--input-type=module', '-e', script],
    { encoding: 'utf8' },
  )
  assert.equal(child.status, 0, child.stderr)
  return child.stdout.trim()
}

test('a second process cannot open a database another one owns', () => {
  assert.equal(openInChild(path), 'store_locked')
  store.close()
  assert.equal(openInChild(path), 'opened')
  store = openStore({ path, clock: () => now })
})

test('a prefix queue matches by characters, not bytes', () => {
  const id = store.ingest(incident('P1', { queue: '🔥/checkout' }), source).task.id
  assert.equal(store.claim({ queue: '🔥/' }, A)?.id, id)
})

test('a reader resumes from its cursor after the hub is killed', () => {
  store.close()
  const crashed = join(dir, 'crashed.db')
  const script = `
    import { openStore } from ${JSON.stringify(new URL('../src/store.ts', import.meta.url).href)}
    const store = openStore({ path: ${JSON.stringify(crashed)} })
    const source = { actor: 'source:pagerduty' }
    const incident = (dedupeKey) => ({ queue: 'q', kind: 'incident', source: 'pagerduty', dedupeKey, title: dedupeKey })
    store.ingest(incident('P1'), source)
    console.log(store.tasks().cursor)
    store.ingest(incident('P2'), source)
    store.claim({ queue: 'q' }, { actor: 'agent-a' })
    process.kill(process.pid, 'SIGKILL')
  `
  const child = spawnSync(
    process.execPath,
    ['--disable-warning=ExperimentalWarning', '--input-type=module', '-e', script],
    { encoding: 'utf8' },
  )
  assert.equal(child.signal, 'SIGKILL', child.stderr)
  const cursor = Number(child.stdout.trim())
  assert.equal(cursor, 1)

  store = openStore({ path: crashed, clock: () => now })
  const missed = store.events({ after: cursor })
  assert.deepEqual(
    missed.map((e) => [e.seq, e.type, e.taskId]),
    [
      [2, 'task.created', 2],
      [3, 'task.claimed', 1],
    ],
  )
  assert.equal(store.task(1).holder, 'agent-a')
})

test('a claim whose receipt fails rolls back and can be retried after restart', (t) => {
  const task = store.ingest(incident('P1'), source).task
  const filter = { id: task.id }
  const claimant = { ...A, requestId: 'claim' }
  store.close()

  const db = new DatabaseSync(path)
  try {
    db.exec(`
      CREATE TEMP TRIGGER fail_receipt BEFORE INSERT ON main.requests
      BEGIN SELECT RAISE(ABORT, 'receipt write failed'); END;
    `)
    const failing = new Store(db, () => now)
    assert.throws(() => failing.claim(filter, claimant), /receipt write failed/)
  } finally {
    db.close()
  }

  const reopened = openStore({ path, clock: () => now })
  t.after(() => reopened.close())
  assert.deepEqual(reopened.task(task.id), { ...task, memos: {} })
  assert.deepEqual(reopened.events({ after: 1 }), [])

  const claimed = reopened.claim(filter, claimant)
  assert.ok(claimed)
  assert.deepEqual([claimed.state, claimed.holder, claimed.epoch, claimed.attempts], ['claimed', A.actor, 1, 1])
  assert.deepEqual(reopened.task(task.id), { ...claimed, memos: {} })

  now += 1
  assert.deepEqual(reopened.claim(filter, claimant), claimed)
  assert.deepEqual(
    reopened.events({ after: 1 }).map((e) => [e.seq, e.type, e.taskId, e.requestId]),
    [[2, 'task.claimed', task.id, claimant.requestId]],
  )
})
