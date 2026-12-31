// SPDX-License-Identifier: Apache-2.0
// Drizzle over the project's connection string (P13.13 V33). prisma.mjs and sqlalchemy_orm.py
// run the same statements over their own ids.
import { and, asc, eq, gt, ilike, inArray, sql } from 'drizzle-orm'
import { drizzle } from 'drizzle-orm/node-postgres'
import pg from 'pg'
import { refused, same, until, url } from './check.mjs'
import * as schema from './models.mjs'

const { tasks, events } = schema
const pool = new pg.Pool({ connectionString: url })
const db = drizzle(pool, { schema })
const [one, two, three, four, rolledBack] = [1, 2, 3, 4, 9].map((n) => 1000 + n)
const at = (day) => new Date(Date.UTC(2026, 0, day))

// Operational: insert, read, update, delete.
await db.insert(tasks).values([
  { id: one, title: 'first', done: false },
  { id: two, title: 'second', done: false },
])
const read = () => db.select().from(tasks).where(inArray(tasks.id, [one, two])).orderBy(asc(tasks.id))
same('operational insert and read', (await read()).map((row) => row.title), ['first', 'second'])
await db.update(tasks).set({ done: true }).where(eq(tasks.id, one))
await db.delete(tasks).where(eq(tasks.id, two))
same('operational update and delete', await read(), [{ id: one, title: 'first', done: true }])

// Lake: insert, then upsert by a plain insert.
const ofTask = () => db.select().from(events).where(eq(events.taskId, one)).orderBy(asc(events.id))
await db.insert(events).values([
  { id: one, taskId: one, kind: 'open', at: at(1) },
  { id: two, taskId: one, kind: 'click', at: at(2) },
  { id: three, taskId: one, kind: 'click', at: at(3) },
])
await until('lake insert', ofTask, (rows) => rows.length === 3)
console.log('ok: lake insert shows after the commit')
await db.insert(events).values({ id: two, taskId: one, kind: 'closed', at: at(4) })
const upserted = await until('lake upsert', ofTask, (rows) => rows.some((row) => row.kind === 'closed'))
same('lake upsert by insert replaces the row', upserted.map((row) => row.kind), ['open', 'closed', 'click'])

const late = await db.select({ id: events.id }).from(events)
  .where(and(eq(events.taskId, one), gt(events.at, at(2)))).orderBy(asc(events.id))
same('lake filtered read', late.map((row) => row.id), [two, three])

const inList = db.select({ id: events.id }).from(events)
  .where(inArray(events.id, [sql.placeholder('a'), sql.placeholder('b')]))
  .orderBy(asc(events.id)).prepare('in_list')
for (let run = 1; run <= 6; run++) {
  const found = await inList.execute({ a: one, b: run % 2 ? two : three })
  same(`lake IN list, run ${run}`, found.map((row) => row.id), [one, run % 2 ? two : three])
}

const joined = await db.select({ id: events.id, title: tasks.title }).from(events)
  .innerJoin(tasks, eq(tasks.id, events.taskId)).where(eq(events.taskId, one)).orderBy(asc(events.id))
same('join on the lake table', joined, [one, two, three].map((id) => ({ id, title: 'first' })))

// One transaction over both, after one that rolls back.
const both = (id) => async (tx) => {
  await tx.insert(tasks).values({ id, title: 'both', done: false })
  await tx.insert(events).values({ id, taskId: one, kind: 'both', at: at(5) })
}
await db.transaction(async (tx) => {
  await both(rolledBack)(tx)
  tx.rollback()
}).catch((error) => { if (error.constructor.name !== 'TransactionRollbackError') throw error })
await db.transaction(both(four))
const after = await until('transaction over both', ofTask, (rows) => rows.some((row) => row.id === four))
same('transaction over both: the lake rows', after.map((row) => row.id), [one, two, three, four])
const saved = await db.select({ id: tasks.id }).from(tasks).where(inArray(tasks.id, [four, rolledBack]))
same('transaction over both: the operational rows', saved, [{ id: four }])

await refused('ilike on a lake column', () => db.select().from(events).where(ilike(events.kind, 'OPEN')))
const row = { id: one, taskId: one, kind: 'again', at: at(6) }
await refused('onConflictDoNothing on a lake table', () => db.insert(events).values(row).onConflictDoNothing())
await refused('onConflictDoUpdate on a lake table', () =>
  db.insert(events).values(row).onConflictDoUpdate({ target: events.id, set: { kind: 'again' } }))

await pool.end()
