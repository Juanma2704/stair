// SPDX-License-Identifier: Apache-2.0
// Prisma over the project's connection string (P13.13 V33). The statements of drizzle.mjs.
import { PrismaPg } from '@prisma/adapter-pg'
import prismaClient from '@prisma/client'
import { refused, same, until, url } from './check.mjs'

const db = new prismaClient.PrismaClient({ adapter: new PrismaPg({ connectionString: url }) })
const [one, two, three, four, rolledBack] = [1, 2, 3, 4, 9].map((n) => BigInt(2000 + n))
const at = (day) => new Date(Date.UTC(2026, 0, day))
const byId = { id: 'asc' }

// Operational: insert, read, update, delete.
await db.task.createMany({ data: [
  { id: one, title: 'first', done: false },
  { id: two, title: 'second', done: false },
] })
const read = () => db.task.findMany({ where: { id: { in: [one, two] } }, orderBy: byId })
same('operational insert and read', (await read()).map((row) => row.title), ['first', 'second'])
await db.task.update({ where: { id: one }, data: { done: true } })
await db.task.delete({ where: { id: two } })
same('operational update and delete', await read(), [{ id: one, title: 'first', done: true }])

// Lake: insert, then upsert by a plain insert.
const ofTask = () => db.event.findMany({ where: { taskId: one }, orderBy: byId })
await db.event.createMany({ data: [
  { id: one, taskId: one, kind: 'open', at: at(1) },
  { id: two, taskId: one, kind: 'click', at: at(2) },
  { id: three, taskId: one, kind: 'click', at: at(3) },
] })
await until('lake insert', ofTask, (rows) => rows.length === 3)
console.log('ok: lake insert shows after the commit')
await db.event.create({ data: { id: two, taskId: one, kind: 'closed', at: at(4) } })
const upserted = await until('lake upsert', ofTask, (rows) => rows.some((row) => row.kind === 'closed'))
same('lake upsert by insert replaces the row', upserted.map((row) => row.kind), ['open', 'closed', 'click'])

const late = await db.event.findMany({ where: { taskId: one, at: { gt: at(2) } }, orderBy: byId })
same('lake filtered read', late.map((row) => row.id), [two, three])

for (let run = 1; run <= 6; run++) {
  const wanted = [one, run % 2 ? two : three]
  const found = await db.event.findMany({ where: { id: { in: wanted } }, orderBy: byId })
  same(`lake IN list, run ${run}`, found.map((row) => row.id), wanted)
}

// Prisma's client joins no tables in one query, so the join is a raw one.
const joined = await db.$queryRaw`
  select e.id, t.title from events e join tasks t on t.id = e.task_id
  where e.task_id = ${one} order by e.id`
same('join on the lake table', joined, [one, two, three].map((id) => ({ id, title: 'first' })))

// One transaction over both, after one that rolls back.
const both = async (tx, id) => {
  await tx.task.create({ data: { id, title: 'both', done: false } })
  await tx.event.create({ data: { id, taskId: one, kind: 'both', at: at(5) } })
}
const undo = new Error('undo')
await db.$transaction(async (tx) => {
  await both(tx, rolledBack)
  throw undo
}).catch((error) => { if (error !== undo) throw error })
await db.$transaction((tx) => both(tx, four))
const after = await until('transaction over both', ofTask, (rows) => rows.some((row) => row.id === four))
same('transaction over both: the lake rows', after.map((row) => row.id), [one, two, three, four])
const saved = await db.task.findMany({ where: { id: { in: [four, rolledBack] } }, select: { id: true } })
same('transaction over both: the operational rows', saved, [{ id: four }])

await refused('insensitive filter on a lake column', () =>
  db.event.findMany({ where: { kind: { equals: 'OPEN', mode: 'insensitive' } } }))
const row = { id: one, taskId: one, kind: 'again', at: at(6) }
await refused('createMany with skipDuplicates on a lake table', () =>
  db.event.createMany({ data: [row], skipDuplicates: true }))
// `upsert` writes ON CONFLICT DO UPDATE when the key and both values allow it.
await refused('upsert on a lake table', () =>
  db.event.upsert({ where: { id: one }, create: row, update: { kind: 'again' } }))

await db.$disconnect()
