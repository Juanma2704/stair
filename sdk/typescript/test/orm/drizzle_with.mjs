// SPDX-License-Identifier: Apache-2.0
// Drizzle's `with` over a Lake table, timed (P13.13 B-7). Drizzle writes a lateral join, so
// Postgres asks the Lake side once for each parent row.
import { asc, gte, sql } from 'drizzle-orm'
import { drizzle } from 'drizzle-orm/node-postgres'
import pg from 'pg'
import { same, until, url } from './check.mjs'
import * as schema from './models.mjs'

const { tasks, events } = schema
const pool = new pg.Pool({ connectionString: url })
const db = drizzle(pool, { schema })
const BASE = 100_000
const LIMIT_SECONDS = 30
const ids = (from, to) => Array.from({ length: to - from }, (_, n) => BASE + from + n)

let parents = 0
async function grow(to) {
  for (; parents < to; parents = Math.min(parents + 1000, to)) {
    await db.insert(tasks).values(
      ids(parents, Math.min(parents + 1000, to)).map((id) => ({ id, title: 'parent', done: false })))
  }
}

await grow(1000)
await db.insert(events).values(ids(0, 1000).map((id) => ({ id, taskId: id, kind: 'child', at: new Date() })))
await until('1000 children', async () =>
  Number((await db.execute(sql`select count(*) from events where id >= ${BASE}`)).rows[0].count),
  (count) => count === 1000)

const query = (rows) => db.query.tasks.findMany({
  where: gte(tasks.id, BASE), orderBy: asc(tasks.id), limit: rows, with: { events: true },
})
async function time(rows) {
  const start = performance.now()
  const found = await query(rows)
  const seconds = (performance.now() - start) / 1000
  same(`with over ${rows} rows`, [found.length, found.filter((task) => task.events.length).length],
    [rows, Math.min(rows, 1000)])
  console.log(`time: ${rows} rows, ${seconds.toFixed(2)} s, ${((seconds * 1000) / rows).toFixed(1)} ms a row`)
  return seconds
}

await time(10)
await time(100)
let seconds = await time(1000)
// Where it meets 30 s: from the time for each row, then run there to see.
let rows = 1000
for (let run = 0; run < 3 && Math.abs(seconds - LIMIT_SECONDS) > 1.5; run++) {
  rows = Math.round((rows * LIMIT_SECONDS) / seconds / 100) * 100 || 100
  await grow(rows)
  seconds = await time(rows)
}
console.log(`result: ${rows} rows took ${seconds.toFixed(1)} s (the mark is ${LIMIT_SECONDS} s)`)

const plan = await pool.query(`explain (verbose, costs off) ${query(10).toSQL().sql}`, query(10).toSQL().params)
for (const line of plan.rows.map((row) => row['QUERY PLAN'])) {
  if (/Foreign Scan|Remote SQL|Nested Loop/.test(line)) console.log(`plan: ${line.trim()}`)
}
await pool.end()
