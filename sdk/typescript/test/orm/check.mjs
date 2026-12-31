// SPDX-License-Identifier: Apache-2.0
// What the Node programs share: an assert that prints, what an ORM shows for an error, and a
// wait for Lake rows, which show after the worker's next commit.
import assert from 'node:assert/strict'

export const url = process.env.DATABASE_URL
assert.ok(url, 'DATABASE_URL is not set: run this through run.sh')

export const same = (name, found, wanted) => {
  assert.deepEqual(found, wanted, name)
  console.log(`ok: ${name}`)
}

/** Runs what must fail and prints what the ORM hands the program. */
export async function refused(name, query) {
  let answered
  try {
    answered = await query()
  } catch (error) {
    const lines = (text) => String(text).trim().split('\n').join(' / ')
    console.log(`refused: ${name}\n  ${error.constructor.name}: ${lines(error.message).slice(0, 600)}`)
    if (error.code) console.log(`  code: ${error.code}`)
    if (error.cause) console.log(`  cause: ${error.cause.code} ${lines(error.cause.message)}`)
    return
  }
  assert.fail(`${name} was answered: ${JSON.stringify(answered, (_, v) => (typeof v === 'bigint' ? Number(v) : v))}`)
}

// What a Lake table answers before the worker's first commit to it: an error, not no rows.
const NEVER_COMMITTED = 'has no data in the Lake yet'

/** Reads until `done` says so. */
export async function until(name, read, done, seconds = 240) {
  const end = Date.now() + seconds * 1000
  let shown = false
  for (;;) {
    try {
      const found = await read()
      if (done(found)) return found
    } catch (error) {
      if (!`${error.message} ${error.cause?.message}`.includes(NEVER_COMMITTED)) throw error
      if (!shown) {
        shown = true
        console.log(`before the table's first commit, ${name}: ${error.constructor.name}: ${error.cause?.code ?? error.code} ${NEVER_COMMITTED}`)
      }
    }
    assert.ok(Date.now() < end, `${name}: not there after ${seconds} s`)
    await new Promise((wake) => setTimeout(wake, 3000))
  }
}
