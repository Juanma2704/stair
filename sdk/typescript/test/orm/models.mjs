// SPDX-License-Identifier: Apache-2.0
// The Drizzle models, written by hand: `tasks` is Operational, `events` is a Lake table.
import { relations } from 'drizzle-orm'
import { bigint, boolean, pgTable, text, timestamp } from 'drizzle-orm/pg-core'

const id = (name) => bigint(name, { mode: 'number' })

export const tasks = pgTable('tasks', {
  id: id('id').primaryKey(),
  title: text('title'),
  done: boolean('done'),
})

export const events = pgTable('events', {
  id: id('id').primaryKey(),
  taskId: id('task_id'),
  kind: text('kind'),
  at: timestamp('at', { withTimezone: true }),
})

export const tasksRelations = relations(tasks, ({ many }) => ({ events: many(events) }))
export const eventsRelations = relations(events, ({ one }) => ({
  task: one(tasks, { fields: [events.taskId], references: [tasks.id] }),
}))
