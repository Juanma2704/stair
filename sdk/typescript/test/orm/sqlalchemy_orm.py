# SPDX-License-Identifier: Apache-2.0
"""SQLAlchemy over the project's connection string (P13.13 V33). The statements of drizzle.mjs."""

import os
import time
from datetime import datetime, timezone

from sqlalchemy import BigInteger, DateTime, create_engine, delete, select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.exc import DBAPIError
from sqlalchemy.orm import DeclarativeBase, Mapped, Session, mapped_column


class Base(DeclarativeBase):
    pass


class Task(Base):  # Operational
    __tablename__ = "tasks"
    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=False)
    title: Mapped[str | None]
    done: Mapped[bool | None]


class Event(Base):  # Lake
    __tablename__ = "events"
    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=False)
    task_id: Mapped[int | None] = mapped_column(BigInteger)
    kind: Mapped[str | None]
    at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


# SQLAlchemy names the driver in the scheme.
engine = create_engine(os.environ["DATABASE_URL"].replace("postgresql://", "postgresql+psycopg://", 1))
one, two, three, four, rolled_back = (3000 + n for n in (1, 2, 3, 4, 9))


def at(day):
    return datetime(2026, 1, day, tzinfo=timezone.utc)


def same(name, found, wanted):
    assert found == wanted, f"{name}: {found!r} != {wanted!r}"
    print(f"ok: {name}", flush=True)


def refused(name, statement):
    """Runs what must fail and prints what the ORM hands the program."""
    try:
        with Session(engine) as session, session.begin():
            session.execute(statement).all() if statement.is_select else session.execute(statement)
    except DBAPIError as error:
        print(f"refused: {name}\n  {type(error).__name__}: {' / '.join(str(error.orig).split(chr(10)))}")
        print(f"  code: {error.orig.sqlstate}")
        return
    raise AssertionError(f"{name} was answered")


def until(name, read, done, seconds=240):
    end = time.monotonic() + seconds
    while True:
        found = read()
        if done(found):
            return found
        assert time.monotonic() < end, f"{name}: not there after {seconds} s"
        time.sleep(3)


def scalars(statement):
    with Session(engine) as session:
        return session.scalars(statement).all()


# Operational: insert, read, update, delete.
with Session(engine) as session, session.begin():
    session.add_all([Task(id=one, title="first", done=False), Task(id=two, title="second", done=False)])
read = select(Task).where(Task.id.in_([one, two])).order_by(Task.id)
same("operational insert and read", [t.title for t in scalars(read)], ["first", "second"])
with Session(engine) as session, session.begin():
    session.get(Task, one).done = True
    session.execute(delete(Task).where(Task.id == two))
same("operational update and delete", [(t.id, t.title, t.done) for t in scalars(read)], [(one, "first", True)])

# Lake: insert, then upsert by a plain insert.
of_task = select(Event).where(Event.task_id == one).order_by(Event.id)
with Session(engine) as session, session.begin():
    session.add_all(
        [
            Event(id=one, task_id=one, kind="open", at=at(1)),
            Event(id=two, task_id=one, kind="click", at=at(2)),
            Event(id=three, task_id=one, kind="click", at=at(3)),
        ]
    )
until("lake insert", lambda: scalars(of_task), lambda rows: len(rows) == 3)
print("ok: lake insert shows after the commit", flush=True)
with Session(engine) as session, session.begin():
    session.add(Event(id=two, task_id=one, kind="closed", at=at(4)))
upserted = until("lake upsert", lambda: scalars(of_task), lambda rows: any(e.kind == "closed" for e in rows))
same("lake upsert by insert replaces the row", [e.kind for e in upserted], ["open", "closed", "click"])

late = select(Event.id).where(Event.task_id == one, Event.at > at(2)).order_by(Event.id)
same("lake filtered read", scalars(late), [two, three])

# On one connection, so that psycopg prepares the statement in the sixth run.
with Session(engine) as session:
    for run in range(1, 7):
        wanted = [one, two if run % 2 else three]
        found = session.scalars(select(Event.id).where(Event.id.in_(wanted)).order_by(Event.id)).all()
        same(f"lake IN list, run {run}", found, wanted)

with Session(engine) as session:
    joined = session.execute(
        select(Event.id, Task.title).join(Task, Task.id == Event.task_id).where(Event.task_id == one).order_by(Event.id)
    ).all()
same("join on the lake table", [tuple(row) for row in joined], [(i, "first") for i in (one, two, three)])


# One transaction over both, after one that rolls back.
def both(session, id):
    session.add(Task(id=id, title="both", done=False))
    session.add(Event(id=id, task_id=one, kind="both", at=at(5)))
    session.flush()


with Session(engine) as session:
    both(session, rolled_back)
    session.rollback()
with Session(engine) as session, session.begin():
    both(session, four)
after = until("transaction over both", lambda: scalars(of_task), lambda rows: any(e.id == four for e in rows))
same("transaction over both: the lake rows", [e.id for e in after], [one, two, three, four])
same("transaction over both: the operational rows", scalars(select(Task.id).where(Task.id.in_([four, rolled_back]))), [four])

refused("ilike on a lake column", select(Event).where(Event.kind.ilike("OPEN")))
row = dict(id=one, task_id=one, kind="again", at=at(6))
refused("on_conflict_do_nothing on a lake table", pg_insert(Event).values(row).on_conflict_do_nothing())
refused(
    "on_conflict_do_update on a lake table",
    pg_insert(Event).values(row).on_conflict_do_update(index_elements=["id"], set_={"kind": "again"}),
)
