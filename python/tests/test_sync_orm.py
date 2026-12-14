"""The synchronous client, and live queries from a Django QuerySet and a SQLAlchemy statement, in kyber_test_python_orm.

KYBER_TEST_PG names the server; without it these skip, as the ORM tests do without Django or SQLAlchemy.
"""

from __future__ import annotations

import os

import psycopg
import pytest

import kybersql
from kybersql import Added, Changed

from test_live import SERVER, drop, url_of

pytestmark = pytest.mark.skipif(not SERVER, reason="KYBER_TEST_PG names a server with kyber installed")
DB = "kyber_test_python_orm"


@pytest.fixture(scope="module")
def db():
    with psycopg.connect(SERVER, autocommit=True) as admin:
        drop(admin, DB)
        admin.execute(f"create database {DB}")
        with psycopg.connect(url_of(DB), autocommit=True) as c:
            c.execute("create extension kyber")
            c.execute("create table todos (id int primary key, owner text, title text)")
            c.execute("insert into todos values (1, 'ada', 'Write the docs'), (2, 'bob', 'Not for ada')")
        yield url_of(DB)
        drop(admin, DB)


def write(url: str, statement: str) -> None:
    with psycopg.connect(url, autocommit=True) as c:
        c.execute(statement)


def test_the_synchronous_client(db):
    with kybersql.Live(db) as live:
        todos = live.watch("select id, title from todos where owner = %s order by id", ["ada"], key="id", row_factory=kybersql.dict_row)
        assert todos.rows == [{"id": 1, "title": "Write the docs"}]
        write(db, "insert into todos values (3, 'ada', 'Ship it')")
        delivery = next(iter(todos))
        assert delivery.events == [Added({"id": 3, "title": "Ship it"}, 1)]
        todos.sync()
        todos.close()
    write(db, "delete from todos where id = 3")


def test_a_django_queryset(db):
    django = pytest.importorskip("django")
    from django.conf import settings

    u = psycopg.conninfo.conninfo_to_dict(url_of(DB))
    if not settings.configured:
        settings.configure(
            DATABASES={"default": {"ENGINE": "django.db.backends.postgresql", "NAME": u["dbname"], "USER": u.get("user", ""), "HOST": u.get("host", ""), "PORT": u.get("port", "")}},
            INSTALLED_APPS=[],
        )
        django.setup()
    from django.db import models

    class Todo(models.Model):
        owner = models.TextField()
        title = models.TextField()

        class Meta:
            app_label = "kyber_test"
            db_table = "todos"

    with kybersql.Live(url_of(DB)) as live:
        todos = live.watch(Todo.objects.filter(owner="ada", title__contains="%").order_by("id").values_list("id", "title"), key="id")
        assert todos.rows == []
        write(url_of(DB), "insert into todos values (4, 'ada', '100% done')")
        (event,) = next(iter(todos)).events
        assert event == Added((4, "100% done"), 0)
    write(url_of(DB), "delete from todos where id = 4")


def test_a_sqlalchemy_statement(db):
    sa = pytest.importorskip("sqlalchemy")
    todos = sa.table("todos", sa.column("id", sa.Integer), sa.column("owner", sa.Text), sa.column("title", sa.Text))
    query = sa.select(todos.c.id, todos.c.title).where(todos.c.owner.in_(["ada", "cy"]), todos.c.title.like("%docs")).order_by(todos.c.id)
    with kybersql.Live(db) as live:
        q = live.watch(query, key="id")
        assert q.rows == [(1, "Write the docs")]
        write(db, "update todos set title = 'Read the docs' where id = 1")
        (event,) = next(iter(q)).events
        assert event == Changed((1, "Read the docs"), (1, "Write the docs"), 0, 0)
