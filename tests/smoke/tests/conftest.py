import uuid

import pytest
import trino

from lakehouse_smoke import env


def pytest_configure(config):
    config.addinivalue_line("markers", "component(name): see pyproject")


def pytest_collection_modifyitems(config, items):
    for item in items:
        for m in item.iter_markers("component"):
            if not env.enabled(m.args[0]):
                item.add_marker(pytest.mark.skip(reason=f"{m.args[0]} disabled in profile '{env.PROFILE}'"))
                break


def pytest_sessionfinish(session, exitstatus):
    env.close_forwards()


@pytest.fixture(scope="session")
def run_id() -> str:
    return uuid.uuid4().hex[:8]


@pytest.fixture(scope="session")
def trino_conn():
    host, port = env.endpoint("trino", "trino", 8080)
    conn = trino.dbapi.connect(host=host, port=port, user="smoke", catalog="iceberg")
    yield conn
    conn.close()


def q(conn, sql):
    cur = conn.cursor()
    cur.execute(sql)
    return cur.fetchall()


@pytest.fixture(scope="session")
def sql(trino_conn):
    return lambda stmt: q(trino_conn, stmt)
