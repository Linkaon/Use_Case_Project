"""Pool de connexions PostgreSQL asynchrone (psycopg 3). Chaque service a son propre rôle/DSN."""
from psycopg.rows import dict_row
from psycopg_pool import AsyncConnectionPool

from .config import env, env_int


def make_pool(dsn_var: str = "DATABASE_URL") -> AsyncConnectionPool:
    return AsyncConnectionPool(
        env(dsn_var),
        min_size=1,
        max_size=env_int("DB_POOL_SIZE", 10),
        open=False,
        timeout=5,  # timeout : on n'attend jamais une connexion sans fin
        kwargs={"row_factory": dict_row, "autocommit": False},
    )
