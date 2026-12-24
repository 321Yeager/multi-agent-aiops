"""数据库引擎与表初始化。

开发默认使用 python/data/aiops.db，生产可通过 AIOPS_DATABASE_URL 切换 PostgreSQL。
"""

import logging
from pathlib import Path
from typing import Optional

from sqlalchemy import create_engine, event
from sqlalchemy.engine import Engine, make_url
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import NullPool, StaticPool

from models import db_models

logger = logging.getLogger(__name__)

PYTHON_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_SQLITE_URL = f"sqlite:///{(PYTHON_ROOT / 'data' / 'aiops.db').as_posix()}"


def normalize_database_url(database_url: Optional[str]) -> str:
    """统一数据库 URL，并将相对 SQLite 路径固定到 python 目录。"""
    url = database_url or DEFAULT_SQLITE_URL
    parsed = make_url(url)

    if parsed.get_backend_name() == "sqlite":
        database = parsed.database
        if database and database != ":memory:" and not Path(database).is_absolute():
            absolute = (PYTHON_ROOT / database).resolve()
            parsed = parsed.set(database=absolute.as_posix())
        return parsed.render_as_string(hide_password=False)

    if parsed.get_backend_name() == "postgresql" and parsed.drivername == "postgresql":
        # 明确使用 psycopg 3，避免依赖环境中存在 psycopg2 时产生歧义。
        parsed = parsed.set(drivername="postgresql+psycopg")
        return parsed.render_as_string(hide_password=False)

    raise ValueError(f"不支持的数据库类型：{parsed.get_backend_name()}；请使用 SQLite 或 PostgreSQL")


def create_database_engine(database_url: Optional[str] = None) -> Engine:
    url = normalize_database_url(database_url)
    parsed = make_url(url)
    options = {"pool_pre_ping": True}

    if parsed.get_backend_name() == "sqlite":
        options["connect_args"] = {"check_same_thread": False}
        if parsed.database == ":memory:":
            options["poolclass"] = StaticPool
        else:
            Path(parsed.database).parent.mkdir(parents=True, exist_ok=True)
            # 文件型 SQLite 不保留空闲连接，避免 Windows 测试/重启时文件句柄未释放。
            options["poolclass"] = NullPool

    engine = create_engine(url, **options)

    if parsed.get_backend_name() == "sqlite":
        @event.listens_for(engine, "connect")
        def enable_sqlite_foreign_keys(connection, _connection_record):
            connection.execute("PRAGMA foreign_keys=ON")

    return engine


def create_session_factory(engine: Engine) -> sessionmaker:
    return sessionmaker(bind=engine, expire_on_commit=False)


def init_database(engine: Engine) -> None:
    """创建当前版本的表结构；后续复杂演进再引入 Alembic 迁移。"""
    db_models.Base.metadata.create_all(engine)
    logger.info("数据库表结构初始化完成")


def dispose_database(engine: Engine) -> None:
    engine.dispose()
