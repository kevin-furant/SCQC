"""
Redis 数据库连接模块
假设本地已搭建 Redis 数据库，默认连接 localhost:6379
"""

import os
import redis


class RedisDB:
    """Redis 数据库连接封装，支持上下文管理器"""

    def __init__(self, host=None, port=None, db=None, decode_responses=True):
        self.host = host or os.getenv("REDIS_HOST", "localhost")
        self.port = port or int(os.getenv("REDIS_PORT", "6379"))
        self.db = db or int(os.getenv("REDIS_DB", "0"))
        self.decode_responses = decode_responses
        self._conn = None

    @property
    def conn(self):
        if self._conn is None:
            self._conn = redis.Redis(
                host=self.host,
                port=self.port,
                db=self.db,
                decode_responses=self.decode_responses,
            )
            self._conn.ping()  # 提前测试连接
        return self._conn

    def __enter__(self):
        return self.conn

    def __exit__(self, exc_type, exc_val, exc_tb):
        if self._conn is not None:
            self._conn.close()
            self._conn = None


# 默认全局实例，可直接 from redis_db import db 使用
db = RedisDB()
