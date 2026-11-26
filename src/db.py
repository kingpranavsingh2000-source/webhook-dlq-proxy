import time
import aiosqlite

DB_PATH = "webhooks.db"


async def init_db() -> None:
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute(
            """
            CREATE TABLE IF NOT EXISTS events (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                target_url TEXT NOT NULL,
                payload TEXT NOT NULL,
                attempts INTEGER NOT NULL DEFAULT 0,
                status TEXT NOT NULL DEFAULT 'pending',
                next_retry_at REAL NOT NULL,
                last_error TEXT
            )
            """
        )
        await db.commit()


async def enqueue_event(target_url: str, payload: str) -> int:
    async with aiosqlite.connect(DB_PATH) as db:
        cursor = await db.execute(
            "INSERT INTO events (target_url, payload, next_retry_at) VALUES (?, ?, ?)",
            (target_url, payload, time.time()),
        )
        await db.commit()
        return cursor.lastrowid or 0
