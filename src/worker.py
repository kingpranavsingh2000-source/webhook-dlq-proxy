import asyncio
import time
import aiosqlite
import httpx
from db import DB_PATH

MAX_RETRIES = 5


async def process_queue() -> None:
    async with httpx.AsyncClient(timeout=10.0) as client:
        while True:
            now = time.time()
            async with aiosqlite.connect(DB_PATH) as db:
                db.row_factory = aiosqlite.Row
                cursor = await db.execute(
                    "SELECT * FROM events WHERE status = 'pending' AND next_retry_at <= ? LIMIT 20",
                    (now,),
                )
                rows = await cursor.fetchall()

                for row in rows:
                    try:
                        resp = await client.post(
                            row["target_url"],
                            content=row["payload"],
                            headers={"Content-Type": "application/json"},
                        )
                        if 200 <= resp.status_code < 300:
                            await db.execute(
                                "UPDATE events SET status = 'delivered' WHERE id = ?",
                                (row["id"],),
                            )
                            continue
                        err = f"HTTP {resp.status_code}"
                    except Exception as exc:
                        err = str(exc)

                    attempts = row["attempts"] + 1
                    if attempts >= MAX_RETRIES:
                        await db.execute(
                            "UPDATE events SET status = 'dlq', attempts = ?, last_error = ? WHERE id = ?",
                            (attempts, err, row["id"]),
                        )
                    else:
                        backoff = 2 ** attempts
                        await db.execute(
                            "UPDATE events SET attempts = ?, next_retry_at = ?, last_error = ? WHERE id = ?",
                            (attempts, time.time() + backoff, err, row["id"]),
                        )
                await db.commit()
            await asyncio.sleep(2)
