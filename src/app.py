import asyncio
import json
import time
from contextlib import asynccontextmanager
from typing import Any, Dict

import aiosqlite
from fastapi import FastAPI, Header, HTTPException
from db import DB_PATH, enqueue_event, init_db
from worker import process_queue


@asynccontextmanager
async def lifespan(_: FastAPI):
    await init_db()
    task = asyncio.create_task(process_queue())
    yield
    task.cancel()


app = FastAPI(title="Webhook DLQ Proxy", lifespan=lifespan)


@app.post("/ingest")
async def ingest(
    payload: Dict[str, Any],
    x_target_url: str = Header(..., description="Downstream destination URL"),
) -> Dict[str, Any]:
    event_id = await enqueue_event(x_target_url, json.dumps(payload))
    return {"queued": True, "event_id": event_id}


@app.get("/dlq")
async def list_dlq() -> Dict[str, Any]:
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        cursor = await db.execute("SELECT * FROM events WHERE status = 'dlq'")
        rows = await cursor.fetchall()
        return {"dead_letters": [dict(r) for r in rows]}


@app.post("/dlq/{event_id}/replay")
async def replay_dlq(event_id: int) -> Dict[str, Any]:
    async with aiosqlite.connect(DB_PATH) as db:
        cursor = await db.execute(
            "UPDATE events SET status = 'pending', attempts = 0, next_retry_at = ? WHERE id = ? AND status = 'dlq'",
            (time.time(), event_id),
        )
        await db.commit()
        if cursor.rowcount == 0:
            raise HTTPException(status_code=404, detail="DLQ event not found")
    return {"replayed": True, "event_id": event_id}
