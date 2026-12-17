from __future__ import annotations

import json
from collections.abc import AsyncGenerator
from typing import Annotated

from fastapi import APIRouter, Query
from fastapi.responses import StreamingResponse

from lumen_social.surfaces.api.deps import ActorDep, BusDep

router = APIRouter(prefix="/api/v1/events", tags=["events"])


@router.get("/stream")
async def stream_events(
    _actor: ActorDep,
    bus: BusDep,
    since_seq: Annotated[int, Query(ge=0)] = 0,
    limit: Annotated[int, Query(ge=1, le=200)] = 50,
) -> StreamingResponse:
    async def _gen() -> AsyncGenerator[str]:
        rows = await bus.list_events(since_seq=since_seq, limit=limit)
        for row in rows:
            frame = {
                "seq": row.seq,
                "correlation_id": row.correlation_id,
                "actor_kind": row.actor_kind,
                "actor_id": row.actor_id,
                "event_type": row.event_type,
                "entity_type": row.entity_type,
                "entity_id": str(row.entity_id),
                "payload": row.payload_json,
            }
            yield f"id: {row.seq}\nevent: {row.event_type}\ndata: {json.dumps(frame)}\n\n"

    return StreamingResponse(_gen(), media_type="text/event-stream")
