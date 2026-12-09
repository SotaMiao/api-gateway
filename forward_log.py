import asyncio
import base64
import json
import logging
import os
from datetime import datetime, timezone
from pathlib import Path


logger = logging.getLogger("llm-gateway")

SENSITIVE_HEADERS = {
    b"authorization", b"proxy-authorization", b"cookie", b"set-cookie",
    b"api-key", b"x-api-key", b"x-goog-api-key",
}


def encode_body(body: bytes):
    try:
        return {"encoding": "utf-8", "data": body.decode("utf-8")}
    except UnicodeDecodeError:
        return {"encoding": "base64", "data": base64.b64encode(body).decode("ascii")}


class ForwardLog:
    MAX_PENDING_RECORDS = 8192
    MAX_PENDING_BYTES = 128 * 1024 * 1024
    BATCH_RECORDS = 512

    def __init__(self, path: Path, mode: str):
        if mode not in {"summary", "full"}:
            raise RuntimeError("FORWARD_LOG_MODE must be summary or full")
        self.path = path
        self.full = mode == "full"
        self.queue = asyncio.Queue()
        self.pending_records = 0
        self.pending_bytes = 0
        self.dropped = 0

    async def __aenter__(self):
        self.worker = asyncio.create_task(self._run())
        return self

    async def __aexit__(self, *exc):
        self.queue.put_nowait(None)
        await self.worker

    def append(self, request_id: str, event: str, **fields):
        # Bound retained payloads, including batches already handed to the writer.
        # Headers and fields also consume memory, so impose a separate record limit.
        size = len(fields.get("body", b""))
        if (self.pending_records >= self.MAX_PENDING_RECORDS
                or self.pending_bytes + size > self.MAX_PENDING_BYTES):
            self.dropped += 1
            return

        record = {"timestamp": datetime.now(timezone.utc), "request_id": request_id,
                  "event": event, **fields}
        self.pending_records += 1
        self.pending_bytes += size
        self.queue.put_nowait((record, size))

    async def _run(self):
        stopping = False
        while not stopping:
            batch = []
            size = 0
            item = await self.queue.get()
            while item is not None:
                record, record_size = item
                batch.append(record)
                size += record_size
                if len(batch) >= self.BATCH_RECORDS or self.queue.empty():
                    break
                item = self.queue.get_nowait()
            stopping = item is None

            if batch:
                try:
                    await asyncio.to_thread(self._write, batch)
                finally:
                    self.pending_records -= len(batch)
                    self.pending_bytes -= size
            if self.dropped:
                logger.warning("Forward log queue was full, dropped %d records", self.dropped)
                self.dropped = 0

    def _write(self, batch):
        try:
            fd = os.open(self.path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
            with os.fdopen(fd, "a", encoding="utf-8") as log:
                for record in batch:
                    record["timestamp"] = record["timestamp"].isoformat()
                    if "headers" in record:
                        record["headers"] = [
                            (key.decode("latin-1"), "[REDACTED]" if key.lower() in SENSITIVE_HEADERS
                             else value.decode("latin-1"))
                            for key, value in record["headers"]
                        ]
                    if "body" in record:
                        record["body"] = encode_body(record["body"])
                    log.write(json.dumps(record, ensure_ascii=False) + "\n")
        except OSError:
            logger.exception("Could not write forward log batch of %d records", len(batch))
