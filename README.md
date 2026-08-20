#This prototype demonstrates:

QR scan endpoint
Asynchronous print request queue
Pending state while printing is in progress
Webhook confirmation endpoint
Duplicate-scan protection
Out-of-order completion safety using job_id
Prototype: app.py

import asyncio
import random
from enum import Enum
from uuid import uuid4
from typing import Dict, Optional

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel

app = FastAPI(title="Solstice Events Check-in Prototype")

# -----------------------------
# Models
# -----------------------------

class CheckInStatus(str, Enum):
    NOT_CHECKED_IN = "not_checked_in"
    PENDING = "pending"
    CHECKED_IN = "checked_in"


class Attendee(BaseModel):
    attendee_id: str
    name: str
    status: CheckInStatus = CheckInStatus.NOT_CHECKED_IN
    current_job_id: Optional[str] = None


class ScanRequest(BaseModel):
    attendee_id: str


class PrintJob(BaseModel):
    attendee_id: str
    job_id: str


class WebhookRequest(BaseModel):
    attendee_id: str
    job_id: str
    status: str  # expected: "completed"


# -----------------------------
# In-memory storage
# -----------------------------

attendees: Dict[str, Attendee] = {
    "A1": Attendee(attendee_id="A1", name="Alice"),
    "A2": Attendee(attendee_id="A2", name="Bob"),
    "A3": Attendee(attendee_id="A3", name="Charlie"),
}

# Queue for async print requests
print_queue: asyncio.Queue[PrintJob] = asyncio.Queue()

# Lock to protect attendee state transitions
state_lock = asyncio.Lock()


# -----------------------------
# Core state transition logic
# -----------------------------

async def mark_print_completed(attendee_id: str, job_id: str) -> dict:
    """
    Shared logic used by the worker and webhook endpoint.
    Only completes the check-in if the job_id matches the attendee's current pending job.
    """
    async with state_lock:
        attendee = attendees.get(attendee_id)
        if not attendee:
            raise HTTPException(status_code=404, detail="Attendee not found")

        # Ignore stale or duplicate callbacks
        if attendee.current_job_id != job_id:
            return {
                "attendee_id": attendee.attendee_id,
                "name": attendee.name,
                "status": attendee.status,
                "message": "Ignored: stale or duplicate completion callback."
            }

        if attendee.status == CheckInStatus.CHECKED_IN:
            return {
                "attendee_id": attendee.attendee_id,
                "name": attendee.name,
                "status": attendee.status,
                "message": "Ignored: already checked in."
            }

        attendee.status = CheckInStatus.CHECKED_IN
        attendee.current_job_id = None

        return {
            "attendee_id": attendee.attendee_id,
            "name": attendee.name,
            "status": attendee.status,
            "message": "Checked In"
        }


# -----------------------------
# Background worker
# -----------------------------

async def print_worker():
    """
    Simulates the vendor's async print system.
    In production, this worker would publish to the vendor queue and wait for the real webhook.
    """
    while True:
        job = await print_queue.get()

        # Simulate variable vendor processing time
        await asyncio.sleep(random.uniform(1.0, 3.0))

        # Simulate vendor notifying us through webhook
        result = await mark_print_completed(job.attendee_id, job.job_id)
        print(f"[WORKER] Print complete: {result}")

        print_queue.task_done()


@app.on_event("startup")
async def startup_event():
    asyncio.create_task(print_worker())


# -----------------------------
# API endpoints
# -----------------------------

@app.get("/attendees")
async def list_attendees():
    return list(attendees.values())


@app.get("/attendees/{attendee_id}")
async def get_attendee(attendee_id: str):
    attendee = attendees.get(attendee_id)
    if not attendee:
        raise HTTPException(status_code=404, detail="Attendee not found")
    return attendee


@app.post("/scan")
async def scan_attendee(req: ScanRequest):
    """
    Called when staff scans the QR code.
    If attendee is not checked in, mark as pending and enqueue a print job.
    """
    async with state_lock:
        attendee = attendees.get(req.attendee_id)
        if not attendee:
            raise HTTPException(status_code=404, detail="Attendee not found")

        # Prevent duplicate badge printing
        if attendee.status == CheckInStatus.CHECKED_IN:
            return {
                "attendee_id": attendee.attendee_id,
                "name": attendee.name,
                "status": attendee.status,
                "message": "Already checked in. No new badge will be printed."
            }

        if attendee.status == CheckInStatus.PENDING:
            return {
                "attendee_id": attendee.attendee_id,
                "name": attendee.name,
                "status": attendee.status,
                "message": "Badge printing is already pending."
            }

        # Create a job and mark as pending before queueing
        job_id = str(uuid4())
        attendee.status = CheckInStatus.PENDING
        attendee.current_job_id = job_id

        await print_queue.put(PrintJob(attendee_id=attendee.attendee_id, job_id=job_id))

        return {
            "attendee_id": attendee.attendee_id,
            "name": attendee.name,
            "status": attendee.status,
            "job_id": job_id,
            "message": "Badge print queued. Waiting for webhook confirmation."
        }


@app.post("/webhook/print-complete")
async def print_complete_webhook(req: WebhookRequest):
    """
   #External vendor would call this when the badge print is actually completed.
    """
    if req.status != "completed":
        raise HTTPException(status_code=400, detail="Unsupported status")

    result = await mark_print_completed(req.attendee_id, req.job_id)
    return result

#How this prototype works
1) Staff scans attendee QR code

The /scan endpoint:

checks if the attendee exists
prevents duplicates
changes status to pending
creates a unique job_id
puts the print job into the queue
2) Background worker handles printing

The worker simulates the vendor processing the request asynchronously.

3) Completion arrives via webhook

The webhook endpoint updates the attendee to:

checked_in only if the callback matches the current pending job
otherwise ignores stale / duplicate callbacks
Run it

Install dependencies:

pip install fastapi uvicorn

Start the app:

uvicorn app:app --reload

Test it
Scan attendee A1

curl -X POST "http://127.0.0.1:8000/scan" \
  -H "Content-Type: application/json" \
  -d '{"attendee_id":"A1"}'

Scan the same attendee again before completion

curl -X POST "http://127.0.0.1:8000/scan" \
  -H "Content-Type: application/json" \
  -d '{"attendee_id":"A1"}'

You should get a response saying the badge is already pending.

Check final state

curl "http://127.0.0.1:8000/attendees/A1"

#What this prototype demonstrates for the pivot

This is the key shift from synchronous to asynchronous:

Before: scan → wait for printer → show checked in
After: scan → queue request → show pending → webhook confirms → show checked in

And the duplicate-scan rule still works because:

every request gets a unique job_id
only the current pending job can complete the check-in
If you want, I can also give you one of these next:
a version using Redis + Celery
a version using RabbitMQ
a SQLite-backed prototype
a React front end for the kiosk UI
a more production-style FastAPI implementation