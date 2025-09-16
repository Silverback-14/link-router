from fastapi import FastAPI, HTTPException, Request
from pydantic import BaseModel, HttpUrl
from typing import Optional, Dict, List
from contextlib import asynccontextmanager
import secrets, time, asyncio, httpx

@asynccontextmanager
async def lifespan(app: FastAPI):
    asyncio.create_task(worker())
    yield


app = FastAPI(lifespan=lifespan)


class LinkIn(BaseModel):
    ios_url: Optional[HttpUrl] = None
    android_url: Optional[HttpUrl] = None
    web_url: HttpUrl
    postback_url: HttpUrl


links: Dict[str, Dict] = {}
clicks: Dict[str, List[Dict]] = {}
counts: Dict[str, Dict[str,int]] = {}
postback_queue: asyncio.Queue = asyncio.Queue()
processed_postbacks = set()
lock = asyncio.Lock()


def gen_code(n=7):
    alphabet = "abcdefghijklmnopqrstuvwxyz0123456789"
    return ''.join(secrets.choice(alphabet) for _ in range(n))


@app.post("/links", status_code=201)
async def create_link(payload: LinkIn):
    code = gen_code(7)
    async with lock:
        while code in links:
            code = gen_code(7)
        links[code] = {
            "ios_url": str(payload.ios_url) if payload.ios_url else None,
            "android_url": str(payload.android_url) if payload.android_url else None,
            "web_url": str(payload.web_url),
            "postback_url": str(payload.postback_url),
            "created": int(time.time())
        }
        clicks[code] = []
        counts[code] = {"ios":0,"android":0,"web":0}
    return {"code": code}


@app.get("/r/{code}")
async def resolve(code: str, os: Optional[str] = None, click_id: Optional[str] = ""):
    async with lock:
        if code not in links:
            raise HTTPException(404, detail={"error":"not found"})
        entry = links[code]
    os_key = (os or "web").lower()
    if os_key not in ("ios","android","web"):
        os_key = "web"
    dest = entry.get(f"{os_key}_url") or entry["web_url"]
    ts = int(time.time())
    record = {"ts": ts, "os": os_key, "click_id": click_id or ""}
    async with lock:
        clicks[code].append(record)
        counts[code][os_key] = counts[code].get(os_key,0) + 1
    job = {"code": code, "os": os_key, "click_id": click_id or "", "event": "click", "postback_url": entry["postback_url"]}
    await postback_queue.put(job)
    return {"destination": dest}


@app.get("/stats/{code}")
async def stats(code: str):
    async with lock:
        if code not in links:
            raise HTTPException(404, detail={"error":"not found"})
        recent = clicks.get(code,[])[-10:]
        total = len(clicks.get(code,[]))
        by_os = counts.get(code, {"ios":0,"android":0,"web":0})
    return {"code": code, "total_clicks": total, "by_os": by_os, "recent": recent}


async def send_postback(client: httpx.AsyncClient, job: Dict, attempt: int):
    payload = {"code": job["code"], "os": job["os"], "click_id": job["click_id"], "event": job["event"]}
    try:
        print(f"Worker: Sending postback attempt {attempt} for {job['code']} to {job['postback_url']}")
        r = await client.post(job["postback_url"], json=payload, timeout=10.0)
        success = 200 <= r.status_code < 300
        if success:
            print(f"Worker: Postback successful for {job['code']} (status: {r.status_code})")
        else:
            print(f"Worker: Postback failed for {job['code']} (status: {r.status_code})")
        return success
    except Exception as e:
        print(f"Worker: Postback error for {job['code']}: {e}")
        return False


async def worker():
    print("Worker: Background postback worker started")
    async with httpx.AsyncClient() as client:
        while True:
            job = await postback_queue.get()
            key = (job["code"], job["click_id"])
            if key in processed_postbacks:
                print(f"Worker: Skipping duplicate postback for {job['code']}")
                postback_queue.task_done()
                await asyncio.sleep(1)
                continue
            print(f"Worker: Processing postback for {job['code']}")
            success = False
            for attempt in range(1, 4):
                ok = await send_postback(client, job, attempt)
                if ok:
                    success = True
                    processed_postbacks.add(key)
                    break
                await asyncio.sleep(1.0 * attempt)
            postback_queue.task_done()
            await asyncio.sleep(1.0)


if __name__ == "__main__":
    import uvicorn
    uvicorn.run("link_router:app", host="0.0.0.0", port=3000, reload=True)