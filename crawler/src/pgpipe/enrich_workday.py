"""Patient Workday reader: one lane per Workday data centre, slow, and a refusal pauses that lane.

Usage: python -m src.pgpipe.enrich_workday --boards boards.tsv --out adv_workday.db [--hours 11]
A 429/503 is the site saying "not now": the lane waits 30 min, doubling to 2 h, then tries one request.
Resumable: only boards read in full are marked done.
"""
from __future__ import annotations

import argparse
import asyncio
import collections
import json
import logging
import time

import httpx
import structlog

from src.pgpipe import enrich_adverts as ea
from src.pgpipe import enrich_common as ec


class Lanes:
    def __init__(self, lane_gap: float, total_gap: float, pause: float = 1800.0, max_pause: float = 7200.0) -> None:
        self.lane_gap, self.total_gap, self.first, self.max_pause = lane_gap, total_gap, pause, max_pause
        self.next: dict[str, float] = {}
        self.pause: dict[str, float] = {}
        self.refused: set[str] = set()
        self.count: collections.Counter = collections.Counter()

    async def before(self, req: httpx.Request) -> None:
        lane = ec.HostGate.shard(req.url.host)
        if lane in self.refused:
            raise httpx.RequestError("lane paused", request=req)      # nothing more is sent to it
        loop = asyncio.get_running_loop()
        while (due := max(self.next.get(lane, 0), self.next.get("*", 0))) > loop.time():
            await asyncio.sleep(due - loop.time())
        self.next[lane], self.next["*"] = loop.time() + self.lane_gap, loop.time() + self.total_gap
        self.count["requests"] += 1

    async def after(self, resp: httpx.Response) -> None:
        lane = ec.HostGate.shard(resp.request.url.host)
        if resp.status_code in (429, 503):
            self.refused.add(lane)
            self.count["refused"] += 1
        else:
            self.pause.pop(lane, None)

    def rest(self, lane: str) -> float:
        """Seconds this lane must now stay quiet."""
        self.pause[lane] = min(self.pause.get(lane, self.first / 2) * 2, self.max_pause)
        self.refused.discard(lane)
        return self.pause[lane]


async def run(boards: list[dict], out: str, hours: float, lane_gap: float, total_gap: float) -> None:
    con = ec.open_db(out)
    done = {r[0] for r in con.execute("SELECT key FROM done")}
    lanes: dict[str, list[dict]] = collections.defaultdict(list)
    for b in boards:
        if b["monitor_type"] == "workday" and b["board_url"] not in done:
            lanes[ea._shard(b)].append(b)
    gate, stats, end = Lanes(lane_gap, total_gap), collections.Counter(), time.monotonic() + hours * 3600

    async def lane(name: str, todo: collections.deque, client: httpx.AsyncClient) -> None:
        while todo and time.monotonic() < end:
            board, status = todo.popleft(), "ok"
            try:
                jobs = await ea.fetch_workday(board, client)
            except ea.BoardGoneError:
                jobs, status = [], "gone"
            except Exception as exc:
                if name not in gate.refused:
                    stats[f"err_{type(exc).__name__}"] += 1     # left for a rerun
                    continue
            if name in gate.refused:
                todo.appendleft(board)
                wait = gate.rest(name)
                if time.monotonic() + wait > end:
                    return
                await asyncio.sleep(wait)
                continue
            if status == "ok":
                ea.write(con, board, ea.extract(board, jobs))
                stats["jobs"] += len(jobs)
            else:
                with con:
                    con.execute("INSERT OR REPLACE INTO done VALUES(?,?,?)", (board["board_url"], status, ec.now()))
            stats[status] += 1
            stats[f"lane_{name}"] += 1
            if stats["ok"] % 200 == 0:
                print(f"progress {stats['ok']} ok, {gate.count['refused']} refusals", flush=True)

    async with httpx.AsyncClient(timeout=httpx.Timeout(30.0, pool=None), headers={"User-Agent": ec.USER_AGENT},
                                 event_hooks={"request": [gate.before], "response": [gate.after]}) as client:
        await asyncio.gather(*(lane(n, collections.deque(v), client) for n, v in lanes.items()))
    left = sum(map(len, lanes.values())) - stats["ok"] - stats["gone"]
    print(json.dumps({**stats, **gate.count, "left": left}))


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--boards", required=True)
    ap.add_argument("--out", required=True)
    ap.add_argument("--hours", type=float, default=11)
    ap.add_argument("--lane-gap", type=float, default=3.0)
    ap.add_argument("--total-gap", type=float, default=1.0)
    a = ap.parse_args()
    logging.disable(logging.CRITICAL)
    structlog.configure(wrapper_class=structlog.make_filtering_bound_logger(logging.CRITICAL))
    asyncio.run(run(ea.load_boards(a.boards), a.out, a.hours, a.lane_gap, a.total_gap))


if __name__ == "__main__":
    main()
