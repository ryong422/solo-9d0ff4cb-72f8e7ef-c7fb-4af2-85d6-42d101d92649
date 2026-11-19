#!/usr/bin/env python3
"""只读查询 API 的端到端自测。

前置条件：
- API 已在 BASE_URL（默认 http://127.0.0.1:8000）运行，POOL_SIZE=4；
- 可选：环境变量 PSQL 给出 psql 连接串（如
  "postgresql://app:app@127.0.0.1:5432/demo"），用于服务端核对
  （连接数上限、无残留活跃查询、无失败事务）；未提供则跳过这些检查。

用法：python3 tests/selftest.py
"""

from __future__ import annotations

import asyncio
import os
import random
import subprocess
import sys
import time
from contextlib import suppress

import httpx

BASE = os.environ.get("BASE_URL", "http://127.0.0.1:8000")
POOL_SIZE = int(os.environ.get("POOL_SIZE", "4"))
PSQL = os.environ.get("PSQL")  # 例如 postgresql://app:app@127.0.0.1:5432/demo
# 两组演示身份（与 docker-compose.yml 的 DEMO_IDENTITIES 对应）。
IDENTITIES = {
    "a": ("demo-a", "pass-a", "cust-a", 3),  # 登录名, 密码, 客户号, 订单数
    "b": ("demo-b", "pass-b", "cust-b", 2),
}

failures: list[str] = []


def check(name: str, cond: bool, detail: str = "") -> None:
    print(f"[{'PASS' if cond else 'FAIL'}] {name}"
          + (f"  -- {detail}" if detail and not cond else ""))
    if not cond:
        failures.append(f"{name}: {detail}")


async def stats(client: httpx.AsyncClient) -> dict:
    return (await client.get("/pool/stats")).json()


def server_count(where: str = "") -> int | None:
    """通过 pg_stat_activity 做服务端核对；无 psql 时返回 None。"""
    if not PSQL:
        return None
    sql = ("SELECT count(*) FROM pg_stat_activity "
           "WHERE application_name = 'ro-api' " + where)
    try:
        out = subprocess.run(
            ["psql", PSQL, "-tAc", sql],
            capture_output=True, text=True, timeout=10)
        if out.returncode != 0:
            return None
        return int(out.stdout.strip())
    except Exception:
        return None


class Sampler:
    """高频采样 /pool/stats，校验不变量：
    idle + in_use + cleaning == size 且 opened_connections <= size。"""

    def __init__(self, client: httpx.AsyncClient):
        self.client = client
        self.violations: list[str] = []
        self.max_in_use = 0
        self.max_waiting = 0
        self._stop = asyncio.Event()

    async def run(self) -> None:
        while not self._stop.is_set():
            try:
                s = (await self.client.get("/pool/stats")).json()
                self.max_in_use = max(self.max_in_use, s["in_use"])
                self.max_waiting = max(self.max_waiting, s["waiting"])
                total = s["idle"] + s["in_use"] + s["cleaning"]
                if total != s["size"]:
                    self.violations.append(f"slot leak: {s}")
                if s["in_use"] > s["size"] or s["opened_connections"] > s["size"]:
                    self.violations.append(f"limit exceeded: {s}")
            except Exception as exc:  # noqa: BLE001
                self.violations.append(f"sampler error: {exc}")
            await asyncio.sleep(0.05)

    def stop(self) -> None:
        self._stop.set()


async def wait_pool_idle(client: httpx.AsyncClient, timeout: float = 15) -> dict:
    deadline = time.monotonic() + timeout
    s = await stats(client)
    while time.monotonic() < deadline:
        if s["idle"] == POOL_SIZE and s["cleaning"] == 0 and s["waiting"] == 0:
            break
        await asyncio.sleep(0.1)
        s = await stats(client)
    return s


# ---------------------------------------------------------------- 用例

async def t_normal(client):
    r = await client.post("/query/normal", json={"limit": 3})
    check("normal: 200", r.status_code == 200, r.text)
    if r.status_code == 200:
        check("normal: 3 rows", len(r.json().get("rows", [])) == 3, r.text)


async def t_queue(client):
    """8 个慢查询、池大小 4：4 个执行、4 个排队，最终全部完成。"""
    sampler = Sampler(client)
    stask = asyncio.create_task(sampler.run())
    reqs = [asyncio.create_task(client.post("/query/slow", json={
        "delay_seconds": 2, "acquire_timeout": 30, "query_timeout": 30}))
        for _ in range(8)]
    await asyncio.sleep(0.7)
    mid = await stats(client)
    check("queue: in_use == size", mid["in_use"] == POOL_SIZE, str(mid))
    check("queue: waiting == 4", mid["waiting"] == 4, str(mid))
    results = await asyncio.gather(*reqs)
    sampler.stop()
    await stask
    codes = [r.status_code for r in results]
    check("queue: all 8 finished 200", all(c == 200 for c in codes), str(codes))
    check("queue: invariants held", not sampler.violations,
          "; ".join(sampler.violations[:3]))
    s = await wait_pool_idle(client)
    check("queue: pool idle again", s["idle"] == POOL_SIZE, str(s))


async def t_acquire_timeout(client):
    """池被占满时，acquire_timeout=1 的请求应在约 1 秒后拿到 503。"""
    blockers = [asyncio.create_task(client.post("/query/slow", json={
        "delay_seconds": 3, "acquire_timeout": 30, "query_timeout": 30}))
        for _ in range(POOL_SIZE)]
    await asyncio.sleep(0.7)
    t0 = time.monotonic()
    r = await client.post("/query/slow", json={
        "delay_seconds": 0.1, "acquire_timeout": 1, "query_timeout": 5})
    dt = time.monotonic() - t0
    check("acquire-timeout: 503", r.status_code == 503,
          f"{r.status_code} {r.text}")
    check("acquire-timeout: ~1s", 0.8 < dt < 2.5, f"{dt:.2f}s")
    results = await asyncio.gather(*blockers)
    check("acquire-timeout: blockers finished",
          all(x.status_code == 200 for x in results),
          str([x.status_code for x in results]))
    await wait_pool_idle(client)


async def t_queue_cancel(client):
    """排队中的请求被客户端取消后，队列名额应立即释放。"""
    blockers = [asyncio.create_task(client.post("/query/slow", json={
        "delay_seconds": 2.5, "acquire_timeout": 30, "query_timeout": 30}))
        for _ in range(POOL_SIZE)]
    await asyncio.sleep(0.7)
    before = await stats(client)
    queued = asyncio.create_task(client.post("/query/slow", json={
        "delay_seconds": 0.1, "acquire_timeout": 30, "query_timeout": 5}))
    await asyncio.sleep(0.5)
    mid = await stats(client)
    check("cancel: waiting grew by 1",
          mid["waiting"] == before["waiting"] + 1, f"{before} -> {mid}")
    queued.cancel()  # 客户端放弃 -> 服务端应观测到断开
    with suppress(asyncio.CancelledError):
        await queued
    deadline = time.monotonic() + 5
    s = await stats(client)
    while time.monotonic() < deadline and s["waiting"] != before["waiting"]:
        await asyncio.sleep(0.1)
        s = await stats(client)
    check("cancel: queue slot released", s["waiting"] == before["waiting"],
          str(s))
    check("cancel: counter bumped",
          s["counters"]["queue_cancelled"] > before["counters"]["queue_cancelled"],
          str(s["counters"]))
    results = await asyncio.gather(*blockers)
    check("cancel: blockers still finish",
          all(x.status_code == 200 for x in results),
          str([x.status_code for x in results]))
    await wait_pool_idle(client)


async def t_query_timeout(client):
    """query_timeout=1 的慢查询：504；连接不得带伤复用，池应恢复。"""
    before = await stats(client)
    t0 = time.monotonic()
    r = await client.post("/query/slow", json={
        "delay_seconds": 10, "acquire_timeout": 5, "query_timeout": 1})
    dt = time.monotonic() - t0
    check("query-timeout: 504", r.status_code == 504,
          f"{r.status_code} {r.text}")
    check("query-timeout: ~1s", 0.8 < dt < 3, f"{dt:.2f}s")
    s = await wait_pool_idle(client)
    check("query-timeout: pool recovered", s["idle"] == POOL_SIZE, str(s))
    c, b = s["counters"], before["counters"]
    check("query-timeout: recycled or replaced",
          c["recycled"] + c["replaced"] > b["recycled"] + b["replaced"], str(c))
    n = server_count()
    if n is not None:
        check("query-timeout: server conns <= size", n <= POOL_SIZE, f"n={n}")
    active = server_count("AND state = 'active'")
    if active is not None:
        check("query-timeout: nothing running server-side", active == 0,
              f"active={active}")
    r = await client.post("/query/normal", json={"limit": 1})
    check("query-timeout: normal query after", r.status_code == 200, r.text)


async def t_sql_error(client):
    """两种 SQL 报错：连接须清理/更换后才能复用，后续查询不受影响。"""
    before = await stats(client)
    r = await client.post("/query/error", json={"mode": "autocommit"})
    check("sql-error: autocommit -> 400", r.status_code == 400,
          f"{r.status_code} {r.text}")
    r = await client.post("/query/error", json={"mode": "transaction"})
    check("sql-error: transaction -> 400", r.status_code == 400,
          f"{r.status_code} {r.text}")
    s = await wait_pool_idle(client)
    c, b = s["counters"], before["counters"]
    check("sql-error: 2 connections sanitized",
          c["recycled"] + c["replaced"] >= b["recycled"] + b["replaced"] + 2,
          f"{b} -> {c}")
    aborted = server_count("AND state = 'idle in transaction (aborted)'")
    if aborted is not None:
        check("sql-error: no failed transaction left", aborted == 0,
              f"aborted={aborted}")
    # 池里每条连接都可能被轮到，多发几个普通查询验证没有残留事务
    results = await asyncio.gather(*[
        client.post("/query/normal", json={"limit": 2}) for _ in range(8)])
    check("sql-error: normal queries after",
          all(x.status_code == 200 for x in results),
          str([x.status_code for x in results]))


async def t_disconnect(client):
    """客户端在慢查询执行中断开：连接不得带伤复用，池应恢复。"""
    before = await stats(client)
    req = asyncio.create_task(client.post("/query/slow", json={
        "delay_seconds": 10, "acquire_timeout": 5, "query_timeout": 30}))
    await asyncio.sleep(0.7)
    req.cancel()
    with suppress(asyncio.CancelledError):
        await req
    s = await wait_pool_idle(client)
    check("disconnect: pool recovered", s["idle"] == POOL_SIZE, str(s))
    check("disconnect: counter bumped",
          s["counters"]["client_disconnects"]
          > before["counters"]["client_disconnects"], str(s["counters"]))
    active = server_count("AND state = 'active'")
    if active is not None:
        check("disconnect: nothing running server-side", active == 0,
              f"active={active}")
    r = await client.post("/query/normal", json={"limit": 1})
    check("disconnect: normal query after", r.status_code == 200, r.text)


async def t_stress(client):
    """取消与归还交错的压力测试：连接数不得越限，其他请求照常完成。"""
    sampler = Sampler(client)
    stask = asyncio.create_task(sampler.run())
    rng = random.Random(42)

    async def one(i: int):
        kind = i % 5
        try:
            if kind == 0:
                return await client.post("/query/error", json={
                    "mode": "transaction" if i % 10 == 0 else "autocommit"})
            if kind in (1, 2):
                return await client.post("/query/slow", json={
                    "delay_seconds": rng.uniform(0.3, 1.5),
                    "acquire_timeout": rng.choice([0.5, 2, 30]),
                    "query_timeout": rng.choice([0.5, 2, 30])})
            return await client.post("/query/normal", json={
                "limit": 3,
                "acquire_timeout": rng.choice([0.5, 30]),
                "query_timeout": 10})
        except Exception:  # noqa: BLE001 - 客户端侧异常不计失败
            return None

    async def aborted(_: int):
        t = asyncio.create_task(client.post("/query/slow", json={
            "delay_seconds": 3, "acquire_timeout": 30, "query_timeout": 30}))
        await asyncio.sleep(rng.uniform(0.1, 0.8))
        t.cancel()
        with suppress(asyncio.CancelledError):
            await t

    tasks = ([one(i) for i in range(30)]
             + [aborted(i) for i in range(6)])
    results = await asyncio.gather(*tasks)
    sampler.stop()
    await stask
    ok = sum(1 for r in results
             if r is not None and r.status_code == 200)
    check("stress: some requests completed", ok >= 10, f"ok={ok}")
    check("stress: invariants held", not sampler.violations,
          "; ".join(sampler.violations[:5]))
    s = await wait_pool_idle(client, timeout=20)
    check("stress: pool fully recovered",
          s["idle"] == POOL_SIZE and s["cleaning"] == 0 and s["waiting"] == 0,
          str(s))
    check("stress: opened == size", s["opened_connections"] == POOL_SIZE,
          str(s))
    n = server_count()
    if n is not None:
        check("stress: server conns == size", n == POOL_SIZE, f"n={n}")
    r = await client.post("/query/normal", json={"limit": 1})
    check("stress: normal query after", r.status_code == 200, r.text)
    print("  stress counters:", s["counters"])


# ------------------------------------------------------ 客户订单隔离用例

async def t_orders_auth(client):
    """无身份 / 错误凭证不得访问订单；凭证映射出的客户号正确。"""
    r = await client.post("/orders", json={})
    check("orders-auth: no credentials -> 401",
          r.status_code == 401, r.text)
    check("orders-auth: 401 carries WWW-Authenticate",
          r.headers.get("WWW-Authenticate", "").startswith("Basic"),
          str(dict(r.headers)))
    r = await client.post("/orders", auth=("demo-a", "wrong-password"),
                          json={})
    check("orders-auth: bad password -> 401", r.status_code == 401, r.text)
    r = await client.get("/whoami", auth=("demo-b", "pass-b"))
    check("orders-auth: whoami maps demo-b -> cust-b",
          r.status_code == 200 and r.json()["customer_id"] == "cust-b",
          r.text)


async def t_orders_isolation(client):
    """每个客户只能看到自己的订单；请求体伪造客户号无效；交错复用不串号。"""
    async def fetch(login, password, payload=None):
        return await client.post("/orders", auth=(login, password),
                                 json=payload or {"limit": 100})

    for key, (login, pw, cust, n) in IDENTITIES.items():
        r = await fetch(login, pw)
        check(f"orders-isolation({key}): 200", r.status_code == 200, r.text)
        if r.status_code == 200:
            d = r.json()
            owners = {row["customer_id"] for row in d["rows"]}
            check(f"orders-isolation({key}): only {n} own rows",
                  d["customer_id"] == cust and owners == {cust}
                  and len(d["rows"]) == n, str(d))

    # 请求体里塞别人的客户号必须被忽略（授权只认服务端凭证映射）。
    r = await fetch("demo-a", "pass-a",
                    {"customer_id": "cust-b", "limit": 100})
    owners = {row["customer_id"] for row in r.json().get("rows", [])}
    check("orders-isolation: spoofed customer_id in body ignored",
          r.status_code == 200 and owners == {"cust-a"}, r.text)

    # 高频交错：两个客户轮流/并发借同一池连接，逐请求校验。
    async def hit(i):
        key = "a" if i % 2 == 0 else "b"
        login, pw, cust, n = IDENTITIES[key]
        r = await fetch(login, pw)
        if r.status_code != 200:
            return False
        d = r.json()
        return ({x["customer_id"] for x in d["rows"]} == {cust}
                and len(d["rows"]) == n)

    results = await asyncio.gather(*[hit(i) for i in range(40)])
    check("orders-isolation: 40 interleaved requests all isolated",
          all(results), f"{sum(results)}/40")


async def t_orders_after_faults(client):
    """先把池里每条连接都弄脏（查询超时 + 两类 SQL 报错 + 客户端断开），
    再交错查询订单：清理/更换后的连接复用到另一客户时绝不串号。"""
    # 打满并污染：4 个查询超时
    await asyncio.gather(*[
        client.post("/query/slow", json={
            "delay_seconds": 10, "acquire_timeout": 10,
            "query_timeout": 1}) for _ in range(POOL_SIZE)])
    # 两类 SQL 报错
    await client.post("/query/error", json={"mode": "autocommit"})
    await client.post("/query/error", json={"mode": "transaction"})
    # 一次客户端断开
    t = asyncio.create_task(client.post("/query/slow", json={
        "delay_seconds": 10, "acquire_timeout": 10, "query_timeout": 30}))
    await asyncio.sleep(0.7)
    t.cancel()
    with suppress(asyncio.CancelledError):
        await t
    s = await wait_pool_idle(client)
    check("orders-after-faults: pool recovered",
          s["idle"] == POOL_SIZE and s["cleaning"] == 0, str(s))
    c = s["counters"]
    check("orders-after-faults: connections were sanitized",
          c["recycled"] + c["replaced"] > 0, str(c))

    # 故障之后，两个客户各查多轮，覆盖所有被清理过的连接。
    async def hit(i):
        key = "a" if i % 2 == 0 else "b"
        login, pw, cust, n = IDENTITIES[key]
        r = await client.post(
            "/orders", auth=(login, pw), json={"limit": 100})
        if r.status_code != 200:
            return False
        d = r.json()
        return ({x["customer_id"] for x in d["rows"]} == {cust}
                and len(d["rows"]) == n)

    results = await asyncio.gather(*[hit(i) for i in range(24)])
    check("orders-after-faults: 24 order requests all isolated",
          all(results), f"{sum(results)}/24")

    # 服务端核对：所有 ro_api 会话回到 idle，无残留事务。
    idle_tx = server_count("AND state LIKE 'idle in transaction%'")
    if idle_tx is not None:
        check("orders-after-faults: no leftover transactions server-side",
              idle_tx == 0, f"idle-in-tx={idle_tx}")
    active = server_count("AND state = 'active'")
    if active is not None:
        check("orders-after-faults: no active query server-side",
              active == 0, f"active={active}")


# ---------------------------------------------------------------- 入口

async def main() -> int:
    timeout = httpx.Timeout(60.0)
    async with httpx.AsyncClient(base_url=BASE, timeout=timeout) as client:
        for _ in range(60):
            try:
                if (await client.get("/pool/stats")).status_code == 200:
                    break
            except Exception:  # noqa: BLE001
                await asyncio.sleep(1)
        else:
            print(f"API not reachable at {BASE}")
            return 2
        print(f"API up at {BASE}, pool size = {POOL_SIZE}, "
              f"psql checks: {'on' if PSQL else 'off'}")
        await t_normal(client)
        await t_queue(client)
        await t_acquire_timeout(client)
        await t_queue_cancel(client)
        await t_query_timeout(client)
        await t_sql_error(client)
        await t_disconnect(client)
        await t_stress(client)
        await t_orders_auth(client)
        await t_orders_isolation(client)
        await t_orders_after_faults(client)
    print()
    if failures:
        print(f"{len(failures)} FAILURE(S):")
        for f in failures:
            print(" -", f)
        return 1
    print("ALL TESTS PASSED")
    return 0


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
