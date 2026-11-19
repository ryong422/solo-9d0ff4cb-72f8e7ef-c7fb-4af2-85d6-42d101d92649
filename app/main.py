"""只读查询 API：多个应用共享有限的 PostgreSQL 连接。

- 等待连接与执行查询的超时相互独立，可按请求设置；
- 排队中的请求被取消后立即释放队列名额；
- 查询超时、客户端断开或 SQL 报错后，连接标记为“脏”并交还连接池，
  只有确认会话状态已清理的连接才会被复用，否则更换新连接。
"""

from __future__ import annotations

import asyncio
import logging
import os
import time
from contextlib import asynccontextmanager, suppress
from typing import Any, Awaitable, Callable, Literal

import psycopg
from fastapi import Depends, FastAPI, Request
from fastapi.responses import JSONResponse, RedirectResponse
from psycopg.pq import TransactionStatus
from pydantic import BaseModel, Field

from identity import Identity, require_identity
from pool import AcquireTimeoutError, AsyncPool, PoolClosedError, PoolConfig

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s %(message)s",
)
logger = logging.getLogger("api")

# 会话级自定义 GUC，RLS 策略 orders_owner_only 读取它。
_CUSTOMER_GUC = "app.customer_id"


# ---------------------------------------------------------------- 异常类型

class ClientGone(Exception):
    """客户端在排队或查询期间断开连接。"""


class QueryTimeout(Exception):
    """查询未在请求给定的超时时间内完成。"""


class SqlFailed(Exception):
    """SQL 执行报错。status_code 区分客户端 SQL 错误(400)与连接故障(502)。"""

    def __init__(self, detail: str, status_code: int = 400):
        super().__init__(detail)
        self.status_code = status_code


# ---------------------------------------------------------------- 请求模型

class QueryOpts(BaseModel):
    acquire_timeout: float | None = Field(
        10.0, description="等待连接的最长时间（秒），null 表示不限")
    query_timeout: float | None = Field(
        30.0, description="查询执行超时（秒），null 表示不限")


class NormalQuery(QueryOpts):
    limit: int = Field(5, ge=1, le=100, description="返回行数")


class SlowQuery(QueryOpts):
    delay_seconds: float = Field(
        5.0, ge=0, le=120, description="pg_sleep 延时秒数")


class ErrorQuery(QueryOpts):
    mode: Literal["autocommit", "transaction"] = Field(
        "autocommit",
        description="autocommit=单语句报错；transaction=BEGIN 后报错，留下失败事务")


class Burst(BaseModel):
    n: int = Field(8, ge=1, le=64, description="并发慢查询数量")
    delay_seconds: float = Field(3.0, ge=0, le=120)
    acquire_timeout: float | None = Field(30.0, description="每个请求的等连接超时")


class OrderQuery(QueryOpts):
    limit: int = Field(
        20, ge=1, le=100,
        description="返回行数上限。注意：请求体不接受客户号——客户身份只来自"
                    " HTTP Basic 凭证，由服务端映射")


# ---------------------------------------------------------------- 应用装配

@asynccontextmanager
async def lifespan(app: FastAPI):
    # 连接池统一使用受限的只读账号 ro_api（非属主、无 BYPASSRLS、
    # 仅有 SELECT）。即使应用层出错，数据库侧的 RLS 仍是最后一道防线。
    pool = AsyncPool(PoolConfig(
        size=int(os.environ.get("POOL_SIZE", "4")),
        dsn=dict(
            host=os.environ.get("PGHOST", "localhost"),
            port=int(os.environ.get("PGPORT", "5432")),
            dbname=os.environ.get("PGDATABASE", "demo"),
            user=os.environ.get("PGROLE", "ro_api"),
            password=os.environ.get("PGROLE_PASSWORD", "ro_api"),
        ),
        # 脏连接清理时必须复位客户身份 GUC：会话级 SET 不随事务回滚清除，
        # 不复位会让身份随复用连接泄漏给下一个客户。
        reset_gucs=(_CUSTOMER_GUC,),
    ))
    await pool.start()
    app.state.pool = pool
    logger.info("pool ready: %s", await pool.stats())
    yield
    await pool.close()


app = FastAPI(
    title="只读查询 API（带守护的连接池 + 客户订单 RLS 隔离）",
    description=(
        "多个应用共享有限的 PostgreSQL 连接。支持普通 / 延时 / 报错查询，"
        "可在 /pool/stats 查看连接池在用数、等待数等指标。\n\n"
        "## 按客户查看订单（POST /orders）\n"
        "- 点右上角 **Authorize**，用演示身份登录：`demo-a`/`pass-a` "
        "（客户 cust-a）或 `demo-b`/`pass-b`（客户 cust-b）；\n"
        "- 客户号只由服务端按登录凭证映射，请求体里传 customer_id 无效；\n"
        "- 过滤由 PostgreSQL 行级安全策略在数据库内部完成，"
        "事务结束身份即失效，连接复用不会串客户。"
    ),
    lifespan=lifespan,
)

# 让 Swagger UI（/docs）显示 Authorize 按钮并随请求带 Authorization 头。
HTTP_BASIC = {"type": "http", "scheme": "basic"}


def _custom_openapi():
    if app.openapi_schema:
        return app.openapi_schema
    from fastapi.openapi.utils import get_openapi

    schema = get_openapi(
        title=app.title,
        version=app.version,
        description=app.description,
        routes=app.routes,
    )
    schema.setdefault("components", {})["securitySchemes"] = {
        "HTTPBasic": HTTP_BASIC}
    # 只有需要身份的接口标注安全要求；查询类/指标接口保持匿名。
    for path in ("/orders", "/whoami"):
        method = schema["paths"][path]["post"] if path == "/orders" \
            else schema["paths"][path]["get"]
        method["security"] = [{"HTTPBasic": []}]
    app.openapi_schema = schema
    return schema


app.openapi = _custom_openapi  # type: ignore[method-assign]


@app.exception_handler(AcquireTimeoutError)
async def _on_acquire_timeout(req: Request, exc: AcquireTimeoutError):
    return JSONResponse(
        {"error": "acquire_timeout", "detail": str(exc)}, status_code=503)


@app.exception_handler(QueryTimeout)
async def _on_query_timeout(req: Request, exc: QueryTimeout):
    return JSONResponse(
        {"error": "query_timeout", "detail": str(exc)}, status_code=504)


@app.exception_handler(SqlFailed)
async def _on_sql_failed(req: Request, exc: SqlFailed):
    return JSONResponse(
        {"error": "sql_error", "detail": str(exc)}, status_code=exc.status_code)


@app.exception_handler(ClientGone)
async def _on_client_gone(req: Request, exc: ClientGone):
    # 客户端已经断开，响应大概率发不出去，状态码仅作记录用途。
    return JSONResponse({"error": "client_disconnected"}, status_code=499)


# ---------------------------------------------------------------- 核心执行逻辑

async def _watch_disconnect(request: Request) -> None:
    while not await request.is_disconnected():
        await asyncio.sleep(0.1)


async def _run_query(
    request: Request,
    opts: QueryOpts,
    fn: Callable[[psycopg.AsyncConnection], Awaitable[dict]],
    checkout_guard: Callable[[psycopg.AsyncConnection], Awaitable[bool]]
    | None = None,
) -> Any:
    """借一条池化连接并执行 fn(conn)，带独立的两段超时。

    - 等连接与执行查询的超时互不影响；
    - 排队时客户端断开：队列名额立即释放；
    - 查询超时 / 客户端断开 / SQL 报错：连接按“脏”归还，由连接池
      清理验证后再复用或更换；
    - checkout_guard：借出前的额外验证（订单接口用来确认会话上没有
      残留上一个客户的身份），不过关的连接绝不交付。
    """
    pool: AsyncPool = request.app.state.pool
    disconnect = asyncio.create_task(_watch_disconnect(request))
    conn = None
    query: asyncio.Task | None = None
    started = time.monotonic()
    try:
        # ---- 阶段 1：借连接（受 acquire_timeout 约束）
        acquire = asyncio.create_task(
            pool.acquire(opts.acquire_timeout, checkout_guard))
        done, _ = await asyncio.wait(
            {acquire, disconnect}, return_when=asyncio.FIRST_COMPLETED)
        if disconnect in done:
            if not acquire.done():
                acquire.cancel()
                with suppress(asyncio.CancelledError, AcquireTimeoutError,
                              PoolClosedError):
                    await acquire
                pool.counters["queue_cancelled"] += 1
            elif acquire.exception() is None:
                # 竞态：刚拿到连接但客户端已离开，干净归还
                await pool.release(acquire.result(), dirty=False)
                pool.counters["queue_cancelled"] += 1
            raise ClientGone()
        conn = acquire.result()  # 可能抛 AcquireTimeoutError -> 503

        # ---- 阶段 2：执行查询（受 query_timeout 约束）
        query = asyncio.create_task(fn(conn))
        done, _ = await asyncio.wait(
            {query, disconnect}, timeout=opts.query_timeout,
            return_when=asyncio.FIRST_COMPLETED)
        if disconnect in done:
            pool.counters["client_disconnects"] += 1
            await pool.release(conn, dirty=True, pending=query)
            conn = None
            raise ClientGone()
        if query not in done:
            pool.counters["query_timeouts"] += 1
            await pool.release(conn, dirty=True, pending=query)
            conn = None
            raise QueryTimeout(
                f"query did not finish within {opts.query_timeout}s")
        try:
            result = query.result()
        except psycopg.Error as exc:
            pool.counters["sql_errors"] += 1
            await pool.release(conn, dirty=True)
            conn = None
            status = 502 if isinstance(exc, psycopg.OperationalError) else 400
            raise SqlFailed(f"{type(exc).__name__}: {exc}", status) from exc
        await pool.release(conn, dirty=False)
        conn = None
        result["elapsed_seconds"] = round(time.monotonic() - started, 3)
        return result
    finally:
        disconnect.cancel()
        with suppress(asyncio.CancelledError):
            await disconnect
        if conn is not None:  # 意外退出（如服务关停）时按脏连接归还
            await pool.release(conn, dirty=True, pending=query)


# ---------------------------------------------------------------- 接口

@app.get("/", include_in_schema=False)
async def root():
    return RedirectResponse("/docs")


@app.post("/query/normal", summary="普通查询")
async def query_normal(request: Request, opts: NormalQuery | None = None):
    opts = opts or NormalQuery()

    async def run(conn):
        async with conn.cursor() as cur:
            await cur.execute(
                "SELECT id, name, price FROM items ORDER BY id LIMIT %s",
                (opts.limit,))
            rows = await cur.fetchall()
        return {"rows": [{"id": r[0], "name": r[1], "price": float(r[2])}
                         for r in rows]}

    return await _run_query(request, opts, run)


@app.post("/query/slow", summary="延时查询（pg_sleep）")
async def query_slow(request: Request, opts: SlowQuery | None = None):
    opts = opts or SlowQuery()

    async def run(conn):
        async with conn.cursor() as cur:
            await cur.execute("SELECT pg_sleep(%s)", (opts.delay_seconds,))
            await cur.fetchall()
        return {"slept_seconds": opts.delay_seconds}

    return await _run_query(request, opts, run)


@app.post("/query/error", summary="报错查询")
async def query_error(request: Request, opts: ErrorQuery | None = None):
    opts = opts or ErrorQuery()

    async def run(conn):
        async with conn.cursor() as cur:
            if opts.mode == "transaction":
                # 故意留下一个失败的事务，考验连接池的清理
                await cur.execute("BEGIN")
            await cur.execute("SELECT 1/0")
        return {}  # 不会到达

    return await _run_query(request, opts, run)


# ------------------------------------------------ 按客户查看订单（RLS 隔离）


async def _ensure_no_identity(
    conn: psycopg.AsyncConnection,
) -> bool:
    """借出前守卫：确认这条复用连接上没有残留任何客户身份，且 RLS 确实
    在强制生效。任何一项无法确认都返回 False，连接池会把该连接按脏连接
    清理/更换，绝不交付给订单查询。

    两层证明：
    1. 静态证明（主）：查系统目录确认 orders 已 ENABLE + FORCE RLS、
       当前角色非超级用户、无 BYPASSRLS、不是表属主、row_security=on。
       目录查询不会被业务表上的 DML/表锁阻塞，对这种角色而言，
       ENABLED+FORCED 的 RLS 必然由执行器强制过滤；
    2. 动态探针（辅）：无身份直查 orders 必须 0 行。带很短的 lock_timeout，
       仅当恰好有 DDL 级表锁导致探针被取消时，才回退采信静态证明；
       其他任何错误或查出非 0 行，一律拒绝。
    """
    if conn.info.transaction_status != TransactionStatus.IDLE:
        return False
    # 会话里不能残留 app.customer_id（正常路径用事务本地设置，事务结束
    # 自动清除；这里防止任何意外的会话级残留）。
    async with conn.cursor() as cur:
        await cur.execute(
            "SELECT current_setting(%s, true)", (_CUSTOMER_GUC,))
        leftover = (await cur.fetchone())[0]
        if leftover:
            logger.warning("connection carries leftover %s=%s; rejecting",
                           _CUSTOMER_GUC, leftover)
            return False
    try:
        probe_blocked = False
        visible = 0
        async with conn.transaction():
            async with conn.cursor() as cur:
                # ---- 静态证明：系统目录 + 当前角色属性
                await cur.execute(
                    "SELECT c.relrowsecurity, c.relforcerowsecurity, "
                    "       (c.relowner = current_user::regrole) AS is_owner "
                    "FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
                    "WHERE n.nspname = 'public' AND c.relname = 'orders'")
                row = await cur.fetchone()
                if row is None or not row[0] or not row[1] or row[2]:
                    logger.error(
                        "RLS catalog check failed (rls=%s force=%s owner=%s); "
                        "rejecting", None if row is None else row[0],
                        None if row is None else row[1],
                        None if row is None else row[2])
                    return False
                await cur.execute(
                    "SELECT rolsuper, rolbypassrls FROM pg_roles "
                    "WHERE rolname = current_user")
                rolsuper, rolbypass = await cur.fetchone()
                if rolsuper or rolbypass:
                    logger.error("role can bypass RLS; rejecting connection")
                    return False
                await cur.execute("SHOW row_security")
                if (await cur.fetchone())[0].lower() != "on":
                    logger.error("row_security is off; rejecting connection")
                    return False
                # ---- 动态探针：无身份必须只见 0 行
                await cur.execute("SET LOCAL lock_timeout = '500ms'")
                try:
                    await cur.execute("SELECT count(*) FROM orders")
                    visible = (await cur.fetchone())[0]
                except psycopg.errors.LockNotAvailable:
                    # lock_timeout(55P03)/query_canceled(57014)：被 DDL 级
                    # 表锁挡住，静态证明已通过，回退采信之。
                    probe_blocked = True
                    visible = 0
                    logger.warning(
                        "RLS probe blocked by lock; relying on static proof")
        if not probe_blocked and visible != 0:
            logger.error(
                "RLS not enforced: %d orders visible without identity; "
                "rejecting connection", visible)
            return False
    except psycopg.Error:
        logger.warning("RLS guard query failed; recycling connection",
                       exc_info=True)
        return False
    return conn.info.transaction_status == TransactionStatus.IDLE


class _UntrustedConnection(Exception):
    """连接进入订单事务前的身份检查失败：不能把订单交给这条连接。"""


@app.post("/orders",
          summary="按客户查看订单（HTTP Basic 身份 + PostgreSQL RLS 隔离）")
async def list_orders(
    request: Request,
    identity: Identity = Depends(require_identity),
    opts: OrderQuery | None = None,
):
    """返回当前认证客户自己的订单。

    授权完全由服务端凭证映射的客户号决定，请求体中的任何客户号字段都会
    被忽略；客户号仅在单个事务内通过 set_config(..., is_local => true)
    注入，RLS 策略在数据库内部过滤行，事务结束设置即随事务清除。
    """
    opts = opts or OrderQuery()

    async def run(conn: psycopg.AsyncConnection) -> dict:
        # 事务内最后一道应用层检查：BEGIN 之后、注入身份之前，GUC 必须
        # 为空。失败即中止事务并报错，连接按脏连接回收。
        async with conn.transaction():
            async with conn.cursor() as cur:
                await cur.execute(
                    "SELECT current_setting(%s, true)", (_CUSTOMER_GUC,))
                if (await cur.fetchone())[0]:
                    raise _UntrustedConnection(
                        "session already carries a customer identity")
                # 事务本地设置：仅本次事务有效，COMMIT/ROLLBACK 后自动清除，
                # 连接归还后不可能把身份带给下一个客户。
                await cur.execute(
                    "SELECT set_config(%s, %s, true)",
                    (_CUSTOMER_GUC, identity.customer_id))
                # 过滤发生在 PostgreSQL RLS 内部，应用不做行级过滤。
                await cur.execute(
                    "SELECT id, customer_id, item_name, amount, created_at "
                    "FROM orders ORDER BY id LIMIT %s",
                    (opts.limit,))
                rows = await cur.fetchall()
        return {
            "customer_id": identity.customer_id,
            "rows": [
                {"id": r[0], "customer_id": r[1], "item_name": r[2],
                 "amount": float(r[3]), "created_at": r[4].isoformat()}
                for r in rows
            ],
        }

    return await _run_query(
        request, opts, run, checkout_guard=_ensure_no_identity)


@app.exception_handler(_UntrustedConnection)
async def _on_untrusted(req: Request, exc: _UntrustedConnection):
    return JSONResponse(
        {"error": "untrusted_connection",
         "detail": "无法确认连接的隔离状态，已拒绝在该连接上执行订单查询"},
        status_code=502)


@app.get("/whoami", summary="查看当前请求认证出的身份（便于 /docs 演示）")
async def whoami(identity: Identity = Depends(require_identity)):
    return {"login": identity.login, "customer_id": identity.customer_id}


@app.get("/pool/stats", summary="连接池指标（在用数、等待数等）")
async def pool_stats(request: Request):
    return await request.app.state.pool.stats()


@app.post("/demo/burst", summary="演示：并发打满连接池，观察排队")
async def demo_burst(request: Request, opts: Burst | None = None):
    """后台并发发起 n 个慢查询，配合 GET /pool/stats 观察 waiting/in_use。"""
    opts = opts or Burst()
    pool: AsyncPool = request.app.state.pool
    for _ in range(opts.n):
        pool.spawn(_burst_one(pool, opts))
    return {"launched": opts.n,
            "hint": "马上反复查询 GET /pool/stats 观察 in_use / waiting"}


async def _burst_one(pool: AsyncPool, opts: Burst) -> None:
    try:
        conn = await pool.acquire(opts.acquire_timeout)
    except Exception:
        return
    try:
        async with conn.cursor() as cur:
            await cur.execute("SELECT pg_sleep(%s)", (opts.delay_seconds,))
            await cur.fetchall()
    except Exception:
        await pool.release(conn, dirty=True)
        return
    await pool.release(conn, dirty=False)
