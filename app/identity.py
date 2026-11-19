"""演示身份与 HTTP Basic 认证。

关键安全边界：
- 请求里出现的任何“客户号”字段都不参与授权，客户身份只由
  服务端保存的登录凭证（环境变量 DEMO_IDENTITIES）映射得到；
- 登录态不落盘、不缓存：每次请求独立校验 Authorization 头，
  身份只对本次查询有效；
- 凭证格式（docker-compose 内置两组演示身份）：
      DEMO_IDENTITIES="demo-a:pass-a:cust-a,demo-b:pass-b:cust-b"
"""

from __future__ import annotations

import base64
import hmac
import logging
import os
from dataclasses import dataclass

from fastapi import Header, HTTPException

logger = logging.getLogger("auth")


@dataclass(frozen=True)
class Identity:
    login: str       # HTTP Basic 用户名
    customer_id: str  # 服务端映射出的客户号（RLS 策略使用的值）


def _load_identities(raw: str) -> dict[str, tuple[str, Identity]]:
    """解析 'login:password:customer_id,...' 为 login -> (password, Identity)。"""
    identities: dict[str, tuple[str, Identity]] = {}
    for chunk in raw.split(","):
        chunk = chunk.strip()
        if not chunk:
            continue
        parts = chunk.split(":")
        if len(parts) != 3 or not all(parts):
            logger.warning("ignore malformed DEMO_IDENTITIES entry: %r", chunk)
            continue
        login, password, customer_id = parts
        identities[login] = (password, Identity(login=login,
                                                customer_id=customer_id))
    if not identities:
        raise RuntimeError("DEMO_IDENTITIES contains no usable identity")
    return identities


IDENTITIES = _load_identities(
    os.environ.get(
        "DEMO_IDENTITIES", "demo-a:pass-a:cust-a,demo-b:pass-b:cust-b"))

_WWW_AUTH = 'Basic realm="orders", charset="UTF-8"'


def _unauthorized() -> HTTPException:
    return HTTPException(
        status_code=401,
        detail="需要有效的演示身份（HTTP Basic），客户号不接受请求传入",
        headers={"WWW-Authenticate": _WWW_AUTH},
    )


async def require_identity(
    authorization: str | None = Header(default=None),
) -> Identity:
    """FastAPI 依赖：校验 Authorization: Basic，返回本次请求的身份。

    每次请求独立校验，服务端不保留任何登录会话。
    """
    if not authorization or not authorization.lower().startswith("basic "):
        raise _unauthorized()
    token = authorization.split(" ", 1)[1].strip()
    try:
        decoded = base64.b64decode(token, validate=True).decode("utf-8")
    except Exception:
        raise _unauthorized() from None
    if ":" not in decoded:
        raise _unauthorized()
    login, password = decoded.split(":", 1)
    record = IDENTITIES.get(login)
    # 常量时间比较；未知登录名与密码错误走同一条 401 路径。
    if record is None or not hmac.compare_digest(record[0], password):
        raise _unauthorized()
    return record[1]
