# 只读查询 API（带守护的 PostgreSQL 连接池 + 客户订单行级隔离）

数据库值班场景：多个应用共用有限的 PostgreSQL 连接。客户端等慢 SQL 超时后，
查询可能仍占着会话；未清理的事务也可能影响下一个请求。本服务用
FastAPI + 自研异步连接池解决这些问题：

- 每个请求可**分别设置**“等待连接的超时”（`acquire_timeout`）和
  “执行查询的超时”（`query_timeout`）；
- 排队中的请求被取消后**立即释放队列名额**（排队不占用连接）；
- 查询超时、客户端断开、SQL 报错后，连接标记为“脏”，**在确认会话
  状态已清理之前绝不再借出**：先做服务端取消（`pg_cancel_backend` 等价的
  CancelRequest）、回滚遗留事务、复位客户身份设置、再用 `SELECT 1` 验证；
  无法确认的一律**关闭并更换新连接**；
- 连接数有硬上限：每条连接始终属于一个槽位，更换时先关旧再开新，
  取消与归还交错也不会越限；
- 会话级只读（`default_transaction_read_only=on`），本 API 只暴露
  固定的 SELECT 查询，不执行任意 SQL；
- **按客户查看订单（`POST /orders`）**：HTTP Basic 演示身份 + PostgreSQL
  行级安全（RLS），连接复用不会把上一客户的订单带给下一客户。

## 多客户订单隔离是怎么做到的

授权与过滤分两层，且**请求里的客户号不参与授权**：

1. **身份只来自服务端凭证**：`/orders` 要求 HTTP Basic 登录，客户号由
   服务端按登录名映射（`DEMO_IDENTITIES`，见 `docker-compose.yml`）。
   请求体里即使带 `customer_id` 也会被忽略。每次请求独立校验，服务端
   不保存登录会话，身份只对本次查询有效。
2. **过滤在数据库内部完成，不靠应用返回前过滤**：连接池统一使用受限
   账号 `ro_api`（非超级用户、无 `BYPASSRLS`、不拥有表、只有 SELECT）。
   `orders` 表 `ENABLE` + `FORCE ROW LEVEL SECURITY`，策略
   `orders_owner_only` 只放行 `current_setting('app.customer_id')` 等于
   该行 `customer_id` 的记录。
3. **身份随事务生灭**：应用在单个事务内用
   `set_config('app.customer_id', :id, is_local => true)` 注入客户号，
   事务一提交/回滚，设置立即随事务清除，连接归还后不可能残留。
4. **借出前再确认一次（守卫）**：订单请求借连接时，先确认会话没有残留
   身份、系统目录显示 RLS 处于 ENABLE+FORCE、当前角色无法绕过 RLS、
   且无身份直查 `orders` 为 0 行。任何一项无法确认，该连接按脏连接
   清理/更换，**绝不交付订单查询**；全部连接都不可信时返回 `503`。
5. **故障后复用安全**：查询超时、SQL 报错、客户端断开都走脏连接清理；
   清理流程额外 `RESET app.customer_id` 并读回验证（会话级 `SET` 不会
   被 `ROLLBACK` 清除，必须显式复位）。

### 内置两组演示身份

| 登录名 | 密码 | 映射客户号 | 可见订单 |
| --- | --- | --- | --- |
| `demo-a` | `pass-a` | `cust-a` | 3 条 a 客户订单 |
| `demo-b` | `pass-b` | `cust-b` | 2 条 b 客户订单 |

## 快速开始

```bash
docker compose up --build
```

- API 文档（Swagger UI）：http://localhost:8000/docs
  （点右上角 **Authorize**，输入 `demo-a`/`pass-a` 或 `demo-b`/`pass-b`）
- 连接池指标：http://localhost:8000/pool/stats
- PostgreSQL：`localhost:5432`，引导超级用户 `app`/`app`，库 `demo`；
  连接池实际使用受限账号 `ro_api`/`ro_api`

连接池大小用环境变量 `POOL_SIZE` 控制（默认 4，见 `docker-compose.yml`）。
演示身份用 `DEMO_IDENTITIES` 配置，格式 `登录名:密码:客户号,...`。

## 接口

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| POST | `/orders` | **按客户查看订单**：需 HTTP Basic；客户号由凭证映射，RLS 在库内过滤 |
| GET | `/whoami` | 返回当前请求认证出的登录名与客户号（需 HTTP Basic） |
| POST | `/query/normal` | 普通查询（`SELECT ... FROM items LIMIT n`），匿名可用 |
| POST | `/query/slow` | 延时查询（`SELECT pg_sleep(n)`），模拟慢 SQL，匿名可用 |
| POST | `/query/error` | 报错查询：`autocommit` 单语句报错；`transaction` 在 `BEGIN` 后报错，故意留下失败事务 |
| GET | `/pool/stats` | 连接池指标：`in_use`（在用数）、`waiting`（等待数）、`idle`、`cleaning`、`opened_connections` 及各类计数器（含 `checkout_guard_rejected`） |
| POST | `/demo/burst` | 后台并发发起 n 个慢查询，便于在 `/pool/stats` 观察排队 |

查询类接口的请求体都支持 `acquire_timeout` / `query_timeout`（秒，`null` 表示不限）。

响应码约定：`200` 成功；`401` 缺少/错误的订单身份；`503` 等连接超时
（含没有任何连接能通过隔离确认）；`504` 查询执行超时；
`400` SQL 错误；`502` 连接级故障或连接隔离状态不可信；`499` 客户端中途断开。

## 在 /docs 里演示

0. **按客户查订单**：先点右上角 **Authorize**，用 `demo-a`/`pass-a`
   登录后 `POST /orders`，只返回 3 条 `cust-a` 的订单；换成
   `demo-b`/`pass-b` 再试，只返回 2 条 `cust-b` 的订单。请求体里加
   `"customer_id": "cust-b"` 对 `demo-a` 无效；不带身份直接调用返回
   `401`。`GET /whoami` 可查看当前身份映射出的客户号。
1. **排队**：先 `POST /demo/burst`（默认 8 个 3 秒慢查询，池只有 4 条
   连接），立刻反复 `GET /pool/stats`，可看到 `in_use=4, waiting=4`。
2. **等连接超时**：池被 burst 占满时，`POST /query/slow` 设
   `acquire_timeout=1`，约 1 秒后返回 `503`。
3. **查询超时**：`POST /query/slow` 设 `delay_seconds=10, query_timeout=1`，
   约 1 秒后返回 `504`；`/pool/stats` 里 `cleaning` 短暂为 1（服务端
   取消 + 验证会话），随后恢复，`counters.recycled` 或 `replaced` 加一。
4. **SQL 报错**：`POST /query/error`，`mode=transaction` 会留下失败
   事务；连接池回滚并验证后才复用（`counters.recycled` 加一）。
5. **客户端取消**：用 `curl` 发一个慢查询后按 `Ctrl-C` 中断，
   `/pool/stats` 的 `waiting`/`in_use` 会立刻回落，
   `counters.queue_cancelled` 或 `client_disconnects` 加一。
6. **故障后复用不串客户**：先制造若干查询超时 / SQL 报错 / 断开，
   再用两个身份交错调用 `POST /orders`，每个请求都只能看到自己的订单；
   服务端 `pg_stat_activity` 里 `ro_api` 会话的 `app.customer_id`
   始终为空（身份只活在事务内）。

## 自测

```bash
pip install -r tests/requirements.txt
# 可选：提供 psql 连接串后，会额外做服务端核对
# （连接数不超过上限、无残留活跃查询、无失败事务/残留身份）
export PSQL="postgresql://app:app@127.0.0.1:5432/demo"
python tests/selftest.py
```

覆盖：普通查询、排队与并发上限、等连接超时、排队取消释放名额、
查询超时后的连接清理/更换、两类 SQL 报错后的复用、客户端断开、
取消与归还交错的压力测试（全程校验
`idle + in_use + cleaning == size` 且 `opened_connections <= size`），
以及订单隔离三组用例：身份校验（无身份/错密码 401、凭证映射）、
40 次两客户交错查询逐请求校验、把全部连接弄脏后的 24 次订单交错复用
与服务端残留核对。

## 关键设计

- **槽位模型**：池大小固定，每条连接处于 `idle / in_use / cleaning`
  三态之一；更换连接时先关闭旧连接再创建新连接，因此打开的连接数
  永远不会超过上限。
- **排队不持名额**：`acquire()` 的等待者只挂在条件变量上，被取消
  （如客户端断开）时从队列移除即可，不会泄漏连接。
- **脏连接不出借**：归还时若连接可能仍在执行查询（超时/断开）或
  刚发生 SQL 错误，则转入后台清理：先发服务端取消并等待查询任务
  收尾，再回滚遗留事务、`RESET` 客户身份 GUC 并读回确认，最后
  `SELECT 1` 验证会话空闲；任何一步失败即关闭并新建连接顶替。
  清理期间该槽位不可借出。
- **借出前把关**：借出时先做本地状态检查；空闲超过
  `checkout_verify_after` 秒（默认 10）的连接额外做一次 `SELECT 1`
  活性验证，防止数据库重启后把已死的空闲连接借给请求。
- **订单连接的隔离守卫**：`acquire()` 支持调用方传入 `checkout_guard`，
  订单接口用它在借出前确认“无残留身份 + RLS 强制生效 + 无身份 0 行”；
  守卫不过关的连接按脏连接处理，所有候选都不过关则 `503`，
  从机制上保证无法确认隔离状态的连接不会被用于订单查询。
- **RLS 是最终防线**：即使应用层出现 bug 把错误客户号传进事务，
  受限账号 `ro_api` 也无权绕过策略；无身份会话在数据库层就只能得到
  0 行，应用从不做“先取全量再过滤”。

## 已知限制

- HTTP Basic 与演示密码仅用于本地演示，密码以明文形式内置在
  `docker-compose.yml`；生产环境应换成正式身份提供方（OIDC 等），
  并将凭证移出 compose、改用密钥管理。
- RLS 策略只覆盖 `orders` 表的 `SELECT`；本服务也只暴露订单读接口，
  若未来增加写接口或新表，需要同步补充策略与权限。
- 连接关闭失败（如对端无响应且超时）时，客户端按已关闭记账，服务端
  可能短暂残留连接，依赖 PostgreSQL 的 TCP keepalive 最终回收；
  `/pool/stats` 的 `opened_connections` 是客户端视角。
- 排队唤醒不保证严格 FIFO（`asyncio.Condition` 语义），极端情况下
  可能有请求等待偏久，但都会在自己的 `acquire_timeout` 内得到确定结果。
- 单进程单事件循环；多副本部署时每个进程各有自己的连接池，
  总连接数 = 副本数 × `POOL_SIZE`，需要值班员按此规划。
- 活性验证只在“借出时”进行；验证通过与实际执行之间的极短窗口内
  连接仍可能失效（此时该请求报错、连接被更换，属正常兜底路径）。
