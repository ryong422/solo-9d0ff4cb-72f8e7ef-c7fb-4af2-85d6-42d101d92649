-- ---------------------------------------------------------------------------
-- 演示库初始化（幂等：容器首次初始化时执行一次）
--
-- 多客户订单隔离的设计：
--   * 业务表由非超级用户 schema_owner 拥有；应用连接池使用独立的受限
--     角色 ro_api，该角色只有表级 SELECT，没有 BYPASSRLS，也不拥有表；
--   * orders 开启 RLS 并 FORCE ROW LEVEL SECURITY：连非超级用户属主也受
--     策略约束，应用账号没有任何绕过路径；
--   * 策略只放行 current_setting('app.customer_id', true) 等于该行
--     customer_id 的记录；该设置由应用在“单个事务内”以
--     set_config(..., is_local := true) 写入，事务结束即随事务自动清除，
--     连接归还/复用后设置不可能残留；
--   * 未设置客户身份（NULL）时策略 USING 为 false，查询返回 0 行，
--     即“无身份不得访问任何订单”，且过滤发生在 PostgreSQL 内部，
--     而不是应用拿到结果后再过滤。
-- ---------------------------------------------------------------------------

-- 角色设计（纵深防御，任何一环单独失效都不会泄露其他客户的订单）：
--   * app：数据库引导角色（docker postgres 镜像的 POSTGRES_USER，超级用户），
--     只负责执行本初始化脚本，应用连接池不使用它；
--   * schema_owner：非超级用户，业务表的属主。orders 对其 FORCE RLS，
--     因此即使属主会话也绕不过策略；
--   * ro_api：应用连接池实际使用的账号，非超级用户、无 BYPASSRLS、
--     不拥有任何表，只有业务表的 SELECT 权限。
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'schema_owner') THEN
        CREATE ROLE schema_owner LOGIN PASSWORD 'schema_owner' NOSUPERUSER
            NOCREATEDB NOCREATEROLE NOBYPASSRLS;
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'ro_api') THEN
        CREATE ROLE ro_api LOGIN PASSWORD 'ro_api' NOSUPERUSER NOCREATEDB
            NOCREATEROLE NOBYPASSRLS;
    END IF;
END
$$;

-- 原有演示表 --------------------------------------------------------------
CREATE TABLE IF NOT EXISTS items (
    id    serial PRIMARY KEY,
    name  text NOT NULL,
    price numeric(10, 2) NOT NULL
);

INSERT INTO items (name, price)
SELECT 'item-' || g, round((random() * 100)::numeric, 2)
FROM generate_series(1, 20) AS g
WHERE NOT EXISTS (SELECT 1 FROM items);

-- 客户与订单 --------------------------------------------------------------
CREATE TABLE IF NOT EXISTS customers (
    id   text PRIMARY KEY,
    name text NOT NULL
);

CREATE TABLE IF NOT EXISTS orders (
    id          serial PRIMARY KEY,
    customer_id text NOT NULL REFERENCES customers(id),
    item_name   text NOT NULL,
    amount      numeric(10, 2) NOT NULL,
    created_at  timestamptz NOT NULL DEFAULT now()
);

-- 两组演示身份（docker-compose 里的 HTTP Basic 登录账号与其绑定）。
INSERT INTO customers (id, name) VALUES
    ('cust-a', '客户 A（演示身份 demo-a）'),
    ('cust-b', '客户 B（演示身份 demo-b）')
ON CONFLICT (id) DO NOTHING;

-- 每个客户各自的订单，刻意做成互不重叠，便于核对隔离性。
INSERT INTO orders (customer_id, item_name, amount)
SELECT v.customer_id, v.item_name, v.amount
FROM (VALUES
    ('cust-a', 'a-订单-1', 10.00),
    ('cust-a', 'a-订单-2', 20.50),
    ('cust-a', 'a-订单-3', 30.25),
    ('cust-b', 'b-订单-1', 99.00),
    ('cust-b', 'b-订单-2', 88.75)
) AS v(customer_id, item_name, amount)
WHERE NOT EXISTS (SELECT 1 FROM orders);

-- 表属主改为非超级用户 schema_owner：连接池账号 ro_api 不拥有表，
-- 属主本身也被下面的 FORCE ROW LEVEL SECURITY 约束。
ALTER TABLE items OWNER TO schema_owner;
ALTER TABLE customers OWNER TO schema_owner;
ALTER TABLE orders OWNER TO schema_owner;
ALTER SEQUENCE items_id_seq OWNER TO schema_owner;
ALTER SEQUENCE orders_id_seq OWNER TO schema_owner;

-- 行级安全 ----------------------------------------------------------------
ALTER TABLE orders ENABLE ROW LEVEL SECURITY;
-- 连非超级用户属主 schema_owner 也强制走策略，杜绝“属主绕过 RLS”的退路；
-- 超级用户（app）虽仍能绕过 RLS，但应用永远不会用 app 连接。
ALTER TABLE orders FORCE ROW LEVEL SECURITY;

DROP POLICY IF EXISTS orders_owner_only ON orders;
CREATE POLICY orders_owner_only ON orders
    -- 未用 set_config 设置 app.customer_id 的会话：current_setting(..., true)
    -- 返回 NULL，比较结果为 NULL（不是 true），策略不匹配 -> 一行都看不到。
    FOR SELECT
    USING (customer_id = NULLIF(current_setting('app.customer_id', true), ''));

-- 权限 --------------------------------------------------------------------
-- 受限查询账号：只读、只能 SELECT 业务表，碰不到权限/角色相关目录。
GRANT CONNECT ON DATABASE demo TO ro_api;
GRANT USAGE ON SCHEMA public TO ro_api;
GRANT SELECT ON items, customers, orders TO ro_api;
GRANT USAGE ON ALL SEQUENCES IN SCHEMA public TO ro_api;
