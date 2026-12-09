-- DS 节点名：ods_orders
-- 前置节点：开始节点（5 个 ODS 节点并行）
-- 数据源：trino-iceberg（postgresql.ecommerce.src_orders = platform 库的 ecommerce schema）
-- 幂等：DROP TABLE IF EXISTS + CTAS（重跑不翻倍）
-- 说明：纯 SQL 入湖方案，替代 SeaTunnel Shell 节点；字段与原 SeaTunnel ODS 表一致
DROP TABLE IF EXISTS iceberg.ods.ods_orders;
CREATE TABLE iceberg.ods.ods_orders AS
SELECT id, custkey, orderstatus, totalprice, orderdate,
       orderpriority, clerk, shippriority
FROM postgresql.ecommerce.src_orders;
