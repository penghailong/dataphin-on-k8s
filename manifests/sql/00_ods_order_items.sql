-- DS 节点名：ods_order_items
-- 前置节点：开始节点（5 个 ODS 节点并行）
-- 数据源：trino-iceberg（postgresql.ecommerce.src_order_items = platform 库的 ecommerce schema）
-- 幂等：DROP TABLE IF EXISTS + CTAS（重跑不翻倍）
-- 注意：quantity 在 PG 源是 integer，原 SeaTunnel ODS 表是 bigint，这里显式 CAST 保持结构一致
DROP TABLE IF EXISTS iceberg.ods.ods_order_items;
CREATE TABLE iceberg.ods.ods_order_items AS
SELECT orderkey, partkey, suppkey, linenumber,
       CAST(quantity AS bigint) AS quantity,
       extendedprice, discount, tax, returnflag, linestatus,
       shipdate, commitdate, receiptdate
FROM postgresql.ecommerce.src_order_items;
