-- DS 节点: dwd_order_detail
-- 前置: ods_ready（SeaTunnel 5 张 ODS 表就绪）
-- 目标: iceberg.dwd.dwd_order_detail
-- 幂等: DROP + CTAS，重跑不翻倍
-- 若 DS 的 SQL 节点不支持多语句，把 DROP 和 CREATE 拆成两个 SQL 节点

DROP TABLE IF EXISTS iceberg.dwd.dwd_order_detail;

CREATE TABLE iceberg.dwd.dwd_order_detail
WITH (partitioning = ARRAY['month(dt)'])
AS
SELECT li.orderkey, li.linenumber, o.orderdate AS dt,
       o.orderstatus, o.orderpriority,
       li.partkey, p.partname, p.brand, p.type AS part_type,
       li.quantity, li.extendedprice, li.discount, li.tax,
       li.extendedprice * (1 - li.discount) AS net_amount,
       li.extendedprice * (1 - li.discount) * (1 + li.tax) AS charged_amount,
       li.returnflag, li.linestatus, li.shipdate,
       o.custkey, c.custname, c.mktsegment, c.acctbal,
       g.nation, g.region
FROM iceberg.ods.ods_order_items li
JOIN iceberg.ods.ods_orders o ON li.orderkey = o.id
JOIN iceberg.ods.ods_parts p ON li.partkey = p.partkey
JOIN iceberg.ods.ods_customers c ON o.custkey = c.custkey
JOIN iceberg.ods.ods_geography g ON c.nationkey = g.nationkey;
