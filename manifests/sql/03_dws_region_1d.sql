-- DS 节点: dws_region_1d
-- 前置: dwd_order_detail
-- 目标: iceberg.dws.dws_region_1d
-- 幂等: DROP + CTAS，重跑不翻倍
-- 若 DS 的 SQL 节点不支持多语句，把 DROP 和 CREATE 拆成两个 SQL 节点

DROP TABLE IF EXISTS iceberg.dws.dws_region_1d;

CREATE TABLE iceberg.dws.dws_region_1d AS
SELECT region, nation, dt,
       COUNT(DISTINCT orderkey) AS order_cnt,
       COUNT(*) AS item_cnt,
       SUM(quantity) AS total_qty,
       ROUND(SUM(net_amount),2) AS net_amount,
       COUNT(DISTINCT custkey) AS active_customers
FROM iceberg.dwd.dwd_order_detail
GROUP BY region, nation, dt;
