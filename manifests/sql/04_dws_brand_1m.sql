-- DS 节点: dws_brand_1m
-- 前置: dwd_order_detail
-- 目标: iceberg.dws.dws_brand_1m
-- 幂等: DROP + CTAS，重跑不翻倍
-- 若 DS 的 SQL 节点不支持多语句，把 DROP 和 CREATE 拆成两个 SQL 节点

DROP TABLE IF EXISTS iceberg.dws.dws_brand_1m;

CREATE TABLE iceberg.dws.dws_brand_1m AS
SELECT brand, date_trunc('month', dt) AS mon,
       COUNT(*) AS item_cnt,
       SUM(quantity) AS total_qty,
       ROUND(SUM(net_amount),2) AS net_amount,
       COUNT(DISTINCT custkey) AS buyers
FROM iceberg.dwd.dwd_order_detail
GROUP BY brand, date_trunc('month', dt);
