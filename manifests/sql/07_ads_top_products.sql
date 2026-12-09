-- DS 节点: ads_top_products
-- 前置: dws_brand_1m
-- 目标: iceberg.ads.ads_top_products
-- 幂等: DROP + CTAS，重跑不翻倍
-- 若 DS 的 SQL 节点不支持多语句，把 DROP 和 CREATE 拆成两个 SQL 节点

DROP TABLE IF EXISTS iceberg.ads.ads_top_products;

CREATE TABLE iceberg.ads.ads_top_products AS
WITH ranked AS (
  SELECT mon, brand, net_amount, item_cnt, buyers,
         DENSE_RANK() OVER (PARTITION BY mon ORDER BY net_amount DESC) AS rk
  FROM iceberg.dws.dws_brand_1m
)
SELECT mon, brand, ROUND(net_amount,2) AS revenue, item_cnt, buyers, rk
FROM ranked WHERE rk <= 5;
