-- DS 节点: ads_region_sales
-- 前置: dwd_order_detail
-- 目标: iceberg.ads.ads_region_sales
-- 幂等: DROP + CTAS，重跑不翻倍
-- 若 DS 的 SQL 节点不支持多语句，把 DROP 和 CREATE 拆成两个 SQL 节点

DROP TABLE IF EXISTS iceberg.ads.ads_region_sales;

CREATE TABLE iceberg.ads.ads_region_sales AS
WITH monthly AS (
  SELECT region, date_trunc('month', dt) AS mon,
         SUM(net_amount) AS revenue,
         COUNT(DISTINCT orderkey) AS order_cnt,
         COUNT(DISTINCT custkey) AS buyers
  FROM iceberg.dwd.dwd_order_detail
  GROUP BY region, date_trunc('month', dt)
),
delta AS (
  SELECT *, LAG(revenue) OVER (PARTITION BY region ORDER BY mon) AS prev_rev
  FROM monthly
)
SELECT region, mon,
       ROUND(revenue,2) AS revenue, order_cnt, buyers,
       ROUND(100.0*(revenue-prev_rev)/NULLIF(prev_rev,0),2) AS mom_pct
FROM delta;
