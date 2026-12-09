-- DS 节点: ads_customer_monthly
-- 前置: dws_customer_1d
-- 目标: iceberg.ads.ads_customer_monthly
-- 幂等: DROP + CTAS，重跑不翻倍
-- 若 DS 的 SQL 节点不支持多语句，把 DROP 和 CREATE 拆成两个 SQL 节点

DROP TABLE IF EXISTS iceberg.ads.ads_customer_monthly;

CREATE TABLE iceberg.ads.ads_customer_monthly AS
WITH cm AS (
  SELECT custkey, custname, mktsegment, date_trunc('month', dt) AS mon,
         SUM(net_amount) AS revenue, SUM(order_cnt) AS order_cnt
  FROM iceberg.dws.dws_customer_1d
  GROUP BY custkey, custname, mktsegment, date_trunc('month', dt)
),
ranked AS (
  SELECT *, DENSE_RANK() OVER (PARTITION BY mon ORDER BY revenue DESC) AS rk
  FROM cm
)
SELECT mon, custkey, custname, mktsegment,
       ROUND(revenue,2) AS revenue, order_cnt, rk
FROM ranked WHERE rk <= 10;
