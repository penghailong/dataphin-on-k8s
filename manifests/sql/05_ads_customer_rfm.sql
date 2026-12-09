-- DS 节点: ads_customer_rfm
-- 前置: dws_customer_1d
-- 目标: iceberg.ads.ads_customer_rfm
-- 幂等: DROP + CTAS，重跑不翻倍
-- 若 DS 的 SQL 节点不支持多语句，把 DROP 和 CREATE 拆成两个 SQL 节点

DROP TABLE IF EXISTS iceberg.ads.ads_customer_rfm;

CREATE TABLE iceberg.ads.ads_customer_rfm AS
WITH base AS (
  SELECT custkey, custname, mktsegment, nation,
         MAX(dt) AS last_order_date,
         SUM(order_cnt) AS frequency,
         SUM(net_amount) AS monetary
  FROM iceberg.dws.dws_customer_1d
  GROUP BY custkey, custname, mktsegment, nation
),
scored AS (
  SELECT *,
    NTILE(5) OVER (ORDER BY last_order_date DESC) AS r_score,
    NTILE(5) OVER (ORDER BY frequency DESC)       AS f_score,
    NTILE(5) OVER (ORDER BY monetary DESC)        AS m_score
  FROM base
)
SELECT custkey, custname, mktsegment, nation,
       last_order_date AS recency_date, frequency,
       ROUND(monetary,2) AS monetary,
       r_score, f_score, m_score,
       CASE WHEN r_score>=4 AND f_score>=4 AND m_score>=4 THEN 'CHAMPION'
            WHEN r_score>=3 AND m_score>=4 THEN 'LOYAL'
            WHEN r_score<=2 AND f_score<=2 THEN 'AT_RISK'
            ELSE 'NORMAL' END AS customer_tier
FROM scored;
