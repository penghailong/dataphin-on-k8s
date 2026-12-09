# DolphinScheduler 工作流配置步骤（SeaTunnel 入湖 + 四层跑数）

> 环境：DS 3.2.1 standalone，`http://192.168.40.180:31345/dolphinscheduler/ui`，账号 `admin / dolphinscheduler123`
> 实测日期：2026-12-08。所有步骤均在本集群验证通过。
> 目标：在 DS 上建一个工作流，串起 **5 个 ODS 入湖 SQL 节点 + 8 个跑数 SQL 节点**（13 个节点全 SQL，走 Trino 数据源），替代手工触发 8 条 K8S CronJob。
> **当前采用纯 SQL 入湖**：ODS 用 Trino 跨 catalog `postgresql.ecommerce.src_* → iceberg.ods.*` 的 CTAS，不再用 Shell 调 K8S API；原 SeaTunnel Shell 方案保留为备选（§3.1b）。

---

## 〇、关键前提（已就绪，无需你操作）

这三样已在集群里配好并实测通过，配置工作流时直接依赖：

1. **RBAC**：`dolphinscheduler` ns 的 default SA 有 `seatunnel` ns 下 Job 的 get/list/create/delete 权限（`ds-job-runner` Role + RoleBinding）。
2. **Job manifest**：5 个 SeaTunnel 任务的完整 Job JSON 已由 CronJob 派生，内嵌在每个 Shell 脚本里。
3. **Trino JDBC 驱动**：DS 镜像自带 `trino-jdbc-402.jar` + `dolphinscheduler-datasource-trino-3.2.1.jar`，SQL 数据源开箱可用。

> 原理说明：DS 容器内**没有 kubectl**，所以 SeaTunnel 入湖走 Shell 节点用 `curl` 调 K8S API 创建 Job、轮询到完成；SQL 节点走 DS 的 Trino 数据源直连 Trino。

---

## 一、登录、建项目与初始化 Worker 环境

1. 浏览器打开 `http://192.168.40.180:31345/dolphinscheduler/ui`
   - 注意：必须用节点 IP，`127.0.0.1` 不通（NodePort 绑物理网卡）。
2. 用 `admin / dolphinscheduler123` 登录。
3. 左侧菜单 **项目管理 → 创建项目**，填：
   - 项目名称：`ecommerce-dw`
   - 描述：电商数仓四层调度
   - 确定。
4. **初始化 Worker 环境**（节点设置里"环境名称"下拉显示"无数据"时必须先做）：
   - 左侧菜单 **安全中心 → 环境管理 → 创建环境**。
   - 环境名称：`default`（或自定义，如 `ds-default`）。
   - 环境描述：`DS default worker 运行环境`。
   - Worker 分组：**选 `default`**，必须与节点设置里的 Worker 分组一致。
   - 环境配置：保持默认即可，等价于 `dolphinscheduler_env.sh`，内含 PATH、JAVA_HOME 等。
   - 点 **确定** 保存。
   - 回到节点设置，"环境名称"下拉即可选择刚创建的环境。

> **环境是什么**：不是 Docker 镜像/K8S 环境，而是 DS Worker 执行 Shell 任务前加载的一组环境变量（等价于 `source dolphinscheduler_env.sh`）。本方案的 Shell 脚本用 curl + SA token，不依赖特殊环境变量，所以环境名称不是必填、可以留空；但建议创建 `default` 环境并绑定 `default` Worker 分组，后续节点统一复用。若以后新增 Worker 分组，需要给新分组单独创建对应环境。

---

## 二、配 Trino 数据源（给 SQL 节点用）

1. 左侧菜单 **数据源管理 → 创建数据源**，选择 **Trino**。
2. 填写：
   - 数据源名称：`trino-iceberg`
   - JDBC URL：`jdbc:trino://trino.trino.svc.cluster.local:8080/iceberg`
   - 用户名：`runner`（密码留空，本集群 Trino 无认证）
   - 驱动类：`io.trino.jdbc.TrinoDriver`（DS 自带，版本 402）
3. 点 **测试连接**，显示成功即可（实测 DS Pod → Trino 8080 连通）。
4. 保存。

> 表名写法：数据源 URL 已带 catalog `iceberg`，SQL 里写两段式 `dwd.dwd_order_detail` 或三段式 `iceberg.dwd.dwd_order_detail` 都能跑；**不能只写表名**（8 张表跨 dwd/dws/ads 三个 schema，会报 `Schema must be specified`）。本方案统一用三段式，兼容性最好。

---

## 三、创建工作流与节点

左侧 **项目管理 → ecommerce-dw → 工作流 → 创建工作流**，进入 DAG 画布。按下面顺序拖节点、连线。

> **【必设】所有 13 个 SQL 节点的「SQL 类型」都要选「非查询 / NON_QUERY」。**
> 每个 SQL 文件都含 `DROP TABLE IF EXISTS` 和 `CREATE TABLE AS`，是 DDL 而非 SELECT。若选默认的「查询 / QUERY」，DS 会调用 `PreparedStatement.executeQuery()`，Trino JDBC 直接报：
> `Prepared SQL statement is not a query: DROP TABLE IF EXISTS ...`
> 选「非查询」后，DS 会用 `executeUpdate()` 依次执行文件里的多条语句，DROP 和 CREATE 都能跑通。

### 3.1 五个 ODS 入湖节点（SQL 类型，当前采用）

> **当前方案：纯 SQL 入湖**，5 个 ODS 节点全部走 Trino 数据源，不再用 Shell 调 K8S API。SeaTunnel Shell 方案见 §3.1b 备选。

这 5 个节点**并行**，都从"开始"节点引出，无相互依赖。对每个节点：

1. 拖 **SQL** 节点，节点名按下表填，数据源选 `trino-iceberg`，**SQL 类型必须选「非查询 / NON_QUERY」**（不能选默认的「查询 / QUERY」）。
2. 粘贴对应文件的**全部内容**：

| 节点名 | 粘贴文件 | 行数 |
|---|---|---|
| ods_orders | `sql/00_ods_orders.sql` | 361,406 |
| ods_order_items | `sql/00_ods_order_items.sql` | 1,445,046 |
| ods_customers | `sql/00_ods_customers.sql` | 150,000 |
| ods_parts | `sql/00_ods_parts.sql` | 200,000 |
| ods_geography | `sql/00_ods_geography.sql` | 25 |

3. SQL 逻辑：从 `postgresql.ecommerce.src_*` 跨 catalog 读 PG，CTAS 写入 `iceberg.ods.*`，幂等用 `DROP TABLE IF EXISTS` + CTAS，重跑不翻倍。
4. 保存节点。

> **实测（2026-12-08）**：geography 25 行、order_items 1,445,046 行跨 catalog CTAS 均通过；13 个字段类型与原 SeaTunnel ODS 表逐一比对全部一致。唯一坑：`quantity` 在 PG 源是 `integer`，原 ODS 表是 `bigint`，SQL 里已显式 `CAST(quantity AS bigint)` 对齐，不要删掉这个 CAST。
>
> 数据源写法：Trino 数据源 URL 带 `iceberg` catalog，但源表在 `postgresql` catalog，所以 SQL 里源表用三段式 `postgresql.ecommerce.src_*`，目标表用 `iceberg.ods.*`，**两段都不要省**。

### 3.1b 备选：SeaTunnel Shell 入湖（当前不用，保留备查）

> 若以后要切回标准 SeaTunnel 路线（采集/加工分离），用下面 5 个 Shell 节点替代 §3.1。需要 RBAC（`ds-job-runner`，见 §〇）。

- Shell 节点名 `st_orders` / `st_items` / `st_customers` / `st_parts` / `st_geography`，分别贴 `ds-scripts/ds-shell-st-*.sh` 全文。
- 脚本用 curl 调 K8S API 创建 Job（`generateName` 自动命名）→ 每 5 秒轮询 → `succeeded=1` 成功 / `failed>0` 失败 / 20 分钟超时。
- 每个脚本内嵌的 JSON manifest 已锁死各自的表，**不要混用**。
- 实测 `ds-shell-st-geography.sh` 在 DS Pod 内跑通，Job 1/1 完成，ODS geography 保持 25 行（幂等正常）。

### 3.2 一个"入湖完成"汇合节点（可选，Shell 类型）

为了让下游 DWD 等**全部 5 张 ODS 就绪**后再启动，加一个空节点做汇合：

1. 拖 **Shell** 节点，命名 `ods_ready`。
2. 脚本填：`echo "all ODS loaded"`
3. 把 5 个 ODS 节点**全部连线**到 `ods_ready`。

### 3.3 DWD 层（SQL 类型）

1. 拖 **SQL** 节点，命名 `dwd_order_detail`，数据源选 `trino-iceberg`。
2. 粘贴 `sql/01_dwd_order_detail.sql` 全文。
3. 连线：`ods_ready → dwd_order_detail`。

### 3.4 DWS 层（3 个 SQL 节点，并行）

| 节点名 | 粘贴文件 | 依赖 |
|---|---|---|
| dws_customer_1d | `sql/02_dws_customer_1d.sql` | dwd_order_detail |
| dws_region_1d | `sql/03_dws_region_1d.sql` | dwd_order_detail |
| dws_brand_1m | `sql/04_dws_brand_1m.sql` | dwd_order_detail |

三个节点都从 `dwd_order_detail` 引出，互相并行。

### 3.5 ADS 层（4 个 SQL 节点）

| 节点名 | 粘贴文件 | 依赖 |
|---|---|---|
| ads_customer_rfm | `sql/05_ads_customer_rfm.sql` | dws_customer_1d |
| ads_region_sales | `sql/06_ads_region_sales.sql` | dwd_order_detail |
| ads_top_products | `sql/07_ads_top_products.sql` | dws_brand_1m |
| ads_customer_monthly | `sql/08_ads_customer_monthly.sql` | dws_customer_1d |

> 注意 `ads_region_sales` 依赖 dwd_order_detail（不是 dws），因为它直接读 DWD 明细做区域月度汇总。

### 3.6 完整 DAG 连线图

```
开始 → ods_orders      ─┐
       ods_order_items  ─┤
       ods_customers    ─┼→ ods_ready → dwd_order_detail ─┬→ dws_customer_1d ─┬→ ads_customer_rfm
       ods_parts        ─┤                    │             │                   └→ ads_customer_monthly
       ods_geography    ─┘                    │             ├→ dws_region_1d
                                               │             │
                                               │             └→ dws_brand_1m → ads_top_products
                                               └→ ads_region_sales
```

> 纯 SQL 方案下 5 个 `ods_*` 都是 SQL 节点（数据源 `trino-iceberg`）；`ods_ready` 汇合节点仍用 Shell 空脚本 `echo "all ODS loaded"`，也可以省略、直接把 5 个 ODS 节点连到 `dwd_order_detail`。

---

## 四、保存、上线、运行

1. 画布右上角 **保存**，工作流名填 `ecommerce-dw-flow`，**工作流方向**选 `左右`。
2. 保存后在工作流列表找到它，点 **上线**（DS 新建工作流默认是下线状态，不上线无法运行）。
3. 点 **运行**，观察实例：
   - 左侧 **工作流实例** 看整体状态（运行中/成功/失败）。
   - 点实例名进 **DAG 图**，看每个节点颜色（绿=成功，红=失败，蓝=运行中）。
   - 节点失败时右键 → **查看日志**，Shell 节点看 curl 输出，SQL 节点看 Trino 报错。

---

## 五、验证结果

跑完后用 Trino 核对行数（与设计文档 §9.1 一致）：

```sql
SELECT 'ods_orders' t, count(*) FROM iceberg.ods.ods_orders
UNION ALL SELECT 'dwd_detail', count(*) FROM iceberg.dwd.dwd_order_detail
UNION ALL SELECT 'dws_cust1d', count(*) FROM iceberg.dws.dws_customer_1d
UNION ALL SELECT 'ads_rfm', count(*) FROM iceberg.ads.ads_customer_rfm;
```

期望：`361406 / 1445046 / 360220 / 95100`。

---

## 六、常见问题

| 现象 | 原因 | 处理 |
|---|---|---|
| ODS SQL 报 `Table does not exist: postgresql.ecommerce.src_*` | Trino 查不到 PG catalog 或库名写错 | 确认 Trino 有 `postgresql` catalog，源表在 `platform` 库的 `ecommerce` schema；SQL 里写三段式 `postgresql.ecommerce.src_*` |
| ODS SQL 报 `quantity` 类型/精度问题 | CAST 被删或改动 | 保留 `CAST(quantity AS bigint) AS quantity`，与原 ODS 表 bigint 对齐 |
| SQL 节点报 `ClassNotFoundException: io.trino.jdbc.TrinoDriver` | 数据源驱动类选错 | 数据源类型选 **Trino**（不是 Presto），驱动类自动带出 |
| SQL 节点报 `Schema must be specified` | 只写了表名 | 改成三段式 `iceberg.dwd.dwd_order_detail` |
| 工作流保存后运行按钮灰的 | 工作流未上线 | 先点 **上线** 再运行 |
| 重建 DS Pod 后工作流丢失 | standalone 用 H2 内存库 | 配置完在工作流列表点 **导出** 备份 JSON |
| （备选 Shell 路线）报 `curl: (60) SSL certificate problem` / `Forbidden` | 没带 `--cacert` 或 RBAC 没生效 | 确认 `ds-job-runner` Role/RoleBinding 在 seatunnel ns，`can-i` 返回 yes |

---

## 七、配套文件清单

| 文件 | 用途 |
|---|---|
| `sql/00_ods_*.sql` | **5 个 ODS 入湖 SQL（当前采用）**，一表一文件，`DROP+CTAS` 幂等 |
| `sql/01..08_*.sql` | 8 个跑数 SQL 节点内容（一表一文件） |
| `ds-rbac.yaml` | DS SA 调 K8S API 的最小权限（仅备选 Shell 路线需要，已应用到集群） |
| `ds-scripts/ds-shell-st-*.sh` | 备选：5 个 SeaTunnel 入湖 Shell 节点脚本（含完整 Job manifest） |
| `jobs/dw-jobs.yaml` | K8S CronJob 版本（不用 DS 时的替代方案） |
| `gen_ds_shell_scripts.py` | 备选 Shell 路线的脚本生成器（任务配置变更后重跑） |
