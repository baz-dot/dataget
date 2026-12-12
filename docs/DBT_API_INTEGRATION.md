# dbt 数据服务对接文档

> 广告投放数据(短剧出海)取数接口对接指南。数据与看板 **[AB] Marketer Performance**(菜单 MKT New Dashboard Test > Marketer Performance)同源同口径。
> 参考实现: [quickbi/dbt_fetcher.py](../quickbi/dbt_fetcher.py) (生产采集器,含全部逻辑)
> 维护: 数据采集组 | 更新: 2026-12-12

---

## 1. 概述

数据来自阿里云 QuickBI **数据服务 API**(Key data 空间),底层数据集:

| 数据集 | 用途 |
|---|---|
| `[AB] Adgroup Ad Dataset` (`vigloo_dm.v_ab_campaign_ad_dataset`) | campaign 明细(投放 + 归因),看板读的就是这张表 |
| `[DBT] Overview Dataset` (vigloo_dm) | 大盘收入(含自然量老用户)。新表侧暂无对应的数据服务 API,仍读旧表 |

2026-12-09 前后看板从 `[DBT] Adgroup Ad Dataset`(`vigloo_dm.v_campaign_ad_dataset`)换到了 `[AB]` 新表,
旧表的归因字段(MMP 收入、买量新增)从 12-08 起不再可信,消耗两边一致。明细/聚合/维度清单三个接口已随看板换到新表。

**铁律: 取到的数字必须与看板一致。** 看板地址: https://bi.aliyun.com/product/vigloo.htm?menuId=eaf02d95-131d-4ccc-8b72-496021131956

---

## 2. 前置条件

1. **阿里云 RAM 子账号 AccessKey**(AccessKey ID + Secret)
2. RAM 授权 `AliyunQuickBIFullAccess`,且账号需加入 QuickBI **组织成员** 并有 Key data 空间权限
3. Python SDK:

```bash
pip install alibabacloud-quickbi-public20220101 alibabacloud-tea-openapi alibabacloud-tea-util
```

Endpoint 固定: `quickbi-public.cn-hangzhou.aliyuncs.com`

---

## 3. API 清单

共 4 个数据服务 API,均接受相同的日期参数:

| api_id | API 名称 | 用途 | 单次上限 |
|---|---|---|---|
| `90ef9abd2a8a` | Get_Campaign_Data_ab_ax_mkt | **明细**: 逐 campaign×国家 行级数据 | **1 万行(会静默截断)** |
| `0ae7df4fa8a3` | Get_Campaign_Agg_ab_ax_mkt | **聚合**: 全天 total_spend + row_count,用作校验基准 | 1 行 |
| `b2a7f74c668a` | Get_Campaign_DimCount_ab_ax_mkt | **维度清单**: 当天出现的 optimizer×channel×drama_id 组合,用于切片规划 | 数百行 |
| `bde60da44aa2` | Get_overview_data_dbt | **大盘**: total_revenue(SUM)+spend(SUM)+batched_time(读旧表) | 1~数行 |

前三个读 `[AB] Adgroup Ad Dataset`,带 30 分钟查询缓存(见 5.7)。它们在旧表上的同名接口
(`4f9f9ced4bf1` / `dbe6d5561d89` / `43f9a682c64c`,名字里是 `_dbt_`)参数和返回字段完全一致,已不再使用。
新表另有一个批次时间接口 `314510aca04f`(Get_Campaign_BatchedTime_ab_ax_mkt,按渠道返回 `batched_time`),目前没有接入。

### 请求参数(conditions,JSON 字符串)

| 参数 | 必填 | 格式 | 说明 |
|---|---|---|---|
| `kst_date_from` | 是 | `YYYYMMDD` | 开始日期(KST) |
| `kst_date_to` | 是 | `YYYYMMDD` | 结束日期(KST) |
| `optimizer` | 否 | 字符串 | 投手过滤(明细 API 切片用) |
| `channel` | 否 | 字符串 | 渠道过滤,**必须用小写原始值**(见 5.2) |
| `drama_id` | 否 | 字符串 | 剧目过滤 |

### 调用示例

```python
import json
from alibabacloud_quickbi_public20220101.client import Client
from alibabacloud_quickbi_public20220101 import models
from alibabacloud_tea_openapi.models import Config
from alibabacloud_tea_util.models import RuntimeOptions

client = Client(Config(
    access_key_id='<ALIYUN_ACCESS_KEY_ID>',
    access_key_secret='<ALIYUN_ACCESS_KEY_SECRET>',
    endpoint='quickbi-public.cn-hangzhou.aliyuncs.com',
))
runtime = RuntimeOptions(read_timeout=180000, connect_timeout=30000)

request = models.QueryDataServiceRequest(
    api_id='90ef9abd2a8a',
    conditions=json.dumps({
        'kst_date_from': '20260808',
        'kst_date_to': '20260808',
        'optimizer': 'felix',        # 可选切片条件
    }),
)
response = client.query_data_service_with_options(request, runtime)
rows = response.body.result.values or []   # List[Dict]
```

---

## 4. 明细 API 字段字典

### 维度字段

| 字段 | 说明 | 注意 |
|---|---|---|
| `kst_date` | 统计日期(KST 口径) | 返回 `YYYYMMDD`,建议落库转 `YYYY-MM-DD` |
| `optimizer` | 投手 | 自然量/未映射行为空 |
| `channel` | 渠道 | 显示值 `Meta/google/tiktok/snapchat/organic/other` |
| `country_code` | 国家 | **英文全名与 ISO 码混杂**(`Japan`/`United States`/`TW`/`UNKN`),必须归一化,见 5.3 |
| `campaign_id` / `campaign_name` | 广告系列 | |
| `campaign_status` | 状态 | `Active` / `Stopped` |
| `drama_id` / `drama_name` | 剧集 | |
| `account_id` | 广告账户 | |

### 指标字段(均为可累加原始值)

| 字段 | 说明 |
|---|---|
| `spend` | 消耗($) |
| `impression` | 曝光(单数,不是 impressions) |
| `clicks` | 点击 |
| `new_users_mkt` | 买量新增(不含自然量) |
| `d24h_payers` | 24h 窗口付费人数 |
| `d24h_revenue` | 24h 窗口总收入 |
| `d24h_ad_revenue` | 24h 窗口广告收入 |
| `mmp_total_revenue` | MMP 归因总收入 ← **主口径** |
| `mmp_sub_revenue` | MMP 订阅收入 |
| `mmp_ad_revenue` | MMP 广告收入 |
| `mmp_renewal_revenue` / `mmp_renewals` | MMP 续订收入 / 续订数 |
| `mmp_sub_purchase` | MMP 订阅购买数 |

> 明细 API 同时会返回 CPI/d24h_roas 等**比率字段,不要使用**——聚合后必须按下方公式重算,直接对比率求和/平均是错的。

### Overview API 字段

| 字段 | 说明 |
|---|---|
| `total_revenue` | 大盘总收入(含自然量+老用户,口径大于 campaign 明细之和) |
| `spend` | 大盘消耗(与明细 Agg 交叉对账差异 ~0.02%) |
| `batched_time` | 上游 dbt ETL 批次戳,`YYYYMMDD HH:MM:SS`(KST)。长时间不前进 = 上游停更,可做新鲜度监控 |

---

## 5. 关键规则(踩过的坑)

### 5.1 明细 API 1 万行静默截断 → 必须切片

单次返回 ≥ **9990 行**即视为可能被截断(实际上限 1 万,不报错、直接丢数据)。一天全量约 10 万+ 底层行,必须切片拉取:

```
按 optimizer 逐个拉
  └─ 某投手 ≥9990 行 → 追加 channel 条件细分
        └─ 仍 ≥9990 行 → 再追加 drama_id 细分
无投手行(自然量)按 channel 拉,不够再按 drama_id 细分
```

**按 drama_id 细分时,空剧目必须单独作为一个切片**(过滤值传 `''`,实测只返回剧目为空的行)。
上游会有计划没关联剧目(计划名里写着 dramaid,但 `drama_id` 为空),DimCount 里对应一行 `drama_id=''`。
2026-11 之前代码跳过了空值,数据量涨到需要按剧目细分后,这部分消耗被丢掉,
校验差异从 11-10 起一路爬升,11-13 越过 0.5% 红线,整点采集连续拒绝落库。

投手之间**并发拉取**(默认 4 线程,`DBT_FETCH_WORKERS` 可调),投手内部的降级细分保持串行。每个线程各建一个 SDK Client,不共用。一天约 140~220 次 API 调用,串行时耗时 5~8 分钟且随跨境网络延迟波动,曾多次撞到 Cloud Run 10 分钟任务超时;并发后控制在 2~3 分钟内。不建议超过 8 线程,阿里云侧会返回更多 503。

### 5.2 过滤值必须用底层原始值

数据集显示值和底层存储值不一致:显示 `Meta`,过滤条件必须传小写 **`meta`**,传 `Meta` 会静默返回 0 行。切片前先用 DimCount API 拿当天真实维度值,渠道统一 `.lower()` 后再当过滤条件。

### 5.3 country_code 必须归一化

返回值是英文全名与 ISO-2 码的混合(`Japan`、`United States`、`TW`、`UNKN`)。参考 [config/country_mapping.py](../config/country_mapping.py)(242 项全名→ISO2 映射):全名→转码,2 字码→原样,未知→`UNKN`。建议同时保留原始值(`country_raw`)便于排查。

### 5.4 拉完必须做完整性校验

用 Agg API 的 `total_spend` 作基准,切片拉取的 spend 求和与之对比,**相对差异 > 0.5% 拒绝落库**。生产实测正常差异 0.000%~0.2%。

### 5.5 重试策略

对 `503` / `ServiceUnavailable` / `timeout` / `Datasource.Sql.ExecuteFailed` / `Connection reset` / `Connection aborted` / `RemoteDisconnected` 做指数退避重试(10s / 30s / 60s,最多 3 次)。

后三类是跨境链路(GCP 首尔 → 阿里云杭州)不稳时的典型症状,SDK 把它们包装成 `UnretryableException` 直接抛出,必须在 SDK 外层按错误信息识别后重试。所有调用都是只读查询,重试不会产生重复数据。Cloud Run 任务超时设为 15 分钟(`--max-retries 2`,最坏 45 分钟,不会和下一个整点任务重叠)。

### 5.6 数据新鲜度与成熟度

- 上游 dbt 约 **每小时一批**(看 `batched_time`)
- MMP 归因收入**日切后仍持续回传**:当天数据次日仍会上涨 ~0.4%,spend 也有小幅修正。要出 T-1 定稿报表,建议在使用前(而非日切后立刻)重拉一次
- 全零行(所有指标为 0)可过滤不存,约省 2/3 存储,不影响任何聚合

### 5.7 `[AB]` 数据集有 30 分钟查询缓存

读 `[AB] Adgroup Ad Dataset` 的三个接口(明细、聚合、维度清单)都带查询缓存:

- 缓存按 **接口 + 参数原文** 存。第一次查询时写入,之后 30 分钟内同样的参数直接返回这份结果,期间表更新了也不会失效
- 新表每小时更新一批,实测在 :16 前后,比旧表晚约 3 分钟(近 30 天旧表 99% 的批次落在 :12~:25)
- 缓存是数据集侧的设置,OpenAPI 查不到配置项,数据团队不调整

**整点采集不受影响**: 同一组参数相邻两次查询至少隔 60 分钟(整点每小时一次;T-1 两班隔 100 分钟;
日切班查昨天,上一次查这一天是 23:00 班),上一次留下的缓存早已过期,每次都是现查。

**手动跑和排查时要注意**:

- 同一天的数据 30 分钟内重跑,拿到的是上一次的结果,不是最新的
- 一次采集如果跨在表更新前后(聚合在更新前查、明细在更新后拉),校验会失败;此后 30 分钟内重跑(包括 Cloud Run 的自动重试)
  读的还是这批缓存,结果一样。等 30 分钟再跑,手动跑尽量避开每小时 :10~:25
- 排查时要拿没缓存的结果: 把 `kst_date_to` 往后延到还没有数据的未来日期(查今天时写成 `今天 ~ 今天+7`),
  参数原文变了就不会命中。延伸出去的日期必须确实没有数据,否则那几天会被一起算进去。
  日期换格式、加接口没定义的参数都会报 400,不能用
- 如果缓存时长被调到 1 小时以上,整点采集会读到上一批数据而校验照常通过,症状是播报比看板慢一个批次

**看板页面也有同一种缓存**,和接口各存各的:

- 页面上已经查过的视图(最常见的是默认视图),表更新后刷新页面、点"查询"都还是上一批;
  同一时刻换一个筛选条件就是一次新查询,拿到的是新一批
- 页面缓存的精确时长没测出来,实测不超过 30 分钟
- 播报发出时(HH:10)页面和播报是同一批。每小时表更新后的半小时内,页面默认视图可能还停在上一批,
  这段时间页面、接口、不同筛选条件看到的数字可以不是同一批;对数要避开,或先改一下筛选让页面重新查询(见第 8 节)

---

## 6. 时区口径(重要)

**所有日期参数与 `kst_date` 均为 KST(UTC+9)口径,日切点 = KST 00:00(北京时间 23:00)。**

```python
from datetime import datetime, timedelta
kst_now = datetime.utcnow() + timedelta(hours=9)   # "今天"一律这样算
today   = kst_now.strftime('%Y%m%d')
```

禁止用机器本地时间(北京 UTC+8)算"今天/昨天",否则每天 23:00~24:00 之间会差一天。

### 6.1 调度与显示也统一用 KST

采集和播报的调度时刻、日志、卡片标题、告警时间一律按 KST 表达,只有一套时钟:

| KST 时刻 | 动作 |
|---|---|
| 每小时 HH:00 | 采集(Cloud Scheduler `0 * * * *`) |
| 每小时 HH:10 (10:10~23:10) | 实时播报,用 HH:03 前后落库的批次 |
| 00:00 | 采集 **KST 昨天**(日切班,见 6.2) |
| 00:10 | 收官播报,用 00:03 前后落库的批次 |
| 08:00 / 09:40 | T-1 定稿采集 |
| 10:00 | 日报 |

采集由 Cloud Scheduler(`asia-northeast3`)触发,时区均为 `Asia/Seoul`。这三个任务不在 CI 管理范围内,改动要直接用 `gcloud scheduler jobs update http`:

| 任务 | cron (KST) | 触发的 Cloud Run job |
|---|---|---|
| `quickbi-data-scraper-scheduler` | `0 * * * *` | `quickbi-data-scraper`(拉 KST 今天,00 点班拉昨天) |
| `quickbi-data-scraper-daily-scheduler` | `0 8 * * *` | `quickbi-data-scraper-daily`(`FETCH_YESTERDAY=true`) |
| `quickbi-data-scraper-daily-morning-scheduler` | `40 9 * * *` | 同上 |

三个时间不要混:**采集时刻**(批次号)、**上游产出时刻**(`batched_time`,卡片上显示为"数据截至")、
**数据覆盖范围**(上游批次产出时刻往前约半小时到一小时)。

### 6.2 日切班 (KST 00:00) 拉昨天

KST 00:00 这一班如果按"KST 今天"去拉,拿到的是刚开始的新一天,必然 0 行空跑,
而刚结束的那一天就停在 23:00 班的批次上。因此入口规则是: **KST 00 点这一班拉 KST 昨天,其余整点拉 KST 今天**。

上游每小时在 :12~:25 产出一批(新表在 :16 前后,见 5.7),日切班拿到的是 KST 23:1x 那批,
消耗约为当天定稿的 95%(近 30 天多数在 94%~97%;日消耗很低时波动大,最低到过 80%)。
剩下的部分要等上游 KST 00:1x 及之后的批次,由次日 T-1 定稿采集补齐。
不要把日切班挪到 :10~:25 去等 00:1x 那一批: 采集跨在表更新前后会被完整性校验拦下,
而且查询缓存会让 30 分钟内的重试拿到同一份结果(见 5.7)。

---

## 7. 指标计算公式(与看板计算字段逐字一致)

聚合到任意维度(投手/剧目/国家/全量)后,先对原始指标 SUM,再套公式:

| 指标 | 公式 | 看板对应列 |
|---|---|---|
| **MMP ROAS**(主口径) | `SUM(mmp_total_revenue) / SUM(spend)` | MMP ROAS |
| D24h ROAS | `SUM(d24h_revenue) / SUM(spend)` | D24h ROAS |
| CPI | `SUM(spend) / SUM(new_users_mkt)` | CPI |
| CTR | `SUM(clicks) / SUM(impression)` | CTR |
| CVR | `SUM(new_users_mkt) / SUM(clicks)` | CVR |
| CPM | `SUM(spend) / SUM(impression) × 1000` | CPM |
| 付费率 | `SUM(d24h_payers) / SUM(new_users_mkt)` | New Users_MKT Pay Rate |
| 大盘收入 | overview API `total_revenue`(不要用明细求和代替) | 大盘 Revenue |

除法一律做零保护(`SAFE_DIVIDE` 或判空)。

**业务阈值参考**(mmp_roas 口径):止损预警 Spend>$300 且 <30%;扩量机会 Spend>$300 且 >50%;评级 绿≥40% / 黄 30-40% / 红<30%。

---

## 8. 对接验收方法

1. 选一个已完结日期(T-2 以前,数据已成熟),拉全天明细
2. 按 optimizer 聚合,套第 7 节公式算 Spend / MMP ROAS
3. 与看板同日期 Cross table 逐投手比对:**spend 应精确到个位一致,ROAS 精确到小数点后两位一致**
4. 对不上时先查:是否漏切片(对比 Agg 基准)、是否取了旧批次、看板是否命中查询缓存(改一下日期筛选强制刷新)

---

## 附: 环境变量约定(本项目)

```bash
ALIYUN_ACCESS_KEY_ID=xxx
ALIYUN_ACCESS_KEY_SECRET=xxx
# api_id 有默认值,一般无需配置
# DBT_DETAIL_API_ID=90ef9abd2a8a
# DBT_AGG_API_ID=0ae7df4fa8a3
# DBT_DIMCOUNT_API_ID=b2a7f74c668a
# DBT_OVERVIEW_API_ID=bde60da44aa2
```
