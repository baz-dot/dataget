# CLAUDE.md
必须先跟我确认需求之后再执行

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## 项目概述

这是一个广告数据采集、存储和播报系统,主要服务于短剧出海业务的广告投放监控。广告投放数据来自 QuickBI dbt 数据服务(与看板 [AB] Marketer Performance 同源同口径,菜单 MKT New Dashboard Test > Marketer Performance),存储到 BigQuery,并通过飞书机器人进行日报和实时播报。素材侧另有 XMP/DataEye 爬虫(独立业务线)。

**铁律: 播报数字必须与看板 https://bi.aliyun.com/product/vigloo.htm?menuId=eaf02d95-131d-4ccc-8b72-496021131956 一致。**

## 核心架构

### 三层架构

1. **数据采集层**
   - `quickbi/dbt_fetcher.py` - **广告数据采集器(主力)**: dbt 数据服务切片拉取 + Agg 校验 + country 归一化
     - 明细 API `90ef9abd2a8a` 单次上限 1 万行,一天 6-9 万行,按 投手→+渠道→+剧目 降级切片
     - 过滤值必须用底层原始值(渠道 `meta` 小写,显示值是 `Meta`)
     - 聚合 API `0ae7df4fa8a3` 校验 spend 差异 <0.5% 才落库
     - 明细/聚合/维度清单读看板所在的新表 `[AB] Adgroup Ad Dataset`,该数据集有 **30 分钟查询缓存**:
       同样的参数 30 分钟内重查拿到的是第一次的结果。整点采集间隔 60 分钟不受影响;手动重跑、排查对数时要留意,
       见 `docs/DBT_API_INTEGRATION.md` 5.7
     - overview API `bde60da44aa2` 拉大盘 total_revenue + batched_time(上游停更检测),仍读旧表 `[DBT] Overview Dataset`
   - `quickbi/test_quickbi.py` - [旧] 旧口径采集器,已停用,留档
   - `scraper.py` / `dataeye_scraper.py` / `xmp/xmp_scheduler.py` - 素材爬虫(独立业务线)

2. **数据存储层** (BigQuery)
   - `bigquery_storage.py` - BigQuery 数据上传和查询模块
   - 数据集: `quickbi_data`, `xmp_data`, `adx_data`
   - 核心表: `dbt_campaigns`, `dbt_overview`, `hourly_snapshots`
   - 留档表(只读): `quickbi_campaigns`, `quickbi_overview` (旧口径,2026-08 迁移下线)

3. **数据消费层** (Lark Bot)
   - `lark/lark_bot.py` - 飞书机器人播报模块
   - `lark/gemini_advisor.py` - Gemini AI 策略分析
   - `lark/chatgpt_advisor.py` - ChatGPT AI 洞察分析

### 调度系统

- `scheduler.py` - 主调度器 (BrainScheduler),整合规则引擎和消息推送
  - **dbt/QuickBI 链路的调度时刻、数据日期、显示时间一律用 KST**(KST = 北京时间 + 1 小时,日切 = KST 00:00,用 `kst_now()`)
  - 调度时刻集中写在 `scheduler.py` 顶部的 KST 时刻表里,注册时换算成进程本地时间;**不要改进程时区**(XMP 素材线共用同一服务,是北京口径)
  - 日报: 每日 KST 10:00 (T-1 = KST 昨天)
  - 实时播报: 每日 KST 10:10-23:10 每小时 (KST 当天,用 HH:00 采集、HH:03 落库的批次)
  - 收官播报: 每日 KST 00:10 (播 KST 昨日,用 00:00 班采集的批次;最多等该批次 10 分钟)
  - 实时播报静默时段: KST 01:00-09:59
  - 周报: 每周一 KST 10:30
  - drama 映射同步 (周一 02:30) 属素材线,仍为北京时间
  - XMP 统计同步: **已暂停** (`XMP_STATS_SYNC_ENABLED = False`,2026-11-01)。它写 `quickbi_data`,而周报和 XMP 报表读 `xmp_data`,
    产出没有下游在用;手动跑用 `--mode xmp-stats`。恢复时经 `_run_in_background` 走独立线程:
    调度是单线程的,长任务不能跑在调度线程上,否则后面的播报全部发不出去

### 规则引擎

- `rule_engine.py` - 广告投放规则引擎(**ROAS 一律 mmp_roas 口径** = mmp_total_revenue/spend,对应看板 MMP ROAS 列)
  - 止损预警: Spend > $300 且 mmp_roas < 30%
  - 扩量机会: Spend > $300 且 mmp_roas > 50%
  - 素材刷新建议: CTR 下降超过 20%

## 常用命令

### 环境设置

```bash
# 安装依赖
pip install -r requirements.txt

# 安装 Playwright 浏览器 (用于 XMP/DataEye 爬虫)
playwright install chromium

# 配置环境变量
cp .env.example .env  # 然后编辑 .env 文件
```

### 本地开发

```bash
# 运行本地调度器 (日报 + 实时播报 + 收官 + 周报, 全套定时任务)
python scheduler.py --mode schedule

# 单次实时播报 (最新 batch, 真实发送到飞书)
python scheduler.py --mode realtime --latest

# 单次日报 / 周报 (真实发送)
python scheduler.py --mode daily
python scheduler.py --mode weekly

# 测试日报播报
python lark/test_daily_report.py

# 测试实时播报
python lark/test_realtime_report.py

# 测试 ChatGPT 分析
python lark/test_chatgpt_advisor.py
```

### 数据采集

```bash
# 广告数据采集 (dbt 数据服务, 主力链路)
python quickbi/dbt_fetcher.py            # 拉取 KST 今天并落库
python quickbi/dbt_fetcher.py 20260807   # 拉取指定日期
FETCH_YESTERDAY=true python quickbi/dbt_fetcher.py  # KST 昨天 (日报 T-1)

# 运行 XMP 素材采集
python scraper.py

# 运行 DataEye 素材采集
python dataeye_scraper.py
```

### 数据查询和验证

```bash
# 检查 BigQuery 数据
python check_spend.py              # 检查消耗数据
python check_realtime_data.py      # 检查实时数据
python check_batch_data.py         # 检查批次数据
python check_yesterday_comparison.py  # 检查昨日对比数据
```

### Cloud Run 部署

```bash
# 部署 QuickBI 数据采集器
./deploy_quickbi.sh

# 部署 DataEye 海外版采集器
./deploy_adx.sh

# 部署 DataEye 国内版采集器
./deploy_adx_cn.sh

# 部署实时播报调度器
./deploy_scheduler.sh

# 配置 Cloud Scheduler 定时任务
./setup_scheduler.sh
```

## 关键数据流

### 日报数据流 (Daily Report)

1. **数据查询**: `BigQueryUploader.query_daily_report_data(date=T-1)` (T-1 = KST 昨天)
   - 从 `dbt_campaigns` 表查询 T-1 日最新 batch 数据
   - 按投手、剧集、国家维度聚合 (ROAS = mmp_roas)
   - 计算放量剧目 (Spend > $1000, ROAS > 45%)
   - 计算机会市场 (非主投国家, Spend > $100, ROAS > 50%)
   - 大盘 platform_total_revenue 来自 `dbt_overview` 表

2. **AI 分析**:
   - Gemini AI: 生成策略建议 (`_generate_strategy_insights()`)
   - ChatGPT: 生成核心洞察 (`chatgpt_advisor.analyze_daily_data()`)

3. **飞书播报**: `LarkBot.send_daily_report()`
   - 大盘综述 (总消耗、ROAS、环比)
   - 策略建议 (放量剧目、机会市场)
   - AI 洞察
   - 投手表现排行
   - 数据明细表格

### 实时播报数据流 (Realtime Report)

1. **数据查询**: `BigQueryUploader.query_realtime_report_data()` (日期 = KST 当天)
   - 从 `dbt_campaigns` 表查询当日最新 batch 数据
   - 按投手维度聚合，获取 Top 3 主力计划
   - 筛选止损预警 (Spend > $300, mmp_roas < 30%)
   - 筛选扩量机会 (Spend > $300, mmp_roas > 50%)
   - 计算国家边际 ROAS

2. **环比数据**: `BigQueryUploader.get_previous_batch_data()`
   - 查询上一个 batch_id 的数据
   - 计算消耗增量、ROAS 变化、投手增量

3. **数据校验** (在 `scheduler.py` 中):
   - 消耗为 0 → 跳过播报
   - 本小时 batch 未就绪 → 等待重试 (最长 10 分钟)
   - 上游 dbt 停更检测: `dbt_overview.batched_time` (ETL 批次戳) 长时间不更新 → 告警

4. **AI 分析**:
   - ChatGPT: 生成操作建议 (`chatgpt_advisor.analyze_realtime_data()`)
   - Gemini AI: 生成整体态势分析 (`_generate_realtime_insights()`)

5. **飞书播报**: `LarkBot.send_realtime_report()`
   - 数据延迟警告 (如有)
   - 实时战报 (总耗、MMP ROAS、新增消耗)
   - 谁在花钱 (投手消耗增量、主力计划)
   - 操作建议 (GPT 分析、节奏评估)
   - 整体态势 (AI 止损/扩量建议)

## 重要技术细节

### BigQuery 数据结构

**quickbi_campaigns 表** (核心表):
- `batch_id`: 批次ID (格式: YYYYMMDD_HHMMSS, **KST 时间**),用于区分不同时间点的数据
- `kst_date`: 统计日期 (KST 口径,日切 = KST 00:00)
- `campaign_id/name`, `campaign_status`: 广告系列标识与状态 (Active/Stopped)
- `optimizer`: 投手名称
- `drama_id/name`: 剧集标识
- `channel`: 渠道 (显示值 Meta/google/tiktok/snapchat/organic/other)
- `country_code`: 国家 ISO-2 码 (采集时经 `config/country_mapping.py` 归一化); `country_raw` 保留原始英文全名
- `spend/impression/clicks`: 投放量
- `new_users_mkt`: 买量新增 (不含自然量)
- `d24h_payers/d24h_revenue/d24h_ad_revenue`: 24 小时窗口口径
- `mmp_total_revenue/mmp_sub_revenue/mmp_ad_revenue/mmp_renewal_revenue/mmp_renewals/mmp_sub_purchase`: MMP 归因口径

**核心口径公式** (与看板计算字段逐字一致):
- `mmp_roas` = mmp_total_revenue / spend  ← **播报和预警的主 ROAS**
- `d24h_roas` = d24h_revenue / spend
- `CPI` = spend / new_users_mkt

**关键查询逻辑**:
- 日报: 查询 T-1 (KST 昨天) 最新 batch_id 的数据
- 实时播报: 查询 KST 当日最新 batch_id 的数据
- 收官播报 (KST 00:10): 查询 KST 昨日最新 batch。该批次由 KST 00:00 班采集写入(这一班拉 KST 昨天),
  内容是上游 KST 23:3x 产出的批次,覆盖到约 23:00,完整度约 96%;次日 T-1 定稿采集补齐,日报才是定稿
- 采集日期规则 (`quickbi/dbt_fetcher.py`): KST 00 点这一班拉 KST 昨天,其余整点拉 KST 今天
- 环比: 比较当前 batch_id 和上一个 batch_id
- 所有"今天/昨天"计算必须用 `kst_now()`, 禁止 `datetime.now()`

### 飞书机器人消息格式

`LarkBot` 支持多种消息类型:
- `send_text()` - 纯文本消息
- `send_rich_text()` - 富文本消息 (支持加粗、颜色、@人)
- `send_interactive_card()` - 交互式卡片 (按钮、表格)
- `send_daily_report()` - 日报专用格式
- `send_realtime_report()` - 实时播报专用格式

**@人功能**: 需要在 `OPTIMIZER_USER_MAP` 中配置投手名称到飞书 open_id 的映射

### 爬虫技术栈

**Playwright 自动化**:
- `scraper.py` 和 `dataeye_scraper.py` 使用 Playwright 进行浏览器自动化
- 支持无头模式 (`headless=True`)
- 自动处理登录、等待、截图、调试

**重试机制**:
- `utils/retry.py` 提供统一的重试装饰器
- BigQuery 操作使用 `@retry_with_backoff` 装饰器
- 配置: 最多重试 3 次，指数退避

### AI 分析集成

**Gemini AI** (`lark/gemini_advisor.py`):
- 用于日报和实时播报的策略建议
- 分析数据趋势，生成放量/止损建议
- 需要配置 `GEMINI_API_KEY`

**ChatGPT** (`lark/chatgpt_advisor.py`):
- 用于深度数据洞察和操作建议
- 分析投手表现、剧集效果、市场机会
- 需要配置 `OPENAI_API_KEY`

## 环境变量配置

必需的环境变量 (在 `.env` 文件中配置):

```bash
# GCP 配置
BQ_PROJECT_ID=fleet-blend-469520-n7
BQ_DATASET_ID=quickbi_data

# 飞书配置
LARK_WEBHOOK_URL=https://open.feishu.cn/open-apis/bot/v2/hook/xxx
LARK_SECRET=xxx

# 阿里云 AccessKey (QuickBI OpenAPI, RAM 账号需 AliyunQuickBIFullAccess + QuickBI 组织成员)
ALIYUN_ACCESS_KEY_ID=xxx
ALIYUN_ACCESS_KEY_SECRET=xxx

# dbt 数据服务 api_id (有默认值, 一般无需配置)
# DBT_DETAIL_API_ID=90ef9abd2a8a
# DBT_AGG_API_ID=0ae7df4fa8a3
# DBT_DIMCOUNT_API_ID=b2a7f74c668a
# DBT_OVERVIEW_API_ID=bde60da44aa2

# XMP 配置
XMP_USERNAME=xxx
XMP_PASSWORD=xxx

# DataEye 配置
DATAEYE_USERNAME=xxx
DATAEYE_PASSWORD=xxx
DATAEYE_VERSION=both  # both/overseas/china

# AI 分析 (可选)
GEMINI_API_KEY=xxx
OPENAI_API_KEY=xxx

# 日报 BI 链接
DAILY_REPORT_BI_LINK=https://bi.aliyun.com/xxx
```

## 关键业务指标

所有阈值均为 **mmp_roas** 口径 (2026-08 迁移时经 7 天分布验证沿用, 日均触发量: 止损 ~9 条 / 扩量 ~11 条)。

### ROAS 阈值
- **绿色 (S级)**: mmp_roas ≥ 40%
- **黄色 (效率下滑)**: 30% ≤ mmp_roas < 40%
- **红色 (需关注)**: mmp_roas < 30%

### 预警规则
- **止损预警**: Spend > $300 且 mmp_roas < 30%
- **扩量机会**: Spend > $300 且 mmp_roas > 50%
- **放量剧目**: Spend > $1000 且 mmp_roas > 45%
- **机会市场**: 非主投国家, Spend > $100, mmp_roas > 50%

## 项目文档

详细的架构和数据流文档请参考:
- [docs/DATA_ARCHITECTURE.md](docs/DATA_ARCHITECTURE.md) - 完整的数据架构文档
- [DEPLOY_CLOUD_RUN.md](DEPLOY_CLOUD_RUN.md) - Cloud Run 部署指南
- [lark/lark_bot_setup.md](lark/lark_bot_setup.md) - 飞书机器人配置指南

