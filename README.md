# 网站用户行为全链路转化指标体系与异常监控

基于 Retail Rocket 电商行为数据，使用 PySpark 和 PySpark SQL 构建离线数仓及用户行为转化分析流程。

项目按 ODS、DWD、DWS、ADS 分层完成数据清洗、商品类目关联、用户会话切分、漏斗指标计算、异常识别和 CSV 导出，并通过 Streamlit 看板展示每日会话量、转化率趋势和异常日期。

## 项目目标

- 清洗和标准化用户行为日志、商品属性及商品类目数据
- 按访客和事件时间切分行为会话
- 按会话统计浏览、加购、支付漏斗指标
- 按日分析浏览到加购、加购到支付转化率
- 使用 3σ 识别转化指标异常日期
- 导出指标 CSV，并提供交互式监控看板

## 技术栈

- Python 3.11+
- PySpark 3.5
- PySpark SQL
- Pandas
- NumPy
- Streamlit
- Matplotlib
- Plotly
- JDK 11 / 17

## 数据源

数据集放在 `data/raw/retailrocket/`：

```text
events.csv
category_tree.csv
item_properties_part1.csv
item_properties_part2.csv
```

其中：

- `events.csv`：用户行为日志，包括浏览、加购和支付
- `item_properties_part*.csv`：商品属性快照
- `category_tree.csv`：商品类目及父类目关系

## 数据链路

### ODS

读取原始事件、商品属性和类目树数据，保留基础字段并统一数据格式。

### DWD

- 去除重复事件
- 过滤空访客、空商品或不在业务范围内的事件
- 将毫秒时间戳转换为标准时间
- 获取最新商品类目快照
- 关联商品类目与父类目
- 输出清洗后的 Parquet 明细

### DWS

- 按 `visitorid` 分区
- 按事件时间排序
- 使用 `lag()` 获取上一条行为时间
- 闲置超过 30 分钟时标记新会话
- 累计求和生成会话序号
- 组合访客 ID 和会话序号得到 `session_id`

### ADS

按日期统计：

- 浏览会话数：发生过浏览的唯一会话数
- 加购会话数：发生过加购的唯一会话数
- 支付会话数：发生过支付的唯一会话数
- 浏览到加购转化率：加购会话数 / 浏览会话数
- 加购到支付转化率：支付会话数 / 加购会话数

### 异常检测

对每个转化率按全量日期样本计算均值和标准差：

```text
下限 = 均值 - 3 × 标准差
上限 = 均值 + 3 × 标准差
异常 = 指标低于下限或高于上限
```

## 项目目录

```text
.
├── config/
│   └── settings.py          # 数据路径、会话阈值和输出配置
├── dashboard/
│   └── app.py               # Streamlit 看板
├── data/
│   ├── raw/retailrocket/    # 原始 Retail Rocket 数据
│   └── processed/           # Parquet 中间结果
├── report/                  # 导出的 CSV 报表
├── sql/
│   ├── session_split.sql    # 会话切分 SQL
│   └── ads_funnel.sql       # 漏斗指标 SQL
├── src/
│   ├── ods2dwd.py           # ODS 到 DWD
│   ├── dws_session.py       # 会话切分
│   ├── ads_funnel.py        # 漏斗指标
│   ├── anomaly.py           # 3σ 异常检测
│   ├── export_csv.py        # CSV 导出
│   └── run_pipeline.py      # 一键运行
├── pyproject.toml
├── requirements.txt
└── README.md
```

## 环境安装

### 1. 安装 JDK

确认 Java 已安装并配置 `JAVA_HOME`：

```powershell
java -version
echo $env:JAVA_HOME
```

Windows 示例：

```powershell
$env:JAVA_HOME = "C:\Program Files\Eclipse Adoptium\jdk-17"
$env:PATH = "$env:JAVA_HOME\bin;$env:PATH"
```

### 2. 创建虚拟环境

使用现有 `.venv`：

```powershell
.\.venv\Scripts\Activate.ps1
python -m pip install --upgrade pip
pip install -r requirements.txt
```

重新创建环境：

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install --upgrade pip
pip install -r requirements.txt
```

使用 uv：

```powershell
uv sync
```

### 3. 放置数据

确保以下文件存在：

```text
data/raw/retailrocket/events.csv
data/raw/retailrocket/category_tree.csv
data/raw/retailrocket/item_properties_part1.csv
data/raw/retailrocket/item_properties_part2.csv
```

## 完整运行顺序

### 一键运行离线流程

```powershell
python src/run_pipeline.py
```

流程会依次执行：

```text
ODS -> DWD 清洗和关联
DWD -> DWS 会话切分
DWS -> ADS 漏斗指标
ADS -> 3σ 异常检测
指标 -> CSV 导出
```

### 分阶段运行

```powershell
python src/ods2dwd.py
python src/dws_session.py
python src/ads_funnel.py
python src/anomaly.py
python src/export_csv.py
```

### 启动 Streamlit 看板

离线流程运行完成后：

```powershell
streamlit run dashboard/app.py
```

浏览器打开终端提示的地址，通常为 `http://localhost:8501`。

## 输出说明

中间结果：

```text
data/processed/dwd_events/
data/processed/dws_sessions/
data/processed/ads_funnel/
data/processed/anomaly/
```

看板和报表：

```text
report/daily_funnel.csv
report/anomaly.csv
```

看板包括：

- 日期范围筛选
- 浏览、加购、支付会话趋势
- 浏览到加购转化率趋势
- 加购到支付转化率趋势
- 异常点高亮
- 异常日期筛选
- 指标明细表
- CSV 下载

## 常见问题

### 找不到 pyspark

确认虚拟环境已激活并重新安装依赖：

```powershell
python -m pip show pyspark
pip install -r requirements.txt
```

### Spark JVM 启动失败

检查 JDK 和环境变量：

```powershell
java -version
echo $env:JAVA_HOME
```

本项目默认使用 `local[2]` 和 2 GB 驱动内存。本地调试时可以在 `src/utils.py` 中调整。

### Streamlit 随机退出

离线任务应由 `run_pipeline.py` 独立运行，看板只读取生成后的 CSV，不在页面刷新时重复启动 Spark。