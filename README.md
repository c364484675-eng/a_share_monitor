# A-Share Sector Monitor MVP

一个面向 A 股板块监控的最小可用骨架，当前重点放在：

- 基金经理视角评分模型
- 腾讯财经实时板块榜单接入
- 板块告警和本地 dashboard
- AI 摘要提示词生成
- 无第三方 Web 框架的本地演示

## 目录

- `src/as_monitor/models.py`：数据模型
- `src/as_monitor/scoring.py`：板块评分引擎
- `src/as_monitor/sample_data.py`：本地样例快照
- `src/as_monitor/data_source.py`：腾讯财经 / AKShare 数据源
- `src/as_monitor/dashboard.py`：本地 HTTP dashboard 和告警历史
- `src/as_monitor/ai.py`：AI 摘要提示词和可选 API 客户端
- `run_demo.py`：样例演示入口
- `run_live_demo.py`：实时数据演示入口
- `run_dashboard.py`：本地网页监控台

## 先跑起来

```powershell
C:\Users\EDY\.cache\codex-runtimes\codex-primary-runtime\dependencies\python\python.exe run_demo.py
```

运行测试：

```powershell
C:\Users\EDY\.cache\codex-runtimes\codex-primary-runtime\dependencies\python\python.exe -m unittest discover -s tests -v
```

## 实时数据

当前默认走腾讯财经官方接口：

- 板块榜单：腾讯 `getRank`
- 指数快照：腾讯 `qt.gtimg.cn`

直接运行：

```powershell
C:\Users\EDY\.cache\codex-runtimes\codex-primary-runtime\dependencies\python\python.exe run_live_demo.py --sector-type industry --top 5
```

可选参数：

- `--sector-type industry`：行业板块
- `--sector-type concept`：概念板块
- `--fallback-sample`：实时接口不可用时回退样例数据

说明：

- 腾讯接口现在已经能直接返回行业和概念板块榜单。
- 当公开接口缺少完整的板块成分股明细时，系统会优先使用腾讯返回的板块涨跌、主力净流入、上涨家数和领涨股字段来评分。

## 网页监控台

```powershell
C:\Users\EDY\.cache\codex-runtimes\codex-primary-runtime\dependencies\python\python.exe run_dashboard.py --sector-type industry --top 8
```

或者直接双击：

```text
C:\Users\EDY\Documents\盘口查询\a_share_monitor\启动监控台.bat
```

这个脚本会：

- 启动本地 dashboard 服务
- 自动打开浏览器
- 在 PowerShell 窗口里保留服务进程

如果你想手动运行启动脚本，也可以执行：

```powershell
C:\Windows\System32\WindowsPowerShell\v1.0\powershell.exe -ExecutionPolicy Bypass -File C:\Users\EDY\Documents\盘口查询\a_share_monitor\start_dashboard.ps1
```

打开：

```text
http://127.0.0.1:8765
```

页面提供：

- 板块机会榜
- 主线候选 / 重点跟踪统计
- 最近告警历史
- 20 秒自动刷新
- 实时接口失败时自动回退样例数据

## 评分结构

总分 = `资金强度 + 持续性 + 扩散度 + 龙头质量 - 风险扣分`

其中：

- `资金强度`：主力净流入额、净流入占比、当前排名
- `持续性`：连续流入周期、排名改善、流入加速度
- `扩散度`：上涨家数占比、强势股数量、涨停家数
- `龙头质量`：龙头涨幅、成交额、换手、是否封板
- `风险扣分`：冲高回落、单核行情、尾盘转弱、净流入转负

## AI 是否必须

不是必须。建议：

- 规则引擎负责打分和告警
- AI 负责摘要、归因、晨会口径输出

`ai.py` 里已经预留了生成提示词和调用兼容 OpenAI 风格接口的示例代码，等你有 API Key 时再接即可。
## DeepSeek 接入

当前版本已经支持通过 OpenAI 兼容方式接入 DeepSeek，并把 AI 研判优先用于：

- 个股分析
- 政策 / 舆情机会分析

启动前先设置环境变量：

```powershell
$env:DEEPSEEK_API_KEY="your_api_key"
$env:DEEPSEEK_BASE_URL="https://api.deepseek.com"
$env:DEEPSEEK_MODEL="deepseek-v4-flash"
```

然后再启动 dashboard：

```powershell
C:\Users\EDY\.cache\codex-runtimes\codex-primary-runtime\dependencies\python\python.exe run_dashboard.py --sector-type industry --top 8
```
