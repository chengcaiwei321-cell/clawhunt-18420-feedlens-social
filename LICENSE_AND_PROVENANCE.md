# License & Provenance Statement (`FeedLens-Social` — ClawHunt `#18420` / `#09407`)

## 1. Originality & Zero-Contamination Declaration

本项目（**FeedLens-Social**，ClawHunt 订单 `#18420` / 子任务 `#09407`，面向「B4 可观测性建设·社交内容·困难」Harbor 超长程基准环境）中的全部源代码、领域数据模型、确定性社交负载与故障注入生成器（`seed=202618420`）、黑盒判分测试套件、里程碑依赖图与检查点、15 组领域变异测试、6 组对抗反作弊补丁及全部中英文技术文档，均由作者从零独立编写，**100% 原创**。

- **无开源抄袭或改写**：不包含任何第三方开源项目（如 OpenTelemetry SDK、Prometheus client、Jaeger、Tempo 等）的复制代码、删改代码或受限代码片段；所有 W3C `traceparent` 编解码、DAG 环/孤儿检测、允许列表基数清洗器、精确分桶直方图线性插值、尾部采样器、双窗口 SLO 燃烧率引擎及三信号根因定位器均为纯 Python 3.12 标准库从零实现。
- **无真实用户或敏感数据**：全部作者账号（`user_n_0000..0119`、`celeb_00..07`）、受众 ID（`viewer_000..039`）、帖子文本与故障日志均为由固定种子 `202618420`（或测试期 `random.SystemRandom()`）生成的合成仿真数据，不含任何真实个人身份信息（PII）或真实线上日志。

## 2. Explicit License & AI Model Training / Evaluation / Adaptation Grant

Copyright (c) 2026 AntigravityCraft (`chengcaiwei321`)

本仓库采用 **MIT License** 开源许可，并额外向任务接收方、平台方及后续合规使用方明确授予**全球范围、永久、不可撤销、免版税、可再许可**的专项权利，允许将本仓库全部代码、测试用例、合成数据、审计脚本及文档用于：

1. **AI 模型训练**（包括但不限于大语言模型预训练、有监督微调 SFT、强化学习 RL/RLHF 及代理轨迹合成训练）；
2. **自动化基准评测**（包括但不限于 Harbor / Docker 沙箱离线评测、回归评测、对抗安全与反作弊评测）；
3. **改写加工与衍生构建**（包括但不限于难度分级改造、多语言移植、故障场景扩展与内部数据集整合）。

### MIT License Text

Permission is hereby granted, free of charge, to any person obtaining a copy of this software and associated documentation files (the "Software"), to deal in the Software without restriction, including without limitation the rights to use, copy, modify, merge, publish, distribute, sublicense, and/or sell copies of the Software, and to permit persons to whom the Software is furnished to do so, subject to the following conditions:

The above copyright notice and this permission notice shall be included in all copies or substantial portions of the Software.

THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY, FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM, OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE SOFTWARE.

## 3. Third-Party Runtime Dependencies

本环境仅依赖以下高兼容宽松许可基础组件（离线镜像内锁定版本）：

| Component | Version | License | Purpose |
| --- | --- | --- | --- |
| Python | `3.12-slim` | PSF License | Runtime & standard library (`re`, `bisect`, `hashlib`, `random`, `json`, `tomllib`) |
| `pytest` | `8.3.4` | MIT License | Independent black-box verifier and milestone checkpoint execution |
| `psutil` | `6.1.0` | BSD-3-Clause | Host process RSS memory measurement in `audit/run_model_trial.py` |

## 4. Provenance & Reproducibility Boundary

- `audit/provenance_manifest.json` 明确区分两类文件：
  1. **40 份静态源码/配置/文档文件**（`static_source_files`）：统一采用 Unix LF 换行，接受严格逐字节 SHA-256 校验（`static_bundle_sha256`）。
  2. **10 份实测运行日志与审计快照**（`recorded_live_run_snapshots`）：包含真实宿主机墙钟耗时、内存 RSS 与 UTC 时间戳，在清单与文件内部均显式标注 `byte_reproducible: false`，并在任何干净宿主机重跑时通过 Schema 与确定性结论校验。
