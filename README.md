> 本地环境准备见 [RUNNING.md](RUNNING.md)。当前执行环境不提供 Docker，不要先尝试 `docker compose`。

# 强对流雷达临近预警电文增量切分与方位格点复原 (`convective_wire_nlp`)

面向多普勒天气雷达临近预警电文流（`ZCZC ... MSG_ID ... CELL{az=...,rng=...,dbz=...} ... TRACK{...} ... NNNN`）的 Python 3.11 纯标准库增量解析、极坐标/经纬格点复原与分级告警落盘系统。

## 核心特性

- **任意字节切分等价解析**：无论是单字节流式喂入、随机长度分块（1..17B）还是整包一次输入，对 UTF-8 BOM、中文地名、度分秒符号（`°′″`）、气象告警符号与组合字符、跨块转义字符串与千分位数值均输出完全一致的结构化事件与隔离记录。
- **有界流式缓冲与多雷达站会话隔离**：按站号维护独立字节队列与解码状态，显式执行单会话/全局字节配额背压，避免大流拼接退化。
- **标定版本传播与陈旧残报隔离**：基于 SQLite WAL 管理各雷达站标定参数版本（经纬度原点、方位角零偏、最大探测半径、强对流反射率/VIL 阈值）与乐观锁修订号；站网标定切换或回滚后立即隔离旧版未完结残报，防止脏提交。
- **早吐追踪 vs 整报复核分级裁决**：一般回波追踪（`TRACK` 与低强度 `CELL`）在块闭合时即时增量早吐；涉及冰雹/龙卷或反射率/VIL 越过强对流阈值的报文一律整报缓冲复核并校验全部单体格点后再原子落盘。
- **告警变更台账与先发/收回裁定**：每条早吐、收回与终稿提交都写入 SQLite 追加式 `alert_change_log`；同报报尾升红/升橙时逐条 `RETRACT` 先发弱回波（`UPGRADED_TO_RED` 等原因码），越界/截断/无有效单体橙警或龙卷报被隔离时同步回收全部早吐，折叠后台账不留有效回波。值班员可用 `replay` 子命令或 `GET /api/v1/ledger/replay` 回放台账；任意切分与整包回放的 `alert_changes` 语义序列严格一致。
- **乱码隔离与 `ZCZC` 重同步**：对坏 UTF-8 字节、超深嵌套块、截断尾包、越界方位/距离及极坐标-经纬漂移超限报文独立隔离至 WAL，自动重寻下一条合法 `ZCZC` 同步头。

## 快速开始

仅依赖 Python 3.11 标准库，无需安装任何第三方包：

```bash
# 运行全部单元测试
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_*.py" -v

# 演示多段电文流、标定切换残报隔离与任意切分等价校验
PYTHONPATH=src python3 -m convective_wire_nlp.cli demo

# 基准测试（吞吐、P95 时延与 tracemalloc 峰值内存）
PYTHONPATH=src python3 -m convective_wire_nlp.cli bench --items 600

# 随机切分与对抗噪点 Fuzz 校验
PYTHONPATH=src python3 -m convective_wire_nlp.cli fuzz --seed 42 --iterations 40

# 回放 WAL 告警台账（折叠 EARLY_EMIT/RETRACT/FINAL_COMMIT 变更）
PYTHONPATH=src python3 -m convective_wire_nlp.cli replay --data-dir ./data

# 整包回放一份原始报文捕获，并校验任意切分的告警变更一致
PYTHONPATH=src python3 -m convective_wire_nlp.cli replay --stream-file capture.bin --compare-splits

# 升红收回/越界/截断/空橙警/空龙卷报对抗回放与不变量校验
PYTHONPATH=src python3 -m convective_wire_nlp.cli fault-replay --seed 42 --iterations 40

# 启动 HTTP JSON API 服务（默认 0.0.0.0:8000）
PYTHONPATH=src python3 -m convective_wire_nlp.cli serve --host 0.0.0.0 --port 8000
```

## 容器运行

```bash
docker compose up -d --build
curl -s http://127.0.0.1:18344/healthz
curl -s http://127.0.0.1:18344/routes
```

## 文档

- 架构与状态传播说明：[docs/DESIGN.md](docs/DESIGN.md)
- 电文协议、格点算法与 HTTP/CLI 接口规范：[docs/SPEC.md](docs/SPEC.md)
