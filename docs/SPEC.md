# 协议规范与接口契约（`convective_wire_nlp`）

## 1. 强对流雷达临近预警电文语法

电文流由一条或多条 `ZCZC ... NNNN` 帧组成，帧间允许出现空闲换行或信道噪点：

```text
ZCZC 102
WSCI40 ZBAA 080915
MSG_ID=CN-Z9371-20261208-002;STATION=Z9371;LEVEL=RED;HAZARD=HAIL,TORNADO;TITLE="郑州新密冰雹龙卷红色预警 34°31′N 113°23′E ⛈️"
NOTE="局地伴短时强降水与阵风 \"11级\""
CELL{id=C02,az=228.5°,rng=41.2km,dbz=66.5,vil=58.0,top=13.4km,lat=34°27′36″N,lon=113°21′36″E,loc="新密伏羲山",core={dbz=68.5,rot=21.0}}
TRACK{id=T02,dir=ENE,spd=52.5km/h,eta=12min,zone="新密—郑州城区"}
NNNN
```

### 关键约束

- 字符编码为 UTF-8，允许流首携带 BOM（`0xEF 0xBB 0xBF`）；流中间非法字节替换为 `\uFFFD` 并记录字节与字符偏移。
- 报头必含 `MSG_ID` 与 `STATION`；可选 `LEVEL`（`INFO`/`BLUE`/`YELLOW`/`ORANGE`/`RED`）、`HAZARD`（逗号分隔）、`TITLE`、`NOTE`、`CALIB_VER`。
- `CELL{...}` 必含 `az`（`[0, 360)`）、`rng`（`(0, max_range_km]`）与 `dbz`（`[-10, 85]`）；可选 `vil`（`[0, 120]`）、`top`、`lat`/`lon`（十进制度或度分秒）、`loc` 与嵌套 `core={dbz=...,rot=...}`。
- 结构块最大嵌套深度默认为 4，单 token 最大长度默认为 512 字符。

## 2. 极坐标复原与冲突裁决规则

- **极坐标正算**：应用站点方位零偏 `corrected_az = (az + az_offset_deg) mod 360`，结合雷达站原点 `(origin_lat, origin_lon)` 与平均地球半径 `6371.0088 km` 还原 `(restored_lat, restored_lon)`。
- **双坐标一致性核验**：同时给出极坐标与显式经纬度时，计算球面 Haversine 距离，超过站点 `max_coord_drift_km`（默认 `15.0 km`）则整报隔离。
- **网格索引**：按 `0.05°` 步长量化为 `G{row:04d}_{col:04d}`。
- **发布分级与冲突裁决**：
  - 常规回波（`INFO`/`BLUE`/`YELLOW` 且无冰雹/龙卷标签且单体未达强对流物理阈值）在 `TRACK`/`CELL` 块闭合时允许增量早吐，并写入 `alert_change_log` 的 `EARLY_EMIT` 变更。
  - 声明 `ORANGE`/`RED`、携带冰雹/龙卷标签或物理实测达到站点强对流阈值的报文必须等待 `NNNN` 闭合后整报复核。
  - 声明低等级但实测达到强对流物理阈值时自动按物理危害升级；声明 `RED` 但全部单体低于阈值时降级为 `ADVISORY_REVIEW`，若无任何有效单体则直接隔离。
  - **无有效单体的 `ORANGE` 橙警（`UNSUBSTANTIATED_ORANGE_NO_CELLS`）与携带 `TORNADO` 标签但零有效单体的龙卷报（`TORNADO_WITHOUT_VALID_CELL`）一律隔离，不放行、不写告警。**
  - 同报内重复 `cell_id` 保留物理强度最高读数并记录冲突审记项。
- **先发与收回（告警变更台账）**：
  - 每条告警生命周期以追加式 `alert_change_log` 记录有序变更：`EARLY_EMIT`（报尾前的弱回波早吐）、`RETRACT`（收回已发弱回波）、`FINAL_COMMIT`（整报复核后的权威台账记录）。
  - 同报在报尾被裁定升级为 `ORANGE`/`RED` 时，对该报此前全部 `EARLY_EMIT` 逐条生成 `RETRACT`（原因码 `UPGRADED_TO_ORANGE` / `UPGRADED_TO_RED`），先發弱回波不得再单独生效。
  - 报文因越界坐标（`INVALID_COORDINATES`）、无有效单体（`UNSUBSTANTIATED_ALERT`）、截断（`TRUNCATED_EOF_FRAME` / `TRUNCATED_BEFORE_NEXT_ZCZC`）或标定失效被隔离时，同样回收该报全部早吐变更（`QUARANTINED_*` 原因码），折叠后台账中该报不存在任何有效回波。
  - 常规低等级报文正常闭合时，由 `FINAL_COMMIT` 在折叠回放中合并 provisional 早吐，不产生额外 `RETRACT`。
  - 任意字节切分（单字节 / 1..17B 随机块 / 定长块）与整包一次输入产出的 `alert_changes` 语义序列必须完全一致；`ConvectiveWirePipeline.verify_split_equivalence` 同时校验全签名与 `alert_changes` 签名。

## 3. CLI 子命令契约

| 子命令 | 参数 | 返回格式 |
|---|---|---|
| `demo` | `[--data-dir PATH]` | JSON，包含 `"ok": true`、流式摘要、标定切换隔离结果、三态切分等价标记与 WAL 行计数 |
| `bench` | `[--items N] [--data-dir PATH]` | JSON，包含 `"ok": true`、耗时、吞吐（报/秒）、P95 延迟（ms）与 `tracemalloc` 峰值内存（KiB） |
| `fuzz` | `[--seed N] [--iterations N] [--data-dir PATH]` | JSON，包含 `"ok": true`、等价通过次数、释放告警数、隔离帧数与解码错误数 |
| `replay` | `[--data-dir PATH] [--station S] [--session-id ID] [--stream-file FILE] [--chunk-size N] [--compare-splits] [--seed N]` | JSON：WAL 台账回放模式返回 `changes`/`ledger`/`effective_ledger`/`quarantined`；`--stream-file` 经原接入入口整包（或定长切分）回放捕获报文并返回 `alert_changes`/`retractions`，`--compare-splits` 追加三态切分告警变更等价结果 |
| `fault-replay` | `[--seed N] [--iterations N] [--data-dir PATH]` | JSON：内置升红收回/越界/截断/空橙警/空龙卷报场景的 11 项不变量、召回语料三态切分等价，以及对抗语料等价与收回统计 |
| `serve` | `[--host HOST] [--port PORT] [--data-dir PATH]` | 启动 `ThreadingHTTPServer` 监听 JSON HTTP 请求 |
| `run` | 同 `serve` | `serve` 的别名（`RUNNING.md` 中的 `demo/run` 探测入口） |

## 4. HTTP API 契约

- `GET /healthz`：服务健康状态、SQLite `journal_mode` 与各表记录统计。
- `GET /routes`：当前服务注册的全部接口清单。
- `POST /api/v1/wire/ingest`：接收 `{session_id, station_code, payload|payload_b64, chunk_size?, eof?, rebind?}`，执行流式切分解析并返回早吐事件、裁决结果与隔离清单；响应额外包含 `alert_changes`（有序告警变更）与 `retractions`（收回变更子集）。
- `GET /api/v1/alerts`：查询已落盘告警，支持 `?station=...&severity=...&limit=...`。
- `GET /api/v1/ledger/replay`：回放 `alert_change_log` 并折叠为值班台账，支持 `?station=...&session_id=...`；返回 `changes`、`ledger`（每报折叠状态 `PROVISIONAL`/`COMMITTED`/`RETRACTED`、`active_echoes`、`retractions`、`final_alert`）、`effective_ledger` 与 `quarantined`。
- `GET /api/v1/quarantine`：查询已隔离异常帧，支持 `?station=...&limit=...`。
- `GET /api/v1/calibrations`：查询站点标定参数历史与生效版本。
- `POST /api/v1/calibrations/version`：按 `expected_rev` 乐观锁发布新标定版本或回滚至历史版本（修订号冲突返回 `409 Conflict`）。
- `GET /api/v1/sessions`：查询内存中活跃会话水位与 WAL 持久化会话检查点。
