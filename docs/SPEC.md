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
  - 常规回波（`INFO`/`BLUE`/`YELLOW` 且无冰雹/龙卷标签且单体未达强对流物理阈值）在 `TRACK`/`CELL` 块闭合时允许增量早吐。
  - 声明 `ORANGE`/`RED`、携带冰雹/龙卷标签或物理实测达到站点强对流阈值的报文必须等待 `NNNN` 闭合后整报复核。
  - 声明低等级但实测达到强对流物理阈值时自动按物理危害升级；声明 `RED` 但全部单体低于阈值时降级为 `ADVISORY_REVIEW`，若无任何有效单体则直接隔离。
  - 同报内重复 `cell_id` 保留物理强度最高读数并记录冲突审记项。

## 3. CLI 子命令契约

| 子命令 | 参数 | 返回格式 |
|---|---|---|
| `demo` | `[--data-dir PATH]` | JSON，包含 `"ok": true`、流式摘要、标定切换隔离结果、三态切分等价标记与 WAL 行计数 |
| `bench` | `[--items N] [--data-dir PATH]` | JSON，包含 `"ok": true`、耗时、吞吐（报/秒）、P95 延迟（ms）与 `tracemalloc` 峰值内存（KiB） |
| `fuzz` | `[--seed N] [--iterations N] [--data-dir PATH]` | JSON，包含 `"ok": true`、等价通过次数、释放告警数、隔离帧数与解码错误数 |
| `serve` | `[--host HOST] [--port PORT] [--data-dir PATH]` | 启动 `ThreadingHTTPServer` 监听 JSON HTTP 请求 |

## 4. HTTP API 契约

- `GET /healthz`：服务健康状态、SQLite `journal_mode` 与各表记录统计。
- `GET /routes`：当前服务注册的全部接口清单。
- `POST /api/v1/wire/ingest`：接收 `{session_id, station_code, payload|payload_b64, chunk_size?, eof?, rebind?}`，执行流式切分解析并返回早吐事件、裁决结果与隔离清单。
- `GET /api/v1/alerts`：查询已落盘告警，支持 `?station=...&severity=...&limit=...`。
- `GET /api/v1/quarantine`：查询已隔离异常帧，支持 `?station=...&limit=...`。
- `GET /api/v1/calibrations`：查询站点标定参数历史与生效版本。
- `POST /api/v1/calibrations/version`：按 `expected_rev` 乐观锁发布新标定版本或回滚至历史版本（修订号冲突返回 `409 Conflict`）。
- `GET /api/v1/sessions`：查询内存中活跃会话水位与 WAL 持久化会话检查点。
