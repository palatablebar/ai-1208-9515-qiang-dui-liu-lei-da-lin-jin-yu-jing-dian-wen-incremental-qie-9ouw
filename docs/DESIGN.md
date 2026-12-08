# 系统架构设计（`convective_wire_nlp`）

## 1. 背景与处理链路

气象雷达临近预警电文通过无线/专线气象报文信道分片传输，文本中混合了 WMO 报头、中文区县地名、度分秒地理符号、强对流单体回波块以及回波移动追踪块。实际传输环境中存在任意字节切分、信道噪点注入、报尾截断、以及雷达站网标定参数在线调整等并发工况。

系统将整个处理流程拆分为八个物理独立的领域子包，并由顶层 `coordinator.py` 串联为严格有向无环图（DAG）：

```text
radar_alert_wal (SQLite WAL 基础持久层)
   ▲         ▲               ▲               ▲
   │         │               │               │
radar_wire_intake ──► utf8_bulletin_stitch   │
   │                                         │
   │  bulletin_token_lexer                   │
   │         ▲                               │
   │  weather_bulletin_fsm                   │
   │         ▲        ▲                      │
   │         │        └──────────┐           │
   │  grid_coord_guard   noisy_wire_quarantine
   │         ▲                   ▲
   └─────────┴──► alert_release_policy ──────┘
```

## 2. 子系统职责划分

1. **`radar_alert_wal`**：SQLite WAL 持久化底座，维护站网标定参数表与修订号（`station_calibrations` / `station_head_rev`）、电文会话水位检查点（`stream_sessions`）、告警幂等去重表（`dispatched_alerts`）以及异常电文隔离表（`quarantined_frames`）。
2. **`utf8_bulletin_stitch`**：字节级增量 RFC 3629 UTF-8 解码器，负责流首 BOM 剥离、多字节中文/度分秒/气象符号跨块拼接、组合字符簇对齐以及非法续字节/过长编码/代理区码点容错恢复。
3. **`bulletin_token_lexer`**：有界缓冲字符级增量词法扫描器，识别 `ZCZC`/`NNNN` 帧界定符、报头键值、带千分位或度分秒单位的量值、`CELL{...}`/`TRACK{...}` 嵌套结构与跨块转义引号，并对超深嵌套与超长 token 生成显式词法异常。
4. **`radar_wire_intake`**：按站号隔离的多路流式接入层，使用双端队列维护有界原始字节缓冲并执行单会话/全局背压配额；在会话打开与排空时向 WAL 核验当前站网标定版本。
5. **`weather_bulletin_fsm`**：增量电文协议状态机（`IDLE -> IN_HEADER -> IN_BLOCK / IN_BODY -> IDLE` 及 `FAULT_DRAIN`），识别合法帧结构并在单个 `CELL`/`TRACK` 块闭合时触发增量段事件，遇到非法状态转移、截断尾包或新 `ZCZC` 覆盖时进入隔离恢复路径。
6. **`grid_coord_guard`**：基于球面正算公式执行雷达极坐标（含方位零偏修正）到 WGS-84 经纬度的复原，支持度分秒坐标解析、极坐标与显式经纬度 Haversine 漂移核验、0.05° 中尺度网格索引映射及反射率/VIL 物理界限校核。
7. **`noisy_wire_quarantine`**：将信道截断、UTF-8 坏字节突发、非法嵌套、越界坐标与旧版残报写入 WAL 隔离表，并提供面向原始字节与解码文本的 `ZCZC` 同步头重寻能力及滑窗故障突发告警。
8. **`alert_release_policy`**：业务发布裁决层，对常规低强度回波追踪执行早吐放行，对高反射率/高 VIL 或涉及冰雹/龙卷的橙色/红色预警强制整报缓冲复核；内置声明等级与物理实测冲突裁决规则与确定性去重键原子落盘。

## 3. 跨子系统状态与标定版本传播

1. `radar_alert_wal` 通过 `update_calibration_optimistic`（乐观锁 `expected_rev`）发布或回滚某雷达站的新标定版本，并在同一事务内将绑定旧版本的活跃 `stream_sessions` 标记为 `VERSION_STALE`。
2. `radar_wire_intake` 在每次 `enqueue_chunk` 与 `drain_decoded` 前核对活动标定版本；一旦检测到版本切换，立即清空旧版未消费缓冲并向协调层发出版本失效信号。
3. `coordinator` 收到版本失效信号后，若 `weather_bulletin_fsm` 尚处于未闭合残报状态，即刻交由 `noisy_wire_quarantine` 落盘隔离并重置词法器与状态机，阻止旧版残报跨版本污染新报文。
4. `grid_coord_guard` 与 `alert_release_policy` 在单体复原与 WAL 落盘前再次校验 `bound_calib_version == active_calib_version`，确保并发切换窗口内不存在旧标定参数产生的错误经纬格点写入告警库。
