# 协议契约与接口规范 (`silo_transfer_fsm`)

## 1. 分段键值指令流协议

### 1.1 帧结构

每个有效指令帧由独立起止标记界定，支持 `\n` 与 `\r\n` 换行符及行首 `#` 注释，流首或帧前允许出现 UTF-8 BOM（`\xef\xbb\xbf`）：

```text
BEGIN_TRANSFER
CMD=TRANSFER_GRAIN
ORDER_ID=TRF-2026-001
IDEMPOTENCY_KEY=idem-a-001
CONVEYOR=BELT-01
SRC_SILO=S-01
DST_SILO=S-02
GRAIN_TYPE="优质白小麦🌾"
TONNAGE=1,250.50
POLICY_VER=1
PAYLOAD{
  route_chain={
    elevator="ELEV-N1",
    gate_valves=["V-101","V-102"]
  },
  moisture_pct=12.4,
  operator_note="东区一号仓倒仓复核\n含水率达标"
}
END_TRANSFER
```

### 1.2 支持指令类型与输出策略

| 指令 (`CMD`) | 输出模式 | 必需字段 | 业务行为 |
|---|---|---|---|
| `QUERY_LEVEL` | 增量早吐 (`EARLY_STREAM`) | `ORDER_ID`, `SILO_ID` | 字段齐备后立即输出目标仓或全仓实时料位快照，无需等待帧尾 |
| `CHECK_MIX_RULE` | 增量早吐 (`EARLY_STREAM`) | `ORDER_ID`, `SRC_SILO`, `DST_SILO`, `GRAIN_TYPE` | 即时核验粮种防混矩阵与目标仓可用余量，不修改仓容 |
| `START_CONVEYOR` | 整令缓冲 (`BUFFERED_COMMIT`) | `ORDER_ID`, `IDEMPOTENCY_KEY`, `CONVEYOR` | 校验输送链白名单与策略版本后记录启链调度单 |
| `SELECT_SILO` | 整令缓冲 (`BUFFERED_COMMIT`) | `ORDER_ID`, `IDEMPOTENCY_KEY`, `SILO_ID`, `CONVEYOR` | 校验筒仓与输送链状态后记录选仓调度单 |
| `TRANSFER_GRAIN` | 整令缓冲 (`BUFFERED_COMMIT`) | `ORDER_ID`, `IDEMPOTENCY_KEY`, `CONVEYOR`, `SRC_SILO`, `DST_SILO`, `GRAIN_TYPE`, `TONNAGE` | 校验防混、余量安全裕度与源仓存量，原子扣减源仓并增加目标仓 |
| `PURGE_SILO` | 整令缓冲 (`BUFFERED_COMMIT`) | `ORDER_ID`, `IDEMPOTENCY_KEY`, `SILO_ID`, `CONVEYOR` | 清空指定筒仓余粮并重置仓内粮种状态为 `EMPTY` |
| `STOP_CONVEYOR` | 整令缓冲 (`BUFFERED_COMMIT`) | `ORDER_ID`, `IDEMPOTENCY_KEY`, `CONVEYOR` | 停止指定输送链并写入停机调度单 |

### 1.3 数值与转义规范

- `TONNAGE` 支持带千分位逗号的十进制正数（如 `1,250.50`），解析为标准浮点吨数，拒绝 `<= 0`、`NaN`、`Inf` 或非数字字符。
- 双引号字符串支持 `\"`、`\\`、`\n`、`\r`、`\t` 以及四位十六进制 `\uXXXX` Unicode 转义。
- `PAYLOAD{...}` 支持大括号嵌套对象、方括号数组、字符串、数值与布尔值；默认最大嵌套深度为 `8`，超出深度触发词法错误并隔离当前帧。

### 1.4 错误码与规则冲突优先级

同一帧触发多项安全违规时，按下列降序优先级选定主错误码，同时保留全部违规明细：

1. `POLICY_VERSION_STALE` (100)：会话或帧携带策略版本与当前激活版本不一致
2. `SILO_NOT_FOUND` / `CONVEYOR_INVALID` (90)：源仓、目标仓或输送链不在配置白名单内
3. `GRAIN_MIX_FORBIDDEN` (80)：倒仓粮种与目标仓现存粮种在防混矩阵中互斥
4. `CAPACITY_OVERLOAD` (70)：倒仓后目标仓吨数超过安全料位上限 `capacity_tons * (1 - overload_margin_pct / 100)`
5. `SINGLE_TRANSFER_LIMIT` (65)：单次倒仓吨数超过策略单次上限
6. `SOURCE_UNDERFLOW` / `SOURCE_GRAIN_MISMATCH` (60)：源仓当前料位不足或源仓粮种不符
7. `SELF_TRANSFER_FORBIDDEN` (55)：源仓与目标仓相同

解析期故障错误码包括：`UTF8_INVALID_SEQUENCE`、`LEX_UNCLOSED_QUOTE`、`LEX_NESTING_OVERFLOW`、`FSM_ILLEGAL_TRANSITION`、`FSM_TRUNCATED_EOF`、`STALE_POLICY_REVOKED`、`BUFFER_OVERFLOW`、`IDEMPOTENCY_CONFLICT`、`OPTIMISTIC_LOCK_CONFLICT`。

## 2. CLI 子命令契约

所有子命令通过 `python3 -m silo_transfer_fsm.cli <subcommand>` 调用，输出 UTF-8 JSON，默认 `--data-dir` 读取环境变量 `DATA_DIR`，未设置时使用系统临时目录，绝不向源码目录写入文件。

- `demo [--data-dir PATH]`：执行多班次流式倒仓演练（涵盖早吐查询、正常倒仓、粮种防混拦截、料位超载隔离、截断恢复与策略切换），输出包含 `"ok": true` 的 JSON。
- `bench [--items 600] [--data-dir PATH]`：按批量指令流实测吞吐（帧/秒）、P95 单帧耗时（毫秒）与 `tracemalloc` 峰值内存（KB），输出 `"ok": true`。
- `fuzz [--seed 42] [--iterations 40] [--data-dir PATH]`：随机切分（1 字节 / 1..17 字节随机块 / 整包）等价对拍与畸形字节/超深嵌套/截断 EOF 恢复核验，输出 `"ok": true`。
- `serve [--host 0.0.0.0] [--port 8000] [--data-dir PATH]`：启动标准库 `ThreadingHTTPServer`。

## 3. HTTP API 契约

| 方法与路径 | 说明 |
|---|---|
| `GET /healthz` | 服务健康探针，返回数据库连通性与当前激活策略版本 |
| `GET /routes` | 返回所有可用 API 路由清单 |
| `GET /api/v1/silos` | 查询全部筒仓当前料位、粮种、容量、安全上限与行版本 |
| `GET /api/v1/policies` | 查询策略版本历史与当前激活版本配置 |
| `POST /api/v1/policies` | 发布新策略版本并自动撤销旧版本未闭合半帧 |
| `POST /api/v1/policies/rollback` | 回退至指定历史策略版本并撤销当前未闭合半帧 |
| `POST /api/v1/sessions` | 创建或重绑班次流式会话，绑定当前策略版本 |
| `POST /api/v1/sessions/{session_id}/feed` | 投喂一段原始字节流（支持 UTF-8 文本或 Base64 任意切块），返回即时早吐、提交调度单与隔离事件 |
| `POST /api/v1/sessions/{session_id}/flush` | 显式声明流结束，检查并隔离未闭合截断尾帧 |
| `GET /api/v1/dispatches` | 查询已落盘的输送机调度单账本 |
| `GET /api/v1/quarantine` | 查询超载、禁混、畸形与撤销隔离台账 |
