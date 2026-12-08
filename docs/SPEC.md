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

### 1.5 订单身份、原单重试与同号改载荷隔离

- 派单台账 `dispatch_ledger` 是调度结果的唯一确认来源；每条已提交调度单记录 `order_id`、`idempotency_key`、归属 `session_id` 与提交时刻的不可变 `shift_name` 快照，以及覆盖全部闸门字段（含规范化 `PAYLOAD` JSON）的 `request_fingerprint`。
- **原单重试**：动作帧在进入安全裁决前先按 `idempotency_key`（再按 `order_id`）比对台账。指纹完全一致时，无论目标仓此后是否已到安全线、源仓是否变化，都直接返回**原回执**（同一 `dispatch_id`，决策 `IDEMPOTENT_REPLAY`），不重新扣料、不重复落账、不递增提交计数。
- **同号改载荷隔离**：同一 `idempotency_key` 或同一 `ORDER_ID` 已存在台账记录，但 `request_fingerprint` 不一致（典型为 `PAYLOAD` 闸门载荷被改写，也包括 CMD/仓号/粮种/吨数/输送链变化）时，当前帧转入隔离台账，主错误码为 `IDEMPOTENCY_CONFLICT`，不产生新调度单、不发生任何仓容变更。
- 上述裁决与任意切分方式无关：1 字节、随机块或整包投喂重组出的帧身份与载荷指纹一致，派单与隔离结果必须完全相同。

### 1.6 策略切换、旧班次对账与回执领取裁决

- 会话打开时绑定当前激活策略版本；策略发布/回退会撤销所有绑定旧版本会话的未闭合半帧（`STALE_POLICY_REVOKED`）。未显式重绑（`POST /sessions` 同号重连或 `/sessions/{id}/rebind`）的旧会话提交**新单**时，安全裁决以 `POLICY_VERSION_STALE`（优先级 100）隔离，旧会话不得生效新单。
- 规则切换不删除历史台账：旧班次仍可经 `GET /api/v1/dispatches` 与班次/会话回执视图对账。
- 回执领取由系统按归属裁决：会话只能领取 `session_id` 完全匹配的回执；跨重连的同班次可按不可变 `shift_name` 快照对账；异班次/异会话索取他人 `dispatch_id` 时返回 `RECEIPT_OWNED_BY_OTHER_SESSION` 拒绝明细，不存在的回执返回 `RECEIPT_NOT_FOUND`。

## 2. CLI 子命令契约

所有子命令通过 `python3 -m silo_transfer_fsm.cli <subcommand>` 调用，输出 UTF-8 JSON，默认 `--data-dir` 读取环境变量 `DATA_DIR`，未设置时使用系统临时目录，绝不向源码目录写入文件。

- `demo [--data-dir PATH]`：执行多班次流式倒仓演练（涵盖早吐查询、正常倒仓、原单幂等重试、同号改载荷隔离、粮种防混拦截、料位超载隔离、截断恢复、策略切换与回执归属裁决），输出包含 `"ok": true` 的 JSON。
- `bench [--items 600] [--data-dir PATH]`：按批量指令流实测吞吐（帧/秒）、P95 单帧耗时（毫秒）与 `tracemalloc` 峰值内存（KB）；吞吐/P95 在无 profiler 扰动的计时趟次测量，峰值内存在独立插桩趟次测量，输出 `"ok": true`。
- `bench-concurrent [--workers 8] [--per-worker 200] [--chunk whole|split|byte] [--data-dir PATH]`：多班次并发压测，每班次独立会话/线程，输出聚合吞吐、P50/P95/P99 单帧耗时、峰值 RSS（KB）、落账调度单数与错误列表，输出 `"ok": true`。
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
| `GET /api/v1/sessions/{session_id}/receipts` | 系统裁决后返回该会话专属的可领取回执（严格 `session_id` 归属） |
| `POST /api/v1/sessions/{session_id}/receipts/claim` | 回执领取裁决；body 可带 `dispatch_ids`，返回 `claimed` 与 `denied`（含拒绝原因） |
| `GET /api/v1/shifts/{shift_name}/receipts` | 按不可变班次快照返回跨重连的对账回执与关联隔离票据 |
| `GET /api/v1/dispatches` | 查询已落盘的输送机调度单账本（支持 `session_id`、`shift_name` 过滤） |
| `GET /api/v1/quarantine` | 查询超载、禁混、畸形与撤销隔离台账（支持 `session_id` 过滤） |
