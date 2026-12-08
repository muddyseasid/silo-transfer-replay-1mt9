> 本地环境准备见 [RUNNING.md](RUNNING.md)。当前执行环境不提供 Docker，不要先尝试 `docker compose`。

# 散粮筒仓倒仓排程令流式解析与料位超载闸控 (`silo_transfer_fsm`)

面向港口散粮筒仓群作业的流式倒仓排程解析与安全闸控服务。系统基于 Python 3.11 标准库实现逐字节增量状态机、有界流式缓冲、粮种防混与仓容超载裁决以及 SQLite WAL 持久化账本，无任何第三方运行时依赖。

## 核心能力

- **任意切块流式解析**：支持 `BEGIN_TRANSFER ... KEY=VAL ... PAYLOAD{...} END_TRANSFER` 分段键值指令流，按单字节、随机长度分块或整包投喂均产出完全一致的词法事件、协议帧与调度单。
- **跨块 UTF-8 与 BOM 恢复**：增量处理跨块 CJK 粮种名、Emoji 与组合字符，自动剥离流首或帧前 UTF-8 BOM，对非法续接字节执行受控替换并保持字节/字符偏移准确。
- **早吐与整令缓冲双轨裁决**：`QUERY_LEVEL` 等只读料位查询在必需字段齐备后即时增量输出；`TRANSFER_GRAIN`、`PURGE_SILO`、`START_CONVEYOR` 等高风险操作整令缓冲至 `END_TRANSFER`，通过仓容料位超载闸控与粮种禁混矩阵校验后原子落盘。
- **故障隔离与帧重同步**：超载指令、粮种混仓、非法状态跳转、嵌套超深与截断尾块统一转入隔离台账并重同步至下一有效 `BEGIN_TRANSFER` 标记，不影响同流后续合法指令。
- **多班次会话与策略版本传播**：基于 SQLite WAL 维护筒仓实时料位、规则版本与幂等提交账本；策略升级或回退时撤销旧版本未闭合半帧，乐观锁防止并发超载双扣。
- **原单重试与同号改载荷隔离**：订单身份指纹覆盖 `PAYLOAD` 闸门载荷；目标仓到达安全线后，原单重试仍返回同一 `dispatch_id` 原回执且绝不重复扣料；同号单改写载荷一律 `IDEMPOTENCY_CONFLICT` 隔离。
- **回执归属裁决与换班对账**：每张派单记录归属会话与提交时班次快照；重连/换班后仅本会话可领取自身回执，异班次索取由系统拒绝，旧策略会话未重绑不得生效新单，但历史台账与班次回执随时可对账。
- **并发性能**：会话级锁替代全局串行、策略/粮种矩阵/仓容投影内存缓存、提交与计数合并事务、台账优先幂等裁决；`bench-concurrent` 可实测多班次并发 P95/吞吐/RSS。

## 目录结构

- `src/silo_transfer_fsm/silo_feed_ingestor/`：流式分块接入、班次会话隔离与有界环形缓冲
- `src/silo_transfer_fsm/utf8_grain_decoder/`：增量 UTF-8 粮种品名解码、BOM 处理与异常恢复
- `src/silo_transfer_fsm/kv_block_scanner/`：键值行与嵌套大括号负载的逐字符增量词法扫描器
- `src/silo_transfer_fsm/transfer_route_fsm/`：启停输送链、选仓、倒仓、清仓协议状态机
- `src/silo_transfer_fsm/capacity_mix_guard/`：目标仓余量超载闸控、粮种禁混矩阵与冲突分级
- `src/silo_transfer_fsm/conveyor_emit_gate/`：只读早吐与动作整令缓冲校验裁决门控
- `src/silo_transfer_fsm/overload_quarantine/`：异常帧隔离台账与字节级帧边界重同步
- `src/silo_transfer_fsm/silo_schedule_wal/`：SQLite WAL 仓容水位投影、策略版本与幂等账本
- `src/silo_transfer_fsm/coordinator.py`：端到端流式编排与策略版本传播协调器
- `src/silo_transfer_fsm/cli.py` / `http_api.py`：CLI 子命令与标准库 `ThreadingHTTPServer` 服务

## 快速运行

```bash
# 运行全部单元测试（使用临时目录，兼容只读源码挂载）
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_*.py" -v

# 演示端到端倒仓流式解析、防混与超载闸控
PYTHONPATH=src python3 -m silo_transfer_fsm.cli demo

# 吞吐、P95 时延与峰值内存基准测试（计时趟次不含 tracemalloc 扰动，内存单独插桩）
PYTHONPATH=src python3 -m silo_transfer_fsm.cli bench --items 600

# 多班次并发压测（8 班次 x 200 帧，整包/随机切分/单字节可选）
PYTHONPATH=src python3 -m silo_transfer_fsm.cli bench-concurrent --workers 8 --per-worker 200 --chunk whole

# 随机切分等价性与畸形字节流对抗测试
PYTHONPATH=src python3 -m silo_transfer_fsm.cli fuzz --seed 42 --iterations 40

# 启动 HTTP API 服务（默认 0.0.0.0:8000）
PYTHONPATH=src python3 -m silo_transfer_fsm.cli serve --host 0.0.0.0 --port 8000
```

## 容器部署

```bash
docker compose up -d --build
curl -fsS http://127.0.0.1:18336/healthz
curl -fsS http://127.0.0.1:18336/routes
```

详细架构与接口规范见 `docs/DESIGN.md` 与 `docs/SPEC.md`。
