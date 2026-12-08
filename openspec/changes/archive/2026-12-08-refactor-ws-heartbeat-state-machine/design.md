## Context

参见 `proposal.md` 与 [phase4-ws-recovery-simplification-and-heartbeat-fix.md](../../../docs/design/performance/phase4-ws-recovery-simplification-and-heartbeat-fix.md)。当前 `RoomSocketHandler.Connection` 中的 4 个心跳布尔字段均受 `connection.lock` 保护，在巡检线程（`maintainReadyLocked`）、写出虚拟线程（`writeLoop`）和 Tomcat 回调线程（`handlePongMessage`）之间流转。

## Goals / Non-Goals

**Goals:**
- 用单一显式枚举 `HeartbeatState { IDLE, DUE, SENDING, SENDING_ACKED, AWAITING_PONG }` 替代 4 个零散 `boolean` 字段，从类型层面消除非法组合状态。
- 保证全部现有心跳行为（`Ping` 优先插队、实际写出完成后再计 10s 超时、`Pong` 早于 `sendMessage` 返回不触发假超时、关闭与就绪复位）100% 等价不变。

**Non-Goals:**
- 不改动心跳间隔（20s）、超时阈值（10s）、关闭码（`SESSION_NOT_RELIABLE`）或外部 WebSocket 协议。
- 不改变 `connection.lock` 锁粒度及无锁网络写出结构。

## Decisions

1. **采用 5 态显式枚举 `HeartbeatState` 替代 4 个 `boolean`**
   - **状态定义**：`IDLE`（空闲计时）→ `DUE`（待插队发出）→ `SENDING`（锁外写出在途）→ `SENDING_ACKED`（写出返回前已收到 `Pong`） / `AWAITING_PONG`（写出完成等待 `Pong`）。
   - **替代方案对比**：若直接移除 `SENDING` / `SENDING_ACKED` 改为在 `sendMessage` 前即进入 `AWAITING_PONG`，虽可缩减为 3 态并省去一次加锁，但会把阻塞写耗时计入 10s 超时且破坏既有 OpenSpec 契约与 H2 竞态测试。保留 5 态枚举兼顾极简可读性与零行为回退。
2. **明确各方法状态迁移与闭合保护**
   - `readyLocked` / `closeLocked`：统一复位为 `IDLE`（`readyLocked` 同时刷新 `lastActivityAt`）。
   - `maintainReadyLocked`：`AWAITING_PONG` 超时关闭；`IDLE` 满间隔切 `DUE` 并 `notEmpty.signal()`。
   - `writeLoop`：等待条件检查 `!(connection.state != State.CLOSED && connection.heartbeat == HeartbeatState.DUE)`；出队前 `DUE -> SENDING`；锁外 `sendMessage(Ping)` 返回后二次持锁，`SENDING_ACKED -> IDLE`（刷新 `lastActivityAt`），`SENDING -> AWAITING_PONG`（记录 `pingSentAt`）。
   - `handlePongMessage`：在 `state != CLOSED` 下，`SENDING -> SENDING_ACKED`，其余状态复位为 `IDLE`，并刷新 `lastActivityAt`。

## Risks / Trade-offs

- [并发状态迁移遗漏边界] → 全部迁移严格在 `connection.lock` 内执行，且 `writeLoop` 二次拿锁时显式按 `SENDING_ACKED` / `SENDING` 分支校验（若期间连接已关闭复位为 `IDLE` 则不覆盖），并由既有 `RoomSocketHandlerTest` 中 H1 / H2 / H3 单测全量回归验证。
