# ETF 现金替代申购 · 清算核定 API

离线 FastAPI + SQLite 服务，用于清算员凭代买成交回报核定 ETF 申购的现金替代退补款。
每场（session）只处理一只成分股。

- 申购单按录入顺序编号（`seq`），记录单号、替代股数、预收款（整数分）。
- 代买成交回报按从 1 起编的流水号录入股数与单价。
- 成交按流水号优先分给申购单，**分满一单再填下一单**；同号重报只算一次；缺号之后的回报先留存，补齐后按序分配。
- 足额即可核定，回执给出「预收款 − 成交成本」的差额（整数分）。
- 重送核定返回原回执。
- 支持更正成交股数或单价：先试算（trial），后落账（commit）。若已核定单会变得不足额或成本有变，退回更正、保留已入账结果。
- 更正试算期间仍可收报、核定；能否写入以**落账那一刻的账面**为准。
- 追加回报只增量分配，不会逐笔重读已核定部分的成交。

---

## 快速启动

```bash
docker compose up --build
# API:      http://127.0.0.1:8000
# OpenAPI:  http://127.0.0.1:8000/docs
# 健康检查: curl http://127.0.0.1:8000/healthz
```

数据落在 compose 命名卷 `settlement-data`（容器内 `/data/settlement.db`），重启不丢。

本地（无 Docker）运行：

```bash
python3 -m venv .venv && . .venv/bin/activate
pip install -r requirements.txt
uvicorn app.main:app --host 127.0.0.1 --port 8000
```

合成请求（标准库，无需额外依赖）：

```bash
python examples/demo.py --base-url http://127.0.0.1:8000
```

测试：

```bash
pip install -r requirements-dev.txt
pytest -q
```

---

## 金额与数量约定

- 所有金额（预收款、单价、成本、差额）一律为**整数分**，线上不出现浮点。
- 股数为整数。
- 成本 = Σ(分配股数 × 该成交流水号的单价)。

---

## 数据模型与规则

### 场次

`POST /sessions` 建一场，绑定一个成分股。同一场次重复建且成分股一致时幂等返回；
成分股不同则 `409 session_conflict`。

### 申购顺序

申购单以首次录入顺序获得 `seq`。相同单号重复录入且数量一致时幂等；数量不一致 `409 order_conflict`。

### 分配不变式

设已核定单集合为 `S`，其余为 `O`。账面始终满足：

> 各有效成交按流水号升序；已分给 `S` 的股数冻结；其余股数按 `O` 的 `seq` 升序分配，分满一单再填下一单。

- **追加回报**：只读新流水号与 `O`，增量写入，**不重读**已核定成交或其分配。
- **新增申购 / 更正**：只重建 `O` 部分的分配，已核定行与其回执原样不动。

### 缺号留存

只接受等于「下一个应处理流水号」的回报。更大的流水号记为 `queued`，不分配；
缺号补齐后，连续排队号按序自动分配并落账。查询接口返回 `next_stream_no` 与 `queued_stream_nos`。

### 同号重报

- 股数、单价完全一致：返回 `200`、`status="duplicate"`，只算一次，账面不变。
- 同号但数字不同：`409 stream_conflict`，提示改用更正接口（避免绕开已核定成本保护）。

### 核定

`POST /sessions/{session}/subscriptions/{order_no}/settle`

- 未足额：`409 insufficient_allocation`，带 `shortfall_qty`。
- 足额：生成回执并冻结该单分配；`difference_cents = prepaid_cents - cost_cents`，
  `direction` 为 `refund`（退）/`supplement`（补）/`even`。
- 重复核定：原样返回首次回执，不生成新版本。

### 更正（试算 → 落账）

1. `POST /sessions/{session}/trades/{stream_no}/corrections`，body 可只给 `qty`、
   只给 `price_cents`，或两者都给（未给字段沿用当前值）。
   - 试算可写：`201`，返回 `correction_id`、目标前后对照、受影响单列表；**不改变账面**。
   - 试算即不可写：`409 correction_rejected`，并记录一条 `rejected` 更正。
2. `POST /sessions/{session}/corrections/{correction_id}/commit`
   - 落账前在**同一个写事务内**重新读取账面并重新判定；期间发生的收报/核定优先。
   - 仍可写：应用到账面，返回 `status="applied"`、`trial_matched`（与实际落账是否一致）。
   - 已变得不可写：`409 correction_rejected`，更正置为 `rejected`，已入账结果保留。
   - 重复提交同一 `correction_id`：幂等返回首次结果（`replayed=true`）。
3. `POST /sessions/{session}/corrections/{correction_id}/discard` 放弃试算。

**可写判定**（以落账时账面为准）：若目标成交已有股数分给已核定单，则

- 单价不得变化（否则改变已核定成本）；
- 更正后股数不得低于已分给已核定单的股数（否则已核定单不足额）。

满足以上条件后，重建 `O` 部分分配；已核定单股数与成本始终冻结。

---

## HTTP 接口一览

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/healthz` | 健康检查 |
| POST | `/sessions` | 建场（`session`, `constituent_code`） |
| GET | `/sessions/{session}` | 全场快照：申购、成交、回执、下一个流水号、排队号 |
| POST | `/sessions/{session}/subscriptions` | 录入申购（`order_no`, `substitute_qty`, `prepaid_cents`） |
| GET | `/sessions/{session}/subscriptions` | 申购列表（按申购顺序） |
| GET | `/sessions/{session}/subscriptions/{order_no}` | 查单：已分股数、成本、分配明细、回执 |
| POST | `/sessions/{session}/subscriptions/{order_no}/settle` | 核定 |
| GET | `/sessions/{session}/subscriptions/{order_no}/receipt` | 取回执 |
| POST | `/sessions/{session}/trades` | 录入成交回报（`stream_no`, `qty`, `price_cents`） |
| GET | `/sessions/{session}/trades` | 成交列表、下一个流水号、排队号 |
| POST | `/sessions/{session}/trades/{stream_no}/corrections` | 更正试算 |
| GET | `/sessions/{session}/corrections` | 更正列表 |
| GET | `/sessions/{session}/corrections/{correction_id}` | 单条更正 |
| POST | `/sessions/{session}/corrections/{correction_id}/commit` | 更正落账 |
| POST | `/sessions/{session}/corrections/{correction_id}/discard` | 放弃试算 |

错误统一为 `{"error": "<code>", "message": "...", "details": {...}}`。

### 回执示例

```json
{
  "session": "S1",
  "order_no": "ORD-1",
  "version": 1,
  "status": "settled",
  "settled_at": "2026-11-30T10:00:00.000Z",
  "substitute_qty": 1000,
  "allocated_qty": 1000,
  "prepaid_cents": 12000000,
  "cost_cents": 11762000,
  "difference_cents": 238000,
  "direction": "refund",
  "allocations": [
    {"stream_no": 1, "qty": 600, "price_cents": 11750, "cost_cents": 7050000},
    {"stream_no": 2, "qty": 400, "price_cents": 11780, "cost_cents": 4712000}
  ]
}
```

---

## 持久化

SQLite（WAL）保存账面、分配、成交版本、回执、更正与事件日志。写操作统一
`BEGIN IMMEDIATE`，多进程/多线程写入由数据库串行化。

---

## 实现说明与边界

- 分配、核定的所有判定都在写事务内进行；更正落账时的判定读取的是**落账时**的账面，
  试算结果只作参考（`trial_matched` 标识试算与实际是否一致）。
- 追加回报的 SQL 语句数不随历史增长（见 `tests/test_service.py` 的语句计数测试）；
  已核定分配行的 `id`/内容在后续追加中保持不变。
- 更正会重建未核定部分的分配，属于非热路径；已核定部分永不重写。
- 今晚交付的范围内未实现：跨场次汇总、鉴权、回执作废/冲正、成交回报的外部对账。
