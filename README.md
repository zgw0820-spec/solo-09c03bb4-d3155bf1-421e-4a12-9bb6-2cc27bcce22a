# 开环压测 API

FastAPI 实现的开环（open-loop）压测服务：请求按计划到达时刻发出，不因上一笔
响应慢而自动减速。用于区分网关换版前的两类超时：

* **排队超时** (`queue_timeout`)：期限（从计划到达时刻起算）到期时 HTTP 调用
  还没真正开始。请求直接跳过、永不发出，不计入已发送/在途，也不占在途名额。
* **响应超时** (`response_timeout`)：HTTP 调用已经开始，但到期限时调用尚未结束。
  该调用不被取消，继续占用在途名额；直到它真正结束后才释放名额。是否按时按
  **调用真实结束时刻与计划期限**比较判定，与记账协程何时更新统计无关。

另有两类终态：**按时响应** (`on_time`，HTTP 2xx 且在期限内结束) 与 **调用失败**
(`failed`，连接/协议错误或非 2xx)。每笔请求只计入上述四类中的一类，忙时事件循环
卡顿也不会让迟到的响应被算成按时。

## 跑起来

```bash
docker compose up --build
```

* 压测 API：<http://localhost:8000>（文档 `/docs`）
* 本地目标服务：<http://localhost:8001>，响应耗时按请求序号可配置

## API

### 启动一次压测

```bash
curl -s -X POST localhost:8000/runs -H 'content-type: application/json' -d '{
  "rps": 20,
  "total": 40,
  "max_in_flight": 5,
  "timeout_ms": 300,
  "path": "/work"
}'
```

字段：`rps` 每秒请求数；`total` 总笔数；`max_in_flight` 在途上限；`timeout_ms`
单笔时限（从**计划到达时刻**起算）；`path` 目标路径。返回 202 与本次 `run_id`。
已有运行中的压测时返回 409；参数越界返回 422。

### 运行中查询累计数

```bash
curl -s localhost:8000/runs/<run_id> | python3 -m json.tool
```

关键字段：

| 字段 | 含义 |
| --- | --- |
| `state` | `running` / `completed` / `cancelled` / `failed` |
| `in_flight` | 当前已真正开始 HTTP 调用、尚未结束的调用数（含已判超时但仍在跑的） |
| `queued` | 当前尚未开始调用的请求数（队列中 + 已预留名额但调用尚未起跑） |
| `scheduled` / `sent` | 已按计划到达的笔数 / 实际开始 HTTP 调用的笔数 |
| `on_time` | 按时响应数 |
| `queue_timeout` | 排队超时数（从未发出） |
| `response_timeout` | 已发出但未按时响应数 |
| `failed` | 调用失败数 |
| `accounted` | 以上四类之和（每笔只计一次） |
| `elapsed_ms` | 从压测开始到当前（或结束）的毫秒数 |

### 提前停止

```bash
curl -s -X POST localhost:8000/runs/<run_id>/cancel
```

### 列出已保留的压测（内存中保留最近 50 次）

```bash
curl -s localhost:8000/runs
```

## 按请求序号设置目标服务耗时

目标服务读取请求头 `X-Load-Seq`（也支持 `?seq=` 手工调用）选择耗时：

```bash
# 默认 20ms；序号 3 慢 800ms（制造响应超时）；序号 10、11 返回 503
curl -s -X POST localhost:8001/admin/config -H 'content-type: application/json' -d '{
  "default_ms": 20,
  "seq_delays_ms": {"3": 800},
  "fail_seqs": [10, 11],
  "fail_status": 503
}'
```

配置为部分更新，未给出的字段保持原值。查看当前配置：`curl localhost:8001/admin/config`。

## 边界行为

* 单笔期限一律从**计划到达时刻**（`开始时刻 + 序号 / rps`）起算，与实际发送
  时刻无关。事件循环繁忙时，调用协程可能在期限过后才第一次运行：这类请求直接
  计 `queue_timeout`，HTTP 调用不会发出。
* 只有 HTTP 调用真正开始的请求才计入 `sent` 与 `in_flight`；在途名额仍受
  `max_in_flight` 上限约束，被跳过的请求会立即归还预留名额。
* 同一时刻只允许一次压测，重复启动返回 409，避免两轮互相争抢带宽。
* 已发出且判为响应超时的调用会继续占用在途名额；仅当它持续超过
  `LOADGEN_MAX_CALL_MS`（默认 60000）的安全上限时才被强制取消并释放名额，
  防止死连接永久占位。该值可经环境变量调整，`timeout_ms` 不得超过它。
* 按时与否以调用的**真实结束时刻**对照计划期限判定：期限内结束的即使统计更新
  较晚仍计 `on_time`/`failed`，期限后结束的即使回调延迟也计 `response_timeout`。
* 非 2xx 响应与连接/协议错误都计为 `failed`，不计入两种超时。
* 计划到达时刻按 `开始时刻 + 序号 / rps` 计算；调度协程会因事件循环繁忙而
  略有漂移，但不会因响应慢而放慢发送节奏（开环）。

## 可试跑的完整例子

```bash
# 1. 让序号 3 的目标响应耗时 800ms，其余 20ms，序号 10/11 返回 503
curl -s -X POST localhost:8001/admin/config -H 'content-type: application/json' \
  -d '{"default_ms": 20, "seq_delays_ms": {"3": 800}, "fail_seqs": [10, 11]}'

# 2. 每秒 10 笔、共 12 笔、在途上限 1、单笔时限 300ms
RUN=$(curl -s -X POST localhost:8000/runs -H 'content-type: application/json' \
  -d '{"rps": 10, "total": 12, "max_in_flight": 1, "timeout_ms": 300}' \
  | python3 -c 'import json,sys; print(json.load(sys.stdin)["run_id"])')

# 3. 轮询直至完成
while :; do
  S=$(curl -s localhost:8000/runs/$RUN)
  echo "$S"
  echo "$S" | grep -q '"state": *"completed"' && break
  sleep 0.2
done
```

预期：序号 3 计 `response_timeout` 并占住名额到 800ms，其间到达的若干笔因排队
超期计 `queue_timeout`；序号 10、11 计 `failed`；其余 `on_time`；
`on_time + queue_timeout + response_timeout + failed == 12`。

## 本地自测（不经 Docker）

```bash
python3 -m venv .venv && .venv/bin/pip install -r requirements.txt pytest
.venv/bin/python -m pytest tests -q
```

`tests/test_api.py` 用注入的 `httpx` transport 覆盖按时、两类超时、调用失败、
FIFO 发送、过期跳过、繁忙事件循环下的迟到响应/延迟记账、并发冲突、取消等场景。
`scripts/selftest.sh` 会在本地起两个服务并跑一次端到端压测。
