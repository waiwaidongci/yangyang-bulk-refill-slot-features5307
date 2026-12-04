# 换表切换与待确认单对账

补给站更换流量计期间，旧设备（分升，单位合同 `contract=1`）与新设备（毫升，
`contract=2`）会同时报数。本页说明服务在该窗口内的收数、切换与订单对账语义。
所有操作仍走统一的 `POST /v1/actions/{action}` 与 CLI 子命令，仅依赖标准库。

## 收数与排序的边界

- `record-signal` 会收下两代设备的读数：观测主体只要出现在该 `key` 的**任一已暂存或
  已发布目录快照**中、且站点身份一致，即按自然键去重落库；完全未知的设备仍返回
  `404 station_missing`，站点不匹配返回 `409 station_reassigned`，不支持的单位合同
  （`contract` 非 1/2）返回 `422`。
- 排序（`rank-refill-slots`）只遍历**当前在用目录**的候选设备。旧目录里的设备即使
  持续上报，也不会进入新目录的名次；其读数仍可通过 `signal-diagnostics`、
  `signal-export` 与观测表回读。

## 原子切换：目录与读数规则一起发布

先用既有的 `stage-catalog` / `stage-policy` 暂存并校验两代内容，然后调用：

```sh
python3 -m service --db state/demo.sqlite3 switch-meter --json '{
  "key": "main",
  "time": 200,
  "reason": "replace north meter",
  "catalog": {"revision": 2, "generation": 1},
  "policy":  {"revision": 2, "generation": 1}
}'
```

- `generation` 是**切换前**的当前发布代（乐观并发），`revision` 是要激活的暂存版本。
  也接受扁平字段 `catalog_revision/catalog_generation/policy_revision/policy_generation`
  以及别名动作 `meter-switch`、`switch-catalog-policy`、`publish-meter-switch` 等。
- 目录发布、规则发布与订单对账在**同一个写事务**（`BEGIN IMMEDIATE`）内提交。任一侧
  发布失败（代漂移 `409 release_changed`、版本缺失 `404`、参数非法 `422`）都会整体
  回滚：发布指针仍指旧目录与旧规则，随后的 `rank-refill-slots` 与切换前完全一致
  （“任一发布失败就照旧推荐”），失败动作不写审计。
- 成功响应包含 `catalog` / `policy` 的新发布引用（含 `generation`、`revision`、
  `fingerprint`）以及 `reconciliation` 对账报告。

## 待确认单复算与撤单

每次 `rank-refill-slots` 交付的推荐回执（`decision` id）同时登记一张
`refill_order` 待确认单（状态 `pending`），保存原始请求与当时首选档快照
（名次第一的 `id` 与可取量 `serving_ml`）。

切换事务在发布新目录/新规则后，对所有 `pending` 单：

1. 用**已提交的读数**，按该单**原查询时点**（订单的 `created`，即排名请求的
   `time`）调用同一套评分复算；事件时间晚于原查询时点的读数仍被点时间窗口排除。
2. 比较复算首选档与原始首选档，只看两项：
   - 首选设备 `id` 变了（含首选消失）→ `top_changed` / `top_lost`，撤单；
   - 首选 `id` 不变但可取量 `serving_ml` 变了 → `available_changed`，撤单；
   - 两者都没变 → 保留 `pending`，记录 `verdict=unchanged` 与核对时的发布代，
     可照常确认（即使引用的来源代已经移动，旧的 `stale_decision` 拦截对这类单放行）。
3. 撤单把订单置为 `canceled`，写入原因、复算快照与 `order_event`，并在既有
   `disposition` 表留 `canceled` 终态。**之后再把目录/规则切回旧版本（发布代继续
   递增、指回旧 revision）不会恢复已撤单**——对账只处理当时仍 `pending` 的单。

## 确认与并发

- 确认：`confirm-order`（别名 `order-confirm`、`confirm-decision`），载荷
  `{"decision": "...", "time": 201, "note": "..."}`。成功返回 `confirmed: true` 与
  `state: "confirmed"`，并镜像为既有处置 `reserved`；重复确认幂等返回
  `confirmed: false`。对已撤单确认返回 `409 order_canceled`；对已确认单重复确认
  幂等。
- 也可以继续用 `close-decision`（`state="reserved"`）确认：它与订单账本共享状态机，
  撤单后调用会得到 `409 order_canceled`，未变单在来源移动后仍可确认。
- 切换与确认都是带 `BEGIN IMMEDIATE` 的完整事务，SQLite 写锁把二者串行化，条件更新
  保证**先办成的有效**：确认先提交则订单变 `confirmed`，切换对账跳过它
  （报告 `settled` 中可见）；切换先提交且判定变化则订单 `canceled`，后到的确认
  收到 `409`。多线程压测下两种次序都成立，且不会出现双终态。
- 另有 `cancel-order`（操作员主动撤单）、`inspect-order`（订单状态、原始首选、
  核对结论与事件流）、`list-orders`（按 key/状态列出）与 `reconcile-orders`
  （对当前在用来源重跑对账）。

## 原推荐始终可回读

推荐回执正文在 `delivered_decision.body` 中不可变保存，包含完整名次、每档的
`capacity_ml / serving_ml / source / event` 依据，以及当时的目录/规则发布引用。
切换、撤单、切回都不会改写它：

```sh
python3 -m service --db state/demo.sqlite3 audit --limit 1
python3 -m service --db state/demo.sqlite3 call inspect-decision --json '{"decision":"ms-qty"}'
python3 -m service --db state/demo.sqlite3 call inspect-order   --json '{"decision":"ms-qty"}'
```

`inspect-decision` 响应额外附带 `order` 生命周期视图；`inspect-order` 内嵌
`recommendation` 完整回执。

## 可运行的完整演示

```sh
python3 -m service --db state/meter-switch.sqlite3 demo \
  --scenario fixtures/meter-switch.json
```

该 21 步脚本覆盖：两代单位收数、双单（一变一不变）、原子切换对账、撤单后确认被拒、
未变单确认成功、过期代切换失败回滚、切回旧版本不恢复撤单、订单列表统计。
对应自动化测试见 `tests/test_meter_switch.py`（含 12 轮切换/确认线程竞赛与
8 线程确认单赢家测试）。
