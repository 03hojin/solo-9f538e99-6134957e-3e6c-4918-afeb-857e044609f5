# 分区盘演练 API（FastAPI + SQLite）

模拟一个 **4 物理区 / 3 逻辑组** 的 append-only 分区盘，支持按块号读写定长数据、
查看物理槽位占用，并内置满区搬迁（compaction）、**跨两组原子成对覆盖（pair swap）**
与崩溃恢复。交互式文档：服务启动后访问 `http://localhost:8000/docs`（Swagger UI）。

## 1. 物理布局与规则

| 角色 | 数量 | 说明 |
| --- | --- | --- |
| 物理区 region | 4 | 大小相同，每区 `SLOTS_PER_REGION` 个定长槽位 |
| 逻辑组 group | 3 | 组号 `0..2`，每组固定块号 `0..SLOTS_PER_REGION-1`，各占一个 active 区 |
| 搬迁备用区 spare | 1 | 初始为空，满区搬迁时作为目标区 |

核心规则（与题目一一对应）：

1. **尾部追加**：写入只向本组 active 区的下一个空槽位 INSERT，物理槽位永不原地更新；
   读取取 `(组, 块)` 序列号最大的记录，因此覆盖写 = 追加一条新版本。
2. **整区重置才释放槽位**：搬迁收尾时对源区 `DELETE` 全部记录并翻转为 spare，
   槽位计数归零；此外没有任何回收路径（`/admin` 仅供演练）。
3. **满区覆盖也能写入**：active 区满后再写（即使区内全是有效块），系统把 spare
   区切成搬迁目标，**触发写入的新值第一个落盘**，再逐块拷贝源区有效块的最新版本，
   最后整区重置源区。搬迁完成后新区 active、源区 spare，始终保持一个空区。
4. **搬迁不阻塞读、不阻塞其他组**：搬迁分多步执行，每步一个独立事务并提交，
   步间释放写锁。已落盘的块立即可读；其他组在自己的槽位未满时照常写入。
   本组在搬迁期间写入返回 `503 + Retry-After`，客户端重试即可。
5. **崩溃安全**：
   - 每一步搬迁都已 `COMMIT`，停机不丢已确认写入，重启后仍可读到新值；
   - 未完成的搬迁状态持久化在 `migration` 表，重启后可 `POST /migrations/resume`
     幂等续跑（重复执行已完成的步骤不会产生重复槽位）；
   - 若恰好停在 finalize 事务中途（源记录已删、状态未翻转），启动时 `recover()`
     自动补完。

### 区状态机

```
unused ──首次写入──▶ active ──启动搬迁──▶ migrating_src（冻结只读）
                                   ▲              │ 拷贝完成
spare ◀────整区重置（释放全部槽位）──────────────┘
spare ──启动搬迁──▶ migrating（目标区，pending 先落盘）──完成──▶ active
```

成对覆盖另有两个临时状态：`pair_src`（源区冻结）与 `pair_dst`（正在落位的新区）。

## 2. 成对覆盖与成对读取（pair swap）

一次成对覆盖同时改写 **不同两组** 的两个已有块，并保证两者的新旧切换是原子的。

### 生效边界与读取语义

- **生效在开始的那一刻**：`PUT /pairs/swap` 的第一个事务把两个新值一起写进
  `pair_swap` 行并提交。提交之前，成对读取看到两个旧值；提交之后，两个新值
  同时可见。**不会出现一新一旧**。
- **已生效但尚未落位**：此时单块读取返回新值，但 `region_id`、`slot_index`、
  `seq` 为空，`staged=true`；成对读取同样返回两个新值。落位进度通过
  `GET /pairs` 观察（`staged_blocks` ≤ 2）。
- **单块读取遵守同一边界**：取值只看“是否已生效”，不看落在哪个物理位置。
- **落位完成后**（`rotate_a=2` 且 `rotate_b=2`，暂存正文清空）才读物理记录。
- **暂存正文上限**：四个物理区之外持久化的正文只有 `pair_swap.data_a` /
  `data_b` 两块；每块落位的同一事务里会把对应暂存清空，因此任何时刻 ≤ 2 块。

### 单 spare 下的顺序轮转

两组都可以写满有效块，而全盘只有 **一个** spare 区。落位按固定顺序进行：

1. `A` 的 pending 新值写入 spare（`spare`→`pair_dst`），A 组旧区冻结为 `pair_src`；
2. 逐块把 A 旧区每个逻辑块的最新版本拷入目标区；
3. A 旧区整区重置、**变成新的空区**；目标区转为 A 的 active；同一个空区转作
   B 的落位目标；
4. 对 B 重复 1–3。B 的源区重置后成为 spare，B 的目标区转正。

因此只在第 4 步提交成功后才响应 200：此时两块都已落位，且确实腾出一个空区。

### 并发与错误码

| 场景 | 行为 |
| --- | --- |
| 已有搬迁或成对覆盖进行中，再发起成对覆盖 | `409` |
| 成对覆盖进行中，再发起普通满区搬迁 | `409`（同一把互斥） |
| 参与组普通写 | `503 + Retry-After: 1` |
| 第三组普通写 | 有自己的 active/unused 区即照常 `200`；满区才 503 |
| 覆盖期间的读（单块 / 成对） | 照常进行，不被落位阻塞 |
| 参与块尚无数据 / 同组 / 长度非法 | `404` / `422` / `400` |

### 崩溃与续跑

`pair_swap` 行、两个新值、两侧区状态、`rotate_a/rotate_b` 都是持久化的
SQLite 数据。停在任意一步后，用 **同一 SQLite 卷** 重启：

- 已生效的新值立刻可读（未落位的块 `staged=true`、物理位置为空）；
- `POST /pairs/resume` 幂等续跑落位，直到腾出空区；
- 每一步都是独立事务、提交即持久化；重放不会重复占槽（按目标区已有块号判断）。

## 3. API 一览

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/config` | 布局参数（区数、组数、每区槽位、定长块大小） |
| GET | `/health` | 健康检查（Docker healthcheck 使用） |
| GET | `/groups/{gid}/blocks/{bid}` | 按组号+块号读取最新值（base64 + ASCII；未落位时物理位置为空） |
| PUT | `/groups/{gid}/blocks/{bid}` | 写入定长数据；满区自动触发整区搬迁 |
| GET | `/pairs/read` | **成对读取**两个块（同一快照，只可能两旧或两新） |
| PUT | `/pairs/swap` | **成对覆盖**两个已有块；两块落位且腾出空区后才返回 200 |
| GET | `/pairs` | 当前成对覆盖进度（无覆盖时 `in_progress=false`） |
| POST | `/pairs/resume` | 重启后续跑未完成的成对覆盖落位 |
| GET | `/regions` | 各物理区状态与槽位占用（used/free/有效块数） |
| GET | `/regions/{rid}` | 某物理区每个槽位的实际内容 |
| GET | `/migrations` | 当前搬迁进度（无搬迁时 `in_progress=false`） |
| POST | `/migrations/resume` | 重启后续跑中断的搬迁 |
| POST | `/admin/regions/{rid}/reset` | 【演练】整区重置回收为 spare |
| POST | `/admin/reset-all` | 【演练】清空全部数据 |

成对读取查询参数：`group_a, block_a, group_b, block_b`（必须来自不同组、不同块）。

写入请求体（二选一）：

```json
{ "data": "abcdefgh" }
```
```json
{ "data_base64": "AAECAwQFBgcICQ==" }
```

成对覆盖请求体：

```json
{
  "group_a": 0, "block_a": 1, "data_a": "XXXXXXXX",
  "group_b": 1, "block_b": 2, "data_b": "YYYYYYYY"
}
```

### 响应约定

- `200` 写入成功（普通追加 `status=written`，触发搬迁 `status=migrated`，
  成对覆盖完成 `status=completed`）
- `400` 数据长度不符 / base64 非法 / 两个字段同时出现
- `404` 逻辑块尚无数据（含成对覆盖的参与块）
- `422` 组号、块号、区号越界；成对操作选了同组/同块
- `409` 存储冲突（已有搬迁或成对覆盖进行中）
- `503` 本组搬迁/覆盖中暂无 active 区，或 spare 被占用；带 `Retry-After: 1`

## 4. docker compose 启动

```bash
docker compose up --build
# 打开 http://localhost:8000/docs
```

数据落在命名卷 `partition-data`（容器内 `/data/partition.db`），容器重建后数据保留。
环境变量（见 `docker-compose.yml`）：

| 变量 | 默认值 | 说明 |
| --- | --- | --- |
| `SLOTS_PER_REGION` | 8 | 每个物理区槽位数（= 每组块数） |
| `BLOCK_SIZE` | 16 | 每条块数据的固定字节数 |
| `DB_PATH` | /data/partition.db | SQLite 文件路径 |
| `MIGRATION_STEP_DELAY` | 0.05 | 搬迁步间延迟秒数，便于在 /docs 观察半搬迁；设 0 全速 |
| `ENABLE_ADMIN` | 1 | 置 0 关闭管理接口 |

不用 Docker 时：

```bash
pip install -r requirements.txt
uvicorn --factory app.main:create_app --host 0.0.0.0 --port 8000
```

## 5. 快速演练（/docs 或 curl）

```bash
# 1. 写满组0（默认每区 8 槽，这里用 SLOTS_PER_REGION=3 演示）
for i in 0 1 2; do
  curl -X PUT localhost:8000/groups/0/blocks/$i \
       -H 'Content-Type: application/json' -d '{"data":"aaaaaaaa"}'
done

# 2. 查看槽位占用：区1 used=3 free=0
curl localhost:8000/regions

# 3. 覆盖满区的块 0 -> 自动搬迁，返回 status=migrated
curl -X PUT localhost:8000/groups/0/blocks/0 \
     -H 'Content-Type: application/json' -d '{"data":"zzzzzzzz"}'

# 4. 搬迁后：新区 active 且只含有效块，旧区整区重置为 spare（used=0）
curl localhost:8000/regions
curl localhost:8000/groups/0/blocks/0     # 读到 zzzzzzzz
```

### 满区成对覆盖演练

```bash
# 组0、组1 都写满（每区 3 块全是有效块），全盘仍只有 1 个 spare
for g in 0 1; do for i in 0 1 2; do
  curl -X PUT localhost:8000/groups/$g/blocks/$i \
       -H 'Content-Type: application/json' -d "{\"data\":\"gggggggg\"}"
done; done

# 成对覆盖：两块同时生效，单 spare 顺序轮转，落位完成才返回 200
curl -X PUT localhost:8000/pairs/swap -H 'Content-Type: application/json' \
  -d '{"group_a":0,"block_a":1,"data_a":"XXXXXXXX",
       "group_b":1,"block_b":2,"data_b":"YYYYYYYY"}'

# 成对读取：同一快照，只可能两旧或两新
curl 'localhost:8000/pairs/read?group_a=0&block_a=1&group_b=1&block_b=2'
```

## 6. 崩溃恢复演练

```bash
# 制造半搬迁（只跑第一步就退出）
python - <<'PY'
from app.store import PartitionStore
s = PartitionStore("/data/partition.db", 3, 8)
for b in range(3): s.try_write(0, b, b"a"*8)
s.start_migration(0, 0, b"z"*8)
print(s.migration_step())   # pending 新值已落盘并 COMMIT
s.close()                   # 模拟停机
PY

# 重启服务：新值仍可读，搬迁显示 in_progress=true
curl localhost:8000/groups/0/blocks/0
curl localhost:8000/migrations

# 续跑（也可直接重试原覆盖写入，接口会引导重试）
curl -X POST localhost:8000/migrations/resume
```

## 7. 存储设计要点

- **WAL + `synchronous=FULL` + `BEGIN IMMEDIATE`**：每步搬迁/落位独立事务，提交即持久化。
- `records` 表只增不改；`(group_id, block_id, seq)` 索引保证读路径取最新版本。
- `migration` 单行表记录源/目标区、触发写入（pending）及拷贝进度；
  续跑时用“目标区已有的块号集合”判断进度，天然幂等。
- `pair_swap` 单行表是成对覆盖的提交点和进度表：`data_a/data_b` 是四个物理区
  之外仅有的持久化正文（≤2 块），并保存两侧源/目标区、阶段与 `rotate_a/b`。
- 暂存正文的生命周期与落位原子绑定：pending 落位和 `data_* = NULL` 在同一事务，
  读路径因此不会出现“暂存已清、物理未到”的空窗。
- 应用层单把 `asyncio.Lock` 串行化写操作；读不加锁，步间让出事件循环。
  存储层另有可重入的进程内锁，保证同一 SQLite 连接上的复合操作不被语句插队。

## 8. 测试

```bash
pip install -r requirements-dev.txt
pytest -q
```

覆盖：append-only 不原地更新、定长校验、满区搬迁（全有效块/含历史版本）、
每一步停机后的重启恢复、finalize 中途崩溃自愈、停机后重试覆盖、
搬迁中其他组可写与本组 503、spare 占用约束、管理接口与全部 HTTP 校验；
成对覆盖：两组满区仅靠单 spare、每一步两旧/两新不变、暂存正文 ≤2 块、
并发成对读取无混合、409/503 冲突、每步停机后续跑、沿原 SQLite 卷重启续跑。
