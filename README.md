# Clark — 剪辑对时服务

用打板记录把各机位素材的本地帧换算到主时间线。FastAPI + SQLite，Docker Compose 启动，`/docs` 交互演示。

## 启动

```bash
docker compose up --build
```

打开 <http://localhost:8000/docs>。数据落在命名卷 `sync-data` 的 `/data/sync.db`，容器重启后保留；重建数据用 `docker compose down -v`。

本机不装 Docker 时也可以直接跑：

```bash
python3 -m venv .venv && . .venv/bin/activate
pip install -r requirements-dev.txt
uvicorn app.main:app --port 8000
```

## 规则

* 每条打板记录写同一拍在两条素材里的帧号：`frame_a + offset_a == frame_b + offset_b`。
* 主素材固定偏移 0，**主素材首帧为第 0 帧**。每条素材的偏移就是 `master_frame = local_frame + offset`。
* 素材必须与主素材同帧率；不同帧率在登记和提交批次时都返回 `422 fps_mismatch`。偏移一律以整帧计算，不做小数换算。
* 打板记录连成的路径决定偏移。若两条对时路径给出不同偏移，整批退回：`409 sync_conflict`，返回冲突记录编号、两条路径的编号和帧差（帧差的绝对值）。
* 一个批次同时可含 `upserts`（按 `record_number` 新增或改写）和 `deletes`（按编号删除），先删后改，按整批结果做分析；要么整批落库并生效，要么一条不留。
* 核对期间用 `apply=false` 暂存（同一时间只允许一个待审批次）。待审批次不影响查询：查询仍用已生效记录。`POST /batches/{id}/apply` 生效后，新查询按整批改后的记录换算；`/cancel` 丢弃。
* **并发发布（两位场记同时改板）**：`apply=true` 的批次先在无锁读快照上并行核对；发布时在 `BEGIN IMMEDIATE` 写事务内把本批增量（`upserts`/`deletes`）按**当前最新生效表重新合并并整批重核**，再分配版号、落库、切换 `published_revision`。因此两笔都成功时，后发布的一批保留前一批已写入且本批未改的记录（按 `record_number` 的增量合并，同号以本批值为准）；若重核发现对时矛盾，仍返回原格式 `409 sync_conflict`（冲突打板编号、两条路径编号与帧差），整批回滚、不留批次行。批次记录新增 `base_revision`（提交核对时的生效版号），生效响应新增 `base_revision`/`rebased`。
* **批准/撤销竞争**：`/apply` 与 `/cancel` 都用条件更新 `UPDATE batches ... WHERE id=? AND status='pending'` 做 CAS；先提交入账的一笔把批次翻到 `applied`/`cancelled`，另一笔 `rowcount=0` 返回 `409 batch_not_pending`（载荷带当前 `status`）。撤销成功后的迟到批准不会再发布；批准成功后的迟到撤销同样被拒。
* **查询快照一致性**：帧查询在单个 `BEGIN` 读快照内读取版号、生效记录与主素材，响应里的 `revision` 必定是推导出 `offset_frames` 与 `sync_path_record_numbers` 的那张生效表；发布与查帧并发也不会拼到两个版号的表。
* 生效后若某素材连不到主素材，查询返回 `409 asset_not_aligned`（`reason` 为 `no_path_to_master` 或 `master_not_registered`），响应里附带仍在对齐的素材偏移，方便排查。
* 各素材首帧相对主素材落在哪个位置不固定：偏移为正时，素材前面有一段主时间线在它之前；算出的主帧为负会返回 `422 frame_before_master_start`。

## 接口

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| POST | `/assets` | 登记素材（`is_master` 只能一个，其余必须同帧率） |
| GET | `/assets` | 列出素材 |
| POST | `/batches?apply=true\|false` | 提交打板批次；`true` 立即生效（201），`false` 暂存待审（200） |
| GET | `/batches/current` | 当前生效版本 / 待审版本与记录数 |
| GET | `/batches/{id}` | 批次的操作与整批记录 |
| POST | `/batches/{id}/apply` | 待审批次生效（整批原子切换） |
| POST | `/batches/{id}/cancel` | 丢弃待审批次 |
| GET | `/records` | 查询实际使用的已生效打板记录 |
| GET | `/assets/{id}/frames/{local_frame}` | 查询素材本地帧在主时间线的帧号 |
| GET | `/assets/{id}/offsets` | 该素材的偏移与对时路径 |
| GET | `/health` | 健康检查 |

请求示例（`/docs` 里可直接点 Try it out）：

```json
POST /batches?apply=true
{
  "upserts": [
    {"record_number": "C01", "asset_a_id": 1, "frame_a": 100, "asset_b_id": 2, "frame_b": 40},
    {"record_number": "C02", "asset_a_id": 2, "frame_a": 300, "asset_b_id": 3, "frame_b": 250}
  ],
  "deletes": ["OLD-07"]
}
```

## 测试

```bash
pip install -r requirements-dev.txt
pytest -q
```

Docker 里跑（不装本机 Python 依赖）：

```bash
docker compose run --rm --no-deps -v "$PWD:/src:ro" -w /src \
  sync sh -c "pip install -q -r requirements-dev.txt && pytest -q"
```

`tests/test_api.py` 覆盖：主素材首帧为 0、单跳/两跳偏移、矛盾批次整批退回且不落库、待审批次期间用旧记录查询、生效后按新记录换算、撤掉打板后丢失对齐并报 `asset_not_aligned`、帧率不符（含 23.976）、第二个主素材、帧越界/负主帧/小数帧、冗余但一致的打板记录放行、同一时间只允许一个待审批次、`/docs` 与 OpenAPI 可生成。

`tests/test_publish_flow.py` 额外覆盖本次发布流程修复（8 个用例）：

* 6 个并发直接批次交错提交，全部成功且最终表保留全部记录（无丢失更新）；
* 用 `analyze` 屏障把两个前置核对强制压在同一旧版表上，验证提交时按新表重基合并；
* 撤销后迟到 `apply` 返回 `409 batch_not_pending` 且版号/记录不变；
* 12 轮真实线程内 apply/cancel 竞争，每轮恰有一笔成功、状态与偏移自洽；
* apply 先入账后迟到 cancel 被拒（对称顺序）；
* 发布风暴 + 3 路查帧（240 个回答），逐个用 SQLite 复核回答的偏移/路径与所报 `revision` 的表完全一致；
* 重基后新产生的对时矛盾按原格式报编号与 60 帧差，败方整批回滚无批次行；
* 旧版 SQLite 卷（无 `base_revision` 列）启动时自动 `ALTER TABLE` 迁移且数据/查询可用。

`tests/conftest.py` 把仓库根加入 `sys.path`，所以除 `python -m pytest -q` 外，文档里的 `pytest -q` 控制台命令也能直接跑。

## 并发场景的 live 实测脚本

不起 Docker 也可以用本机 venv 跑真实 HTTP（与镜像相同的 uvicorn 启动命令）：

```bash
# 单个场景：脚本会自行启动/停止一个 uvicorn，使用全新临时 SQLite
scripts/run_live_scenario.sh interleave   8011 /tmp/live/interleave.db /workspace
scripts/run_live_scenario.sh cancel_race  8012 /tmp/live/cancel_race.db  /workspace
scripts/run_live_scenario.sh storm        8013 /tmp/live/storm.db        /workspace
scripts/run_live_scenario.sh rebase_conflict 8014 /tmp/live/conflict.db  /workspace
# 也可以对已运行的服务直接跑客户端：
CLARK_DB_PATH=/data/sync.db python scripts/verify_scenarios.py http://localhost:8000 all
```

`verify_scenarios.py` 是纯 HTTP 客户端（`httpx`），可对修复前后的代码分别跑同一套场景做对比；`storm` 场景在设置 `CLARK_DB_PATH` 时还会直连 SQLite 逐条核对版号一致性。修复前代码的对照结果见 `FIX_REPORT.md`。
