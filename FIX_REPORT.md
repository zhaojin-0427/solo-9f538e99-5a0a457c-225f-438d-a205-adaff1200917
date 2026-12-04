# Clark 发布流程并发修复报告

任务：两位场记同时改打板记录时，后生效批次会冲掉先前已确认的更正；待审批次撤销成功后迟到的批准仍可能发布它。要求修复发布流程，支持直接发布并行核对、生效表变化后按新表重核（或返回版号重交）、两笔都成功时后批保留前批未改记录、重核矛盾按原格式报编号与帧差整批退回、apply/cancel 只认先入账一笔、查帧的帧号/路径/版号来自同一张生效表；沿用现有接口与 SQLite 卷，Docker Compose 启动，`/docs` 演示；并自测三类交错场景。

## 一、复现到的原始缺陷（修复前实测）

基线代码即仓库 HEAD（`162fd43`，与工作区初始文件逐字节一致，`app/service.py` md5 相同）。24 个既有测试全部通过，但并发路径有三个真实缺陷：

1. **丢失更新（后批冲掉前批）**：`create_batch()` 先在事务外按当前已生效表算出完整候选表 `candidate` 并校验，事务内只复查“是否已有待审批次”，随后把**这份陈旧的整表候选**写入本批 `clap_records` 并把 `published_revision` 指到本批。两个 `apply=true` 请求若都在任一提交前读完旧表，后提交者发布的就是不含前批记录的旧快照整表。
   - 4 线程屏障复现（TestClient）：4 批各加一条一致新记录，全部 201（batch 2–5），最终 `GET /records` 只剩 `['C01', 'N1']`。
   - 真实 uvicorn + 6 线程 live 对照（旧代码）：6 批全 201，最终表 `['C01', 'R3']`，5 条已确认更正被冲掉。

2. **撤销后迟到批准 / apply 与 cancel 竞争**：旧 `apply_pending()`、`cancel_pending()` 都在事务外做 `status == 'pending'` 预检，而真正的状态翻转是无条件 `UPDATE batches SET status=... WHERE id=?`（没有 `AND status='pending'`）。预检与提交之间存在窗口：cancel 先提交后，在途 apply 的 `_publish()` 仍会把状态覆盖成 `applied` 并推进版号；反之亦然。两次动作都可能返回 200，甚至出现“版号指向的批次最后是 cancelled”，使 `published_records` 的 `status='applied'` 连接查不到表。
   - 真实 uvicorn 10 轮 apply/cancel 屏障竞争（旧代码）：**10/10 轮 apply 与 cancel 同时返回 200**；随后脚本读 `/records` 取 `C01` 时遇到空表 `KeyError`（指针已指向 cancelled 批次）。
   - 注：顺序的“先 cancel 再 apply”在旧代码上因事务外预检恰好返回 409；漏洞在预检/提交竞态与无 CAS 守卫。

3. **查帧跨版号拼表**：连接为 `isolation_level=None`（每条 SELECT 独立自动提交事务）。旧 `published_analysis()` 中 `store.published_records()` 内部先读一次 `published_revision` 再按该版号查记录，函数返回前又**新读一次** `published_revision` 作为响应 `revision`；发布恰好在两次读之间提交时，响应的版号与偏移/路径来自不同生效表。
   - 真实 uvicorn 发布风暴（40 次发布 + 3 路×100 查帧）后用 SQLite 逐条复核：旧代码 **300 个回答中有 16 个**的偏移/路径与所报 `revision` 的表不一致；修复后 **0/300**。

## 二、修复内容

保持全部既有 HTTP 接口、请求/响应字段（仅新增可选字段）、SQLite 文件路径（`/data/sync.db` 命名卷 `sync-data`）与 Docker Compose/Dockerfile 不变。

### 1. 增量合并 + 提交时按最新生效表重基（`app/service.py`、`app/store.py`）

- 新增 `merge_records(existing, upserts, deletes, strict_deletes=...)`：统一的“先删后改”增量合并。提交前核对用严格删除（删除不存在的编号仍返回原 `422 unknown_record`）；发布重基用宽容删除（目标已被中间批次删除则视为意图已满足）。
- `create_batch()` 对 `apply=true` 改为两阶段：
  1. **无锁并行核对**：读当前生效表 → 合并出候选 → `validate_candidate()` 全量分析。矛盾即按原格式 `409 sync_conflict` 返回，且此时尚未写任何行（既有矛盾测试行为不变）。并发请求的核对阶段互不持锁，可真正并行。
  2. **短写事务串行发布**（`BEGIN IMMEDIATE`）：复查待审批次 → 在事务内读**最新**版号与生效表 → 把本批 `operations` 增量重新合并到新表 → 整批重核（冲突载荷仍用 `SyncAnalysis.conflict_payload()` 的原格式：`error/message/conflicting_record_numbers/batch_record_numbers/frame_differences/frame_difference/conflicts[]`，含 `conflicting_record_number`、两条路径编号、`frame_difference` 绝对值）→ `next_revision()` 分配版号 → 插入 `applied` 批次行与**合并后的完整生效表** `clap_records` → 切换 `state.published_revision`，同一事务提交。
  - 谁先拿到写锁谁先发布；后到者必然把增量落到前批已提交的新表上，因此“前批写入、本批未改”的记录全部保留；同号记录以本批 upsert 值为准。
  - 重核矛盾时异常触发事务回滚，批次行/记录/版号均不留，整批退回。响应新增 `base_revision`（核对基线版号）与 `rebased`（提交时表是否已前进）。
- `apply=false` 待审批次仍按提交时候选整表存储（预览语义不变），并记录 `base_revision`；既有“同一时间只允许一个待审批次”的服务检查 + `one_pending_batch` 部分唯一索引 + 事务内复查三层防护保留。

### 2. apply/cancel 原子 CAS（`app/service.py`）

- 新增 `_claim_pending()`：`UPDATE batches SET status=..., <applied_at|cancelled_at>=? WHERE id=? AND status='pending'`，以 `rowcount == 1` 作为“先入账”判据。
- `apply_pending()`：事务内先 CAS 认领；失败（已被 cancel/apply 抢先）抛 `409 batch_not_pending`，载荷新增 `status` 与针对性 message（撤销后的迟到批准明确提示“cannot publish it”）。认领成功后再做重基合并与整批重核，最后在**同一事务**把 `published_revision` 指向该批版号——撤销提交与版号切换不可能再被迟到 apply 跨越。重核矛盾会回滚认领，批次回到 `pending`。
- `cancel_pending()`：同样 CAS；若 apply 已先入账则 `rowcount=0` 返回 409，不触碰版号。
- 顺序的迟到动作与真竞争走同一套守卫。

### 3. 查帧单快照（`app/store.py`、`app/service.py`）

- 新增 `store.read_snapshot()`（显式 `BEGIN`/`COMMIT`，WAL 下固定一个读快照）。
- `published_analysis()` 在同一快照内读取 master、`published_revision` 与该版号的记录、资产 id；分析在纯 Python 层完成。帧响应的 `revision`、`offset_frames`、`sync_path_record_numbers`、`master_frame` 因此必然来自同一张生效表。`/batches/current` 也改为快照内读取。
- `published_records(connection, revision=None)` 支持显式版号。

### 4. 卷迁移与可观测性

- `batches` 新增 `base_revision INTEGER NOT NULL DEFAULT 0`（新库在建表 DDL 中；旧卷由 `init_db()` 用 `PRAGMA table_info` 检测后 `ALTER TABLE ADD COLUMN` 幂等迁移），命名卷 `sync-data` 升级后数据保留。
- `models.BatchSummaryOut` 新增 `base_revision`；`BatchAppliedOut` 新增 `base_revision`、`rebased`（均有默认值，旧客户端不受影响）；`GET /batches`、`GET /batches/{id}`、两个 apply 响应均带出该字段；OpenAPI 已重新生成可见（11 个路径）。
- `/docs` 页面描述（FastAPI `DESCRIPTION`）增补并发发布/CAS/快照规则，演示顺序不变。
- 新增 `.dockerignore`（排除 `.venv/.tools/.git/data/tests/scripts/报告` 等构建上下文噪声；不影响 README 记载的 bind-mount 跑测试方式）；`.gitignore` 增加 `.tools/`。

### 改动文件

| 文件 | 改动 |
| --- | --- |
| `app/store.py` | `base_revision` 列与迁移、`read_snapshot`、`published_records(rev=...)`、`set_published_revision`、各批次查询带新列 |
| `app/service.py` | `merge_records` 增量合并、`create_batch` 两阶段并行核对+提交重基、`_claim_pending` CAS、`apply_pending/cancel_pending` 重写、`published_analysis` 快照 |
| `app/models.py` | `BatchSummaryOut.base_revision`；`BatchAppliedOut.base_revision/rebased` |
| `app/main.py` | 汇总/当前版本快照读取、新响应字段、`/docs` 说明 |
| `tests/conftest.py` | 新增：仓库根入 `sys.path`（让文档的 `pytest -q` 可直接跑）+ 每测试临时库 `client` 夹具 |
| `tests/test_publish_flow.py` | 新增 8 个回归用例 |
| `scripts/verify_scenarios.py`、`scripts/run_live_scenario.sh` | 新增：真实 HTTP 四场景 live 验证与单场景起停脚本 |
| `README.md`、`.dockerignore`、`.gitignore` | 文档与构建/忽略规则 |

接口路径、方法、状态码与既有错误码/载荷格式全部保持；新增字段均为可选/带默认值。

## 三、实测结果

环境：沙箱无 Docker CLI/daemon（`which docker` 为空、无 `/var/run/docker.sock`），故用 `uv` 装 Python 3.11 venv + `requirements-dev.txt` 锁定依赖（fastapi 0.165.1 / uvicorn 0.55.0 / pytest 9.2.0 / httpx 0.29.0）验证；live 服务使用与 Dockerfile 相同的 uvicorn 入口与参数。

### 1. 自动化测试

- 修复前基线：`pytest` 24 passed。
- 修复后全量：**32 passed**（原 `tests/test_api.py` 24 个一字未改全部通过 + 新文件 8 个），`python -m pytest -q` 与控制台 `pytest -q` 两种方式均通过（约 5.6s）。
- 新用例：6 线程交错合并不丢记录；`analyze` 屏障强制陈旧核对窗口的确定性重基；撤销后迟到 apply 409；12 轮 apply/cancel 竞争每轮恰一胜且状态/偏移自洽；apply 先胜后迟到 cancel 409；发布风暴 240 查帧逐个对照所报版号表（0 不一致）；重基矛盾帧差 60 原格式退回且无批次行；旧 schema 卷迁移后查询/新写入正常。

### 2. 变异对照（新测试跑在 pristine HEAD 旧代码的 git worktree）

同一套新测试对旧代码：核心用例如期失败，症状与事故一致——

- 交错合并：`assert {'C01','R1'} == {'C01','R0'...'R5'}`（5 条丢失）；
- 陈旧窗口：`assert {'C01','C03'} == {'C01','C02','C03'}`（C02 丢失）；
- apply/cancel 竞争：`(0, {'cancel': (200,...), 'apply': (200,...)})`，`assert {200} == {200,409}`；
- 重基冲突：A、B 均 201（`assert 2 == 1`）；
- 风暴复核在旧签名/旧读路径下暴露不一致（live 量化为 16/300）。

### 3. 真实 HTTP live 前后对照（`scripts/verify_scenarios.py`，每场景独立全新 SQLite + 独立 uvicorn）

| 场景 | 旧代码 | 修复后 |
| --- | --- | --- |
| 6 路直接批次交错 | 6×201 但最终表仅 `C01,R3`（7 条中丢 5），**FAIL** | 7/7 检查通过：全 201，表 `C01,R0..R5`，rev=7，CAM_A 帧 0→60 |
| 撤销后迟到批准 + 10 轮竞争 | 顺序迟到 apply 仍 409（旧预检）；但 **10/10 轮 apply 与 cancel 双 200**，**FAIL（9 通过/10 失败）** | 29/29 通过：顺序迟到 apply 409 `batch_not_pending`（带 `status=cancelled`），版号停 1；10 轮竞争恰一胜（该次运行 apply 胜 1、cancel 胜 9；另一轮固定套件运行 apply 胜 2/cancel 胜 8），跨轮基线演进下偏移与版号全部自洽 |
| 查帧撞发布（40 发布 + 300 查询） | 无 5xx、算术成立，但 **16/300** 回答与所报 revision 的表不符，**FAIL** | 7/7 通过：零错误，观测 revision 1–41，SQLite 逐条复核 **300/300 全部一致（mismatches=0）** |
| 重基后对时矛盾 | A、B 均 201，矛盾被发布，**FAIL** | 10/10 通过：一 201 一 409 `sync_conflict`，`frame_difference=60`，编号含 `C01/C02/C03`，败方 `batch_record_numbers=['C01']`（或 `['C02','C03']` 视落败方），败方无批次行（批次数 1→2），版号 1→2 |

修复后固定服务上的完整输出已留存于执行记录；脚本退出码：修复后四场景均 0，旧代码对应场景均 1。

### 4. 交付形态核对

- 以 Dockerfile 原 CMD `uvicorn app.main:app --host 0.0.0.0 --port 8000 --proxy-headers` 启动最终代码：`/health` 200、`/docs` 200（Swagger UI）、`/openapi.json` 200（11 个路径，`BatchAppliedOut` 含新字段）。
- 新字段实测：首批 `base_revision=0/rebased=false`；待审批次 `base_revision=1`，apply 后响应 `revision=2/base_revision=1`；`GET /batches` 汇总带 `base_revision`。
- `python -m compileall app scripts tests` 通过；`docker-compose.yml` 结构未改（仍为 `sync` 服务、`sync-data:/data` 卷、`SYNC_DB_PATH=/data/sync.db`、8000 端口）。

## 四、待补项 / 说明

1. **本沙箱无法运行 Docker**（无 docker CLI/daemon/socket），因此 `docker compose up --build` 与 README 中容器内 pytest 命令未在本机实跑；已用等价的 uvicorn 命令与 venv 全量测试覆盖行为。镜像基于 `python:3.12-slim`，代码仅用 3.10+ 语法且依赖版本在 requirements 中固定，建议交付环境执行一次：
   ```bash
   docker compose up --build        # 然后浏览器开 http://localhost:8000/docs
   docker compose run --rm --no-deps -v "$PWD:/src:ro" -w /src sync \
     sh -c "pip install -q -r requirements-dev.txt && pytest -q"
   ```
   旧命名卷首次启动会自动执行 `base_revision` 迁移（已有专门测试覆盖旧 schema 文件）。
2. 按原规则保留“同一时间只允许一个待审批次”；本次并发加固针对的是两位场记的**直接发布交错**与**同一待审批次的 apply/cancel 竞争**（任务描述的场景）。若将来要求多个待审批次并行审核，需要重做 `one_pending_batch` 唯一索引与排队/合并语义，属另一需求。
3. 服务无鉴权/限流（原有定位为本地演示对时服务），不在本次范围内。
4. `scripts/verify_scenarios.py all` 在同一服务顺序跑四场景时会共享素材/记录表产生跨场景数据（冲突场景的编号断言已用相对计数，但风暴帧值会与交错场景的冗余记录相互约束）；证据采集使用的是 `scripts/run_live_scenario.sh <scenario>` 每场景全新库的方式（README 已写明）。
5. 仓库 git 索引在交付快照中处于“所有跟踪文件已暂存删除、工作区为重新解压的同名文件”的初始状态（任务开始时即如此）；本次未执行任何 git commit/push，所有修改都在工作区文件中，未改提交历史。
6. 并发压测规模为 6–12 线程、10–40 批/轮；屏障式确定性用例保证陈旧窗口与 CAS 方向被覆盖，如需可再加大线程数/批次量做长稳压测。
