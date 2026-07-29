# MiroFish 本地 Graphiti 分支 — 与原开源版本的功能差异

本分支在原 [666ghj/MiroFish](https://github.com/666ghj/MiroFish) 基础上,新增**本地 Graphiti 图谱后端**与若干稳定性修复,核心目标是:**摆脱 Zep Cloud 的调用次数限制与外网连接依赖,实现完全本地化的群体智能模拟与图谱记忆**。

> 切换是**无感的**:业务代码零改动,仅通过 `.env` 的 `ZEP_BACKEND` 开关在 Zep Cloud 与本地 Graphiti 之间切换。

---

## 1. 新增:本地 Graphiti 图谱后端(`ZEP_BACKEND=graphiti`)

原版本强依赖 `zep-cloud` SDK 的 Graph Memory API(`client.graph.*` / `client.batch.*`),贯穿本体生成 → 图谱构建 → 模拟 → 报告全流程,且启动时强制校验 `ZEP_API_KEY`,无法绕过 Zep Cloud。

本分支新增一个**适配层** [backend/app/utils/graphiti_client.py](backend/app/utils/graphiti_client.py),用本地 [Graphiti](https://github.com/getzep/graphiti)(Zep 官方开源的时序知识图谱引擎,即 Zep Cloud Graph Memory 的内核)+ Kuzu 嵌入式数据库,实现与 `zep_cloud.Zep` 客户端**同形状**的同步接口,让 MiroFish 业务代码无需改动即可在两种后端间切换。

### 1.1 切换开关

`.env`:
```bash
# cloud  = Zep Cloud(原行为,需 ZEP_API_KEY)
# graphiti = 本地 Graphiti(复用 LLM/embedding 配置,无需 ZEP_API_KEY)
ZEP_BACKEND=graphiti
```

`get_zep_client()`([backend/app/utils/zep.py](backend/app/utils/zep.py))根据该开关返回 Zep Cloud 客户端或本地 Graphiti 适配层,两者接口同形。

### 1.2 适配层核心映射

| MiroFish 调用(Zep Cloud) | 适配层实现(本地 Graphiti) |
|---|---|
| `graph.create/get/delete` | `group_id` 分区,`clear_group` 清理 |
| `graph.set_ontology` | 缓存 `entity_types`/`edge_types`,在 `add_episode` 时注入(Graphiti 本体是 per-call 的) |
| `graph.add(type="text", data, ...)` | `graphiti.add_episode(...)` 同步返回,无需轮询 `processed` |
| `graph.episode.get(uuid_)` | 返回 `processed=True`(Graphiti 同步处理) |
| `graph.search(query, limit, ...)` | `graphiti.search(...)` → 包装成 `{edges[], nodes[]}`,EntityEdge 字段已对齐 |
| `graph.node.get/get_edges` | `graphiti.get_node/get_edges`,补 `labels`(从类型名合成) |
| `batch.create/add/process/get/list/list_items` | 降级为循环 `add_episode`,**分块批量并行**(见 1.4) |
| `graph.node/edge.with_raw_response.get_by_graph_id` | 全量返回,单页兼容(无 cursor) |

### 1.3 字段对齐

- `uuid_` vs `uuid`:MiroFish 用 `getattr(edge, 'uuid_', None) or getattr(edge, 'uuid', '')`,Graphiti 的 `uuid` 直接命中。
- `labels`:Graphiti `EntityNode` 无 `labels`,适配层从类型名合成 `["Entity", <type_name>]`,保证 `get_entities_by_type` 过滤一致。
- 时序字段(`valid_at`/`invalid_at`/`expired_at`/`created_at`/`episodes`):Graphiti `EntityEdge` 全部具备,直接对齐。

### 1.4 图谱构建性能优化(分块批量并行)

原版本 `batch.add` 串行逐块调用,大本体(如 1000 条员工数据 → 198 个数据块)构建极慢(数小时)。

本分支改为**分块批量并行**:
- 调用 Graphiti 0.29.3 原生 `add_episode_bulk`,内部 `semaphore_gather` 并行提取。
- 将大批量拆分为 20 个一组的小块,**失败则跳过该块继续下一块**(而非原子回滚丢失全部数据)。
- 通过 `SEMAPHORE_LIMIT=2` 限制并发,避免触发 LLM 速率限制。
- 实测:198 个数据块约 24 分钟完成(原串行需数小时)。

### 1.5 智谱 glm-4 兼容性处理

Graphiti 内部实体/关系抽取依赖 LLM 严格遵守 JSON schema。智谱 glm-4 在 `json_object` 模式下存在两个已知问题,适配层做了针对性处理:
- **schema 回吐**:glm-4 偶尔把 JSON schema 定义本身当答案返回 → monkeypatch `generate_response`,在 schema 注入后追加强调指令。
- **列表回吐**:glm-4 偶尔返回 JSON 数组而非对象,导致 `**list` 解包失败 → 检测到 list 时用 `response_model` 第一个字段名包装成 dict。

> 注:这两类兼容性处理并非 100% 可靠,真正的容错保障是 1.4 的**分块容错**(失败跳过、继续下一块),避免单点失败导致整批数据丢失。

### 1.6 RRF-only 搜索(无 reranker)

Graphiti 默认用 OpenAI cross-encoder reranker,智谱无对应模型。适配层用 `NoOpCrossEncoder` 占位,搜索走 RRF 融合,不依赖 reranker 模型(搜索质量可能略有下降,但本地化无外部依赖)。

---

## 2. 修复:模拟完成后 Interview 报"环境未运行"

### 问题
模拟子进程在所有平台收到 `simulation_end` 后进入"等待命令模式"保持存活,供报告生成后的深度互动(Interview)使用。但 monitor 线程在 `finally` 块里**无条件终止了进程**,导致:
- 进程被杀,`env_status.json` 仍是 `alive` 但 IPC 无人响应。
- 报告生成后进入深度互动,与 agent 对话报"模拟环境未运行或已关闭"。

### 修复([backend/app/services/simulation_runner.py](backend/app/services/simulation_runner.py))
- monitor `finally`:**`COMPLETED` 时不再终止进程**,仅 `STOPPED`/`FAILED` 时终止。COMPLETED 意味着模拟成功、环境应继续存活供 Interview 使用。
- monitor `finally` 资源清理:仅 `STOPPED`/`FAILED` 时回收 `_processes`/`_monitor_threads`/`_stdout_files` 句柄;`COMPLETED` 时保留。
- 新增 `_reap_simulation_process`:集中"终止存活进程 + 等待退出 + 回收句柄"逻辑,供 `close_simulation_env` 与 `cleanup_all_simulations` 复用。
- `stop_simulation` 守卫:允许停止 `COMPLETED` 且进程仍存活的模拟(用户主动 `/stop` 关闭等待命令模式的环境)。
- `close_simulation_env`:发送 `close_env` 后(或环境已关闭/超时时)调 `_reap_simulation_process` 回收进程,避免僵尸进程。

---

## 3. 依赖与配置变化

### 3.1 新增依赖
- `graphiti-core[kuzu]>=0.29`:本地 Graphiti 引擎 + Kuzu 嵌入式图数据库。
- `neo4j>=5.26.0`(强制 override):`camel-oasis` 硬性 pin `neo4j==5.23.0`,但 `graphiti-core>=0.29` 需要 `neo4j>=5.26.0`。MiroFish 用默认 igraph backend,oasis 仅在 `backend="neo4j"` 时才用 neo4j,5.26 对 oasis 的 `from neo4j import GraphDatabase` 完全兼容,故强制升级。

### 3.2 `zep-cloud` 改为可选
`ZEP_BACKEND=graphiti` 时,`zep_cloud` 不再是强依赖:
- `zep.py`、`graph_builder.py`、`zep_tools.py`、`zep_entity_reader.py`、`zep_paging.py`、`graph.py` 均改为**延迟导入** `zep_cloud`,graphiti 模式下用占位类型/异常替代。
- `config.py` 启动校验:`ZEP_BACKEND=graphiti` 时跳过 `ZEP_API_KEY` 校验。

### 3.3 `.env` 新增字段
见 [.env.example](.env.example):
- `ZEP_BACKEND`(cloud / graphiti,默认 cloud 保持原行为)
- `GRAPHITI_LLM_MODEL`(可选,Graphiti 内部抽取用,需稳定遵守 JSON schema)
- `GRAPHITI_DB_PATH`(可选,默认 `backend/uploads/graphiti.db`)

---

## 4. 改动文件清单

| 文件 | 改动 |
|---|---|
| `backend/app/utils/graphiti_client.py` | **新增**:本地 Graphiti 适配层(~750 行) |
| `backend/app/utils/zep.py` | `get_zep_client` 按 `ZEP_BACKEND` 分流;延迟导入 `zep_cloud` |
| `backend/app/utils/zep_paging.py` | graphiti 模式用占位 `Zep` 类型 |
| `backend/app/services/graph_builder.py` | `set_ontology` graphiti 分支;`batch.add` 分块批量并行;`list_items` limit 10000 |
| `backend/app/services/zep_tools.py` | 延迟导入 `NotFoundError`;graphiti 模式跳过 `ZEP_API_KEY` 校验 |
| `backend/app/services/zep_entity_reader.py` | 同上 |
| `backend/app/services/zep_graph_memory_updater.py` | graphiti 模式跳过 `ZEP_API_KEY` 校验 |
| `backend/app/services/oasis_profile_generator.py` | graphiti 模式跳过 `ZEP_API_KEY` 校验 |
| `backend/app/services/simulation_runner.py` | Interview 进程存活修复(见第 2 节) |
| `backend/app/api/graph.py` | 延迟导入 `NotFoundError`;graphiti 模式跳过 `ZEP_API_KEY` 校验 |
| `backend/app/config.py` | `ZEP_BACKEND=graphiti` 时跳过 `ZEP_API_KEY`/`ZEP_API_URL` 校验 |
| `backend/pyproject.toml` | 新增 `graphiti-core[kuzu]`;neo4j override |
| `.env.example` | 新增 `ZEP_BACKEND`/`GRAPHITI_*` 说明 |

---

## 5. 与原版本的兼容性

- **默认行为不变**:`ZEP_BACKEND` 不设或设为 `cloud` 时,所有行为与原开源版本完全一致(仍用 Zep Cloud)。
- **业务代码零改动**:`zep_tools.py`、`zep_entity_reader.py`、`oasis_profile_generator.py`、`zep_graph_memory_updater.py`、`zep_paging.py` 只调 `client.graph.*`/`client.batch.*`,适配层提供同名方法,无需改动。
- **端到端验证**:1000 条员工数据从前端上传到生成预测报告全程跑通(本体 → 图谱构建 → 模拟 → 报告 → 深度互动),不再依赖 Zep Cloud。

---

## 6. 已知限制

1. **reranker 缺失**:智谱无 cross-encoder,搜索走 RRF 融合,质量可能略降。
2. **glm-4 schema 兼容**:复杂嵌套 schema 偶发回吐,靠分块容错兜底(非 100% 可靠)。
3. **Batch 降级**:大文档 ingestion 从批量变逐块,但本地网络快 + 分块并行,实际更快。
4. **分页**:Graphiti 无 cursor 分页,大图全量返回,MiroFish 的 `_fetch_all` 循环收到空 cursor 即停,单页兼容。
