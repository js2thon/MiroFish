# MiroFish — 本地 Graphiti 分支

本分支在原 [666ghj/MiroFish](https://github.com/666ghj/MiroFish) 基础上,将图谱记忆后端从 Zep Cloud 切换为**本地 Graphiti**,摆脱云服务调用次数限制与外网依赖。详细的版本差异见 [VERSION_DIFF.md](./VERSION_DIFF.md)。

## 组件变化

### 新增组件

| 组件 | 位置 | 作用 |
|---|---|---|
| **GraphitiGraphClient 适配层** | [backend/app/utils/graphiti_client.py](backend/app/utils/graphiti_client.py) | 用本地 Graphiti + Kuzu 嵌入式数据库实现 `zep_cloud.Zep` 同形接口,业务代码零改动即可在两种后端间切换 |
| **Graphiti 本地图谱引擎** | 依赖 `graphiti-core[kuzu]>=0.29` | Zep 官方开源的时序知识图谱引擎,作为 Zep Cloud Graph Memory 的本地替代 |

### 变更组件

| 组件 | 变化 |
|---|---|
| **图谱记忆后端** | 新增 `ZEP_BACKEND` 开关(`cloud` / `graphiti`)。`graphiti` 模式复用 LLM/embedding 配置,无需 `ZEP_API_KEY`;`cloud` 模式保持原行为 |
| **get_zep_client** ([backend/app/utils/zep.py](backend/app/utils/zep.py)) | 按 `ZEP_BACKEND` 分流:返回 Zep Cloud 客户端或本地 Graphiti 适配层,两者接口同形 |
| **GraphBuilderService** ([backend/app/services/graph_builder.py](backend/app/services/graph_builder.py)) | `set_ontology` 新增 graphiti 分支;`batch.add` 改为**分块批量并行**(20 块/批,失败跳过),大本体构建从数小时降至约 24 分钟 |
| **SimulationRunner** ([backend/app/services/simulation_runner.py](backend/app/services/simulation_runner.py)) | 修复模拟完成后 Interview 报"环境未运行":`COMPLETED` 时不再终止等待命令模式进程,保留供深度互动;新增 `_reap_simulation_process` 回收进程资源 |
| **zep_cloud 依赖** | 改为可选:`graphiti` 模式下 `zep.py`/`graph_builder.py`/`zep_tools.py`/`zep_entity_reader.py`/`zep_paging.py`/`graph.py` 均延迟导入,用占位类型替代 |
| **Config 校验** ([backend/app/config.py](backend/app/config.py)) | `ZEP_BACKEND=graphiti` 时跳过 `ZEP_API_KEY`/`ZEP_API_URL` 校验 |
| **依赖管理** ([backend/pyproject.toml](backend/pyproject.toml)) | 新增 `graphiti-core[kuzu]`;override `neo4j>=5.26.0`(解决与 camel-oasis 的版本冲突) |
| **环境配置** ([.env.example](.env.example)) | 新增 `ZEP_BACKEND`、`GRAPHITI_LLM_MODEL`、`GRAPHITI_DB_PATH` 说明 |

### 智谱 glm-4 兼容处理(适配层内)

- **schema 回吐**:glm-4 在 `json_object` 模式下偶发把 JSON schema 定义本身当答案回吐 → monkeypatch `generate_response` 追加强调指令。
- **列表回吐**:glm-4 偶发返回 JSON 数组而非对象 → 检测到 list 时用 `response_model` 字段名包装成 dict。
- **RRF-only 搜索**:用 `NoOpCrossEncoder` 占位,不依赖 reranker 模型(智谱无 cross-encoder)。

## 切换方式

`.env`:
```bash
# cloud  = Zep Cloud(原行为,需 ZEP_API_KEY)
# graphiti = 本地 Graphiti(复用 LLM/embedding,无需 ZEP_API_KEY)
ZEP_BACKEND=graphiti
```

默认 `cloud`,保持与原开源版本完全一致;设为 `graphiti` 即启用本地后端。
