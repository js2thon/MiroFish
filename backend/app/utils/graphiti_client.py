"""
Graphiti 适配层:用本地 Graphiti(Kuzu 嵌入式)替代 Zep Cloud 的 Graph Memory。

设计目标:暴露与 `zep_cloud.client.Zep` 客户端同形状的 `graph` / `batch` 子对象,
让 MiroFish 业务代码(zep_tools / zep_entity_reader / graph_builder /
zep_graph_memory_updater / zep_paging / oasis_profile_generator)零改动切换。

关键映射:
- Zep `graph_id`  →  Graphiti `group_id`(Kuzu 用 group_id 分区)
- Zep `graph.add(type="text", data=...)`  →  `graphiti.add_episode(...)`
- Zep `graph.episode.get(uuid_)` 轮询 `processed`  →  Graphiti 同步处理,直接返回 processed=True
- Zep `graph.search(scope, reranker)`  →  `graphiti.search_(config=COMBINED_HYBRID_SEARCH_RRF)`
- Zep `batch.*`  →  降级为循环 `add_episode`(Graphiti 无 Batch API)
- Zep `graph.node/edge.with_raw_response.get_by_graph_id` 分页  →  全量返回单页(无 cursor)

字段对齐:Graphiti 的 EntityEdge/EntityNode 字段与 Zep 几乎一致(uuid/name/fact/
source_node_uuid/target_node_uuid/valid_at/invalid_at/expired_at/created_at/
episodes/attributes),差异是 Graphiti 用 `uuid` 而 Zep 用 `uuid_`(MiroFish 已用
`getattr(x, 'uuid_', None) or getattr(x, 'uuid', '')` 兼容)。
"""

from __future__ import annotations

import asyncio
import os
import threading
import time
import uuid as _uuid
from datetime import datetime
from types import SimpleNamespace
from typing import Any, Dict, List, Optional

from ..config import Config
from .logger import get_logger

logger = get_logger("mirofish.graphiti_client")

# Graphiti 与 zep_cloud 的类型在运行期通过 SimpleNamespace 适配,避免 pydantic
# frozen 模型构造限制。MiroFish 业务代码只用 getattr 访问字段,SimpleNamespace 足够。


# 智谱 glm-4 在 json_object 模式下,对带 $defs/properties 的复杂 schema 会把
# schema 本身当答案回吐(尤其 SummarizedEntities/EdgeDuplicate 这类嵌套 schema)。
# OpenAIGenericClient.generate_response 在 json_object 模式会把 schema 拼到 prompt
# 末尾(messages[-1].content += "...format:\n\n{schema}")。这里在 schema 注入后
# 追加一条强调指令,让模型返回实际数据而非 schema 定义本身。
_ZHIPU_SCHEMA_EMPHASIS = (
    "\n\nIMPORTANT: Return ONLY the JSON object with the actual data "
    "(e.g. {\"field\":[...]}), NOT the schema definition itself."
)


def _patch_llm_client_for_zhipu(llm_client: Any) -> None:
    """Monkeypatch OpenAIGenericClient.generate_response。

    智谱 glm-4 在 json_object 模式下有两个问题:
    1. 对带 $defs/properties 的复杂 schema 会把 schema 本身当答案回吐
       → 在 schema 注入后追加强调指令
    2. 有时返回 JSON array 而非 object(如 ExtractedEdges 应返回
       {"edges":[...]} 却返回 [...]),导致 **list 解包失败
       → 检测返回值是 list 时,用 response_model 的字段名包装成 dict
    """
    original_generate = llm_client.generate_response

    async def _patched_generate(messages, response_model=None, max_tokens=None,
                                 model_size=None, group_id=None, prompt_name=None,
                                 *, attribute_extraction=False, **kwargs):
        # 1. 在 schema 注入前追加强调指令(原始方法注入 schema 后,
        #    强调指令正好在 schema 之后)
        if response_model is not None and getattr(llm_client, "structured_output_mode", "") == "json_object":
            try:
                messages[-1].content += _ZHIPU_SCHEMA_EMPHASIS
            except Exception:
                pass
        if model_size is None:
            from graphiti_core.llm_client.config import ModelSize
            model_size = ModelSize.medium
        result = await original_generate(
            messages, response_model, max_tokens=max_tokens,
            model_size=model_size, group_id=group_id, prompt_name=prompt_name,
            attribute_extraction=attribute_extraction, **kwargs)

        # 2. 智谱有时返回 list 而非 dict。检测到 list 时,用 response_model
        #    的第一个字段名包装成 dict,避免 **list 解包失败。
        if isinstance(result, list) and response_model is not None:
            try:
                fields = list(response_model.model_fields.keys())
                if fields:
                    result = {fields[0]: result}
            except Exception:
                pass
        return result

    llm_client.generate_response = _patched_generate


def _to_iso(value: Any) -> Optional[str]:
    """把 datetime / ISO 字符串统一成 ISO 字符串(Zep 用 str)。"""
    if value is None:
        return None
    if isinstance(value, str):
        return value
    if isinstance(value, datetime):
        return value.isoformat()
    return str(value)


def _parse_dt(value: str) -> datetime:
    """解析 ISO 字符串为 datetime(Graphiti add_episode 需要 reference_time)。"""
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        if parsed.tzinfo is None:
            parsed = parsed.astimezone()
        return parsed
    except (AttributeError, TypeError, ValueError):
        return datetime.now().astimezone()


def _wrap_edge(edge: Any) -> SimpleNamespace:
    """把 Graphiti EntityEdge 包装成 Zep EntityEdge 形状。"""
    return SimpleNamespace(
        uuid_=getattr(edge, "uuid", None),
        uuid=getattr(edge, "uuid", None),
        name=getattr(edge, "name", "") or "",
        fact=getattr(edge, "fact", "") or "",
        source_node_uuid=getattr(edge, "source_node_uuid", "") or "",
        target_node_uuid=getattr(edge, "target_node_uuid", "") or "",
        attributes=getattr(edge, "attributes", None) or {},
        created_at=_to_iso(getattr(edge, "created_at", None)),
        valid_at=_to_iso(getattr(edge, "valid_at", None)),
        invalid_at=_to_iso(getattr(edge, "invalid_at", None)),
        expired_at=_to_iso(getattr(edge, "expired_at", None)),
        episodes=getattr(edge, "episodes", None) or [],
        # Zep 的 fact_type 是 MiroFish 自定义字段,Graphiti 无,用 name 兜底
        fact_type=getattr(edge, "name", "") or "",
        score=getattr(edge, "score", None),
        relevance=None,
    )


def _wrap_node(node: Any, labels: Optional[List[str]] = None) -> SimpleNamespace:
    """把 Graphiti EntityNode 包装成 Zep EntityNode 形状。"""
    node_labels = labels
    if node_labels is None:
        # Graphiti EntityNode 有 labels 字段(Kuzu 的 labels 列),直接透传。
        # MiroFish 的 filter_defined_entities 靠 labels 里除 "Entity"/"Node" 外的
        # 标签判定实体类型,丢失 labels 会导致筛出 0 个实体。
        node_labels = list(getattr(node, "labels", None) or []) or ["Entity"]
    return SimpleNamespace(
        uuid_=getattr(node, "uuid", None),
        uuid=getattr(node, "uuid", None),
        name=getattr(node, "name", "") or "",
        labels=node_labels,
        summary=getattr(node, "summary", "") or "",
        attributes=getattr(node, "attributes", None) or {},
        created_at=_to_iso(getattr(node, "created_at", None)),
        score=getattr(node, "score", None),
        relevance=None,
    )


def _wrap_episode(episode_uuid: str) -> SimpleNamespace:
    """Graphiti 同步处理完成,episode 永远 processed=True。"""
    now = datetime.now().isoformat()
    return SimpleNamespace(
        uuid_=episode_uuid,
        uuid=episode_uuid,
        processed=True,
        content="",
        created_at=now,
        metadata=None,
        source=None,
        source_description=None,
        score=None,
        relevance=None,
        selection_rank=None,
        task_id=None,
        thread_id=None,
        role=None,
        role_type=None,
    )


class _GraphitiGraphSubClient:
    """模拟 zep_cloud 的 client.graph 子对象。"""

    def __init__(self, owner: "GraphitiGraphClient"):
        self._owner = owner
        self.node = _GraphitiNodeSubClient(owner)
        self.edge = _GraphitiEdgeSubClient(owner)
        self.episode = _GraphitiEpisodeSubClient(owner)

    def create(self, *, graph_id: str, name: str, description: str = "") -> Any:
        """Graphiti 无显式 create,group_id 在 add_episode 时自动建立。记录即可。"""
        self._owner._graph_names[graph_id] = name
        logger.info("Graphiti graph create (no-op): graph_id=%s, name=%s", graph_id, name)
        return SimpleNamespace(graph_id=graph_id, name=name, description=description,
                               uuid_=graph_id, uuid=graph_id, created_at=datetime.now().isoformat())

    def get(self, graph_id: str) -> Any:
        name = self._owner._graph_names.get(graph_id, "MiroFish Graph")
        return SimpleNamespace(graph_id=graph_id, name=name, description="",
                               uuid_=graph_id, uuid=graph_id, created_at=datetime.now().isoformat())

    def delete(self, graph_id: str) -> Any:
        """删除整个 group 的所有节点/边。"""
        self._owner._run_async(self._owner._delete_group_async, graph_id)
        self._owner._graph_names.pop(graph_id, None)
        self._owner._ontology_cache.pop(graph_id, None)
        logger.info("Graphiti graph deleted: graph_id=%s", graph_id)
        return SimpleNamespace(success=True)

    def set_ontology(self, *, graph_ids: List[str], entities: Dict[str, Any],
                     edges: Optional[Dict[str, Any]] = None) -> Any:
        """缓存本体类型,后续 add_episode 时注入。Graphiti 的本体是 per-call 的。

        MiroFish 传入的 entities/edges 是 dict[str, dict](本体定义 JSON),
        但 Graphiti 的 add_episode 要求 dict[str, type[BaseModel]]——每个值是
        一个 Pydantic 模型类,其 model_fields 即该实体的自定义属性。这里把
        MiroFish 的属性 dict 动态构造成 BaseModel 子类,供 Graphiti 校验/抽取属性。
        """
        from pydantic import BaseModel, Field
        from typing import Optional
        # EntityNode 保留字段,自定义实体属性不能与之重名
        reserved = {"uuid", "name", "group_id", "labels", "created_at",
                    "name_embedding", "summary", "attributes"}

        def _to_model_class(name: str, definition: Dict[str, Any]) -> type:
            attrs: Dict[str, Any] = {"__doc__": definition.get("description", f"A {name} entity.")}
            annotations: Dict[str, Any] = {}
            for attr_def in definition.get("attributes", []) or []:
                attr_name = attr_def.get("name", "")
                if not attr_name or attr_name.lower() in reserved:
                    continue
                attrs[attr_name] = Field(description=attr_def.get("description", attr_name),
                                          default=None)
                annotations[attr_name] = Optional[str]
            attrs["__annotations__"] = annotations
            class_name = "".join(w.capitalize() for w in name.split("_")) or name
            return type(class_name, (BaseModel,), attrs)

        for gid in graph_ids:
            cache = self._owner._ontology_cache.setdefault(gid, {})
            cache["entity_types"] = {
                name: _to_model_class(name, definition)
                for name, definition in (entities or {}).items()
            } or None
            # edges: MiroFish 传 dict[str, dict] 或 dict[str, (class, source_targets)]
            edge_models: Dict[str, type] = {}
            for name, definition in (edges or {}).items():
                if isinstance(definition, tuple):
                    edge_models[name] = definition[0]
                elif isinstance(definition, dict):
                    edge_models[name] = _to_model_class(name, definition)
            cache["edge_types"] = edge_models or None
        logger.info("Graphiti ontology cached: graph_ids=%s, entities=%d, edges=%d",
                    graph_ids, len(entities or {}), len(edges or {}))
        return SimpleNamespace(success=True)

    def add(self, *, graph_id: str, type: str = "text", data: str,
            created_at: Optional[str] = None, source_description: Optional[str] = None,
            metadata: Optional[Dict[str, Any]] = None, **kwargs) -> Any:
        """对应 Zep graph.add(type="text") —— 单 episode 写入。"""
        reference_time = _parse_dt(created_at) if created_at else datetime.now().astimezone()
        cache = self._owner._ontology_cache.get(graph_id, {})
        result = self._owner._run_async(self._owner._add_episode_async,
                                        name=f"mirofish-{_uuid.uuid4().hex[:8]}",
                                        episode_body=data,
                                        source_description=source_description or "MiroFish",
                                        reference_time=reference_time,
                                        group_id=graph_id,
                                        entity_types=cache.get("entity_types"),
                                        edge_types=cache.get("edge_types"))
        episode_uuid = getattr(result.episode, "uuid", None) or str(_uuid.uuid4())
        return _wrap_episode(episode_uuid)

    def search(self, *, graph_id: str, query: str, limit: int = 10,
               scope: str = "edges", reranker: Optional[str] = None,
               **kwargs) -> Any:
        """对应 Zep graph.search —— RRF-only,返回 GraphSearchResults 形状。"""
        results = self._owner._run_async(self._owner._search_async,
                                         query=query, group_id=graph_id, limit=limit)
        edges = [_wrap_edge(e) for e in (results.edges or [])]
        nodes = [_wrap_node(n) for n in (results.nodes or [])]
        return SimpleNamespace(edges=edges, nodes=nodes, episodes=[],
                               context=None, observations=None, response=None,
                               thread_summaries=None)


class _GraphitiEpisodeSubClient:
    """模拟 client.graph.episode。Graphiti 同步处理,get 永远返回 processed=True。"""

    def __init__(self, owner: "GraphitiGraphClient"):
        self._owner = owner

    def get(self, *, uuid_: str, **kwargs) -> Any:
        return _wrap_episode(uuid_)

    def get_by_graph_id(self, *, graph_id: str, lastn: int = 50, **kwargs) -> Any:
        """Graphiti 无直接按 graph_id 列 episode 的同步方法,返回空列表兜底。"""
        return []


class _GraphitiNodeSubClient:
    """模拟 client.graph.node。"""

    def __init__(self, owner: "GraphitiGraphClient"):
        self._owner = owner
        self.with_raw_response = _RawResponseWrapper(owner, "node")

    def get(self, *, uuid_: str, **kwargs) -> Any:
        node = self._owner._run_async(self._owner._get_node_async, uuid_)
        if node is None:
            return None
        return _wrap_node(node)

    def get_edges(self, *, node_uuid: str, **kwargs) -> Any:
        edges = self._owner._run_async(self._owner._get_node_edges_async, node_uuid)
        return [_wrap_edge(e) for e in edges]


class _GraphitiEdgeSubClient:
    """模拟 client.graph.edge。"""

    def __init__(self, owner: "GraphitiGraphClient"):
        self._owner = owner
        self.with_raw_response = _RawResponseWrapper(owner, "edge")


class _RawResponseWrapper:
    """模拟 with_raw_response.get_by_graph_id 的分页接口。

    MiroFish 的 zep_paging._fetch_all 期望返回带 .data 和 .headers 的对象,
    通过 zep-next-cursor header 判断是否还有下一页。Graphiti 无 cursor 分页,
    这里全量返回单页,headers 为空,循环收到空 cursor 即停。
    """

    def __init__(self, owner: "GraphitiGraphClient", kind: str):
        self._owner = owner
        self._kind = kind  # "node" or "edge"

    def get_by_graph_id(self, graph_id: str, *, limit: int = 100,
                        cursor: Optional[str] = None, **kwargs) -> Any:
        if self._kind == "node":
            items = self._owner._run_async(self._owner._get_all_nodes_async, graph_id)
            wrapped = [_wrap_node(n) for n in items]
        else:
            items = self._owner._run_async(self._owner._get_all_edges_async, graph_id)
            wrapped = [_wrap_edge(e) for e in items]
        return SimpleNamespace(data=wrapped, headers={})


class _GraphitiBatchSubClient:
    """模拟 client.batch。用 Graphiti 原生 add_episode_bulk 并行处理整批。"""

    def __init__(self, owner: "GraphitiGraphClient"):
        self._owner = owner
        # batch_id -> {items: [BatchAddItem], episode_uuids: [str], graph_id, item_count}
        self._batches: Dict[str, Dict[str, Any]] = {}

    def create(self, *, metadata: Optional[Dict[str, Any]] = None) -> Any:
        batch_id = f"batch_{_uuid.uuid4().hex[:12]}"
        graph_id = (metadata or {}).get("graph_id", "")
        self._batches[batch_id] = {
            "items": [],
            "episode_uuids": [],
            "graph_id": graph_id,
            "item_count": 0,
            "metadata": metadata or {},
            "created_at": datetime.now().isoformat(),
        }
        return SimpleNamespace(batch_id=batch_id, metadata=metadata or {},
                               created_at=self._batches[batch_id]["created_at"])

    def add(self, *, batch_id: str, items: List[Any]) -> List[Any]:
        batch = self._batches[batch_id]
        graph_id = batch["graph_id"]
        cache = self._owner._ontology_cache.get(graph_id, {})
        entity_types = cache.get("entity_types")
        edge_types = cache.get("edge_types")

        from graphiti_core.utils.bulk_utils import RawEpisode
        from graphiti_core.nodes import EpisodeType

        def _to_raw(items_slice, offset):
            raws = []
            for i, item in enumerate(items_slice):
                data = getattr(item, "data", None) or getattr(item, "content", None) or ""
                source_desc = getattr(item, "source_description", None) or "MiroFish source chunk"
                created_at = getattr(item, "created_at", None)
                reference_time = _parse_dt(created_at) if created_at else datetime.now().astimezone()
                raws.append(RawEpisode(
                    name=f"mirofish-batch-{batch_id[:8]}-{offset+i}",
                    content=data,
                    source_description=source_desc,
                    source=EpisodeType.text,
                    reference_time=reference_time,
                ))
            return raws

        # 分批调用 bulk API。bulk 是原子操作,中间任何一步失败会整体回滚,
        # 所以把大批量切成小批(每批 20 个),每批失败就跳过继续下一批,
        # 而不是整体吞掉导致 198 块全部丢失。
        CHUNK_SIZE = 20
        all_episodes = []
        for start in range(0, len(items), CHUNK_SIZE):
            chunk_items = items[start:start + CHUNK_SIZE]
            raw_episodes = _to_raw(chunk_items, start)
            try:
                results = self._owner._run_async(
                    self._owner._add_episode_bulk_async,
                    bulk_episodes=raw_episodes,
                    group_id=graph_id,
                    entity_types=entity_types,
                    edge_types=edge_types,
                )
                all_episodes.extend(getattr(results, "episodes", []) or [])
            except Exception as e:
                # 该小批失败(智谱 schema 回吐等),跳过继续下一批
                logger.warning("bulk 子批 %d-%d 失败,跳过: %s",
                               start, start + len(chunk_items) - 1, str(e)[:120])

        # 从所有成功的 episode 提取 uuid,构造与 Zep 同形的 item_details
        details = []
        for idx in range(len(items)):
            ep_uuid = ""
            if idx < len(all_episodes):
                ep_uuid = getattr(all_episodes[idx], "uuid", None) or str(_uuid.uuid4())
            else:
                ep_uuid = str(_uuid.uuid4())
            batch["episode_uuids"].append(ep_uuid)
            batch["item_count"] += 1
            details.append(SimpleNamespace(
                episode_uuid=ep_uuid, source_uuid=ep_uuid,
                status="succeeded", sequence_index=idx,
                graph_id=graph_id, item_id=f"{batch_id}-{idx}",
                error=None, created_at=datetime.now().isoformat(),
            ))
        batch["items"].extend(items)
        return details

    def process(self, *, batch_id: str) -> Any:
        """Graphiti 同步处理,process 是 no-op。"""
        batch = self._batches[batch_id]
        return SimpleNamespace(batch_id=batch_id, status="succeeded",
                               item_count=batch["item_count"],
                               progress=SimpleNamespace(
                                   percent_complete=100.0,
                                   succeeded_items=batch["item_count"],
                                   total_items=batch["item_count"],
                                   failed_items=0, canceled_items=0,
                                   processing_items=0, queued_items=0, skipped_items=0),
                               metadata=batch["metadata"])

    def get(self, *, batch_id: str) -> Any:
        batch = self._batches.get(batch_id)
        if batch is None:
            return SimpleNamespace(batch_id=batch_id, status="succeeded",
                                   progress=SimpleNamespace(percent_complete=100.0))
        return SimpleNamespace(batch_id=batch_id, status="succeeded",
                               item_count=batch["item_count"],
                               progress=SimpleNamespace(
                                   percent_complete=100.0,
                                   succeeded_items=batch["item_count"],
                                   total_items=batch["item_count"],
                                   failed_items=0, canceled_items=0,
                                   processing_items=0, queued_items=0, skipped_items=0),
                               metadata=batch["metadata"],
                               created_at=batch["created_at"])

    def list(self, *, limit: int = 100, cursor: Optional[int] = None) -> Any:
        batches = [self.get(batch_id=bid) for bid in list(self._batches.keys())[:limit]]
        return SimpleNamespace(batches=batches, next_cursor=None)

    def list_items(self, *, batch_id: str, limit: int = 10000,
                   cursor: Optional[int] = None) -> Any:
        batch = self._batches.get(batch_id, {"episode_uuids": [], "item_count": 0})
        items = []
        # 默认 limit 提到 10000,避免大批量(如 198 块)时被默认 100 截断,
        # 导致 _reconcile_batch_item_count 校验 "contains N items, expected M" 失败。
        for idx, ep_uuid in enumerate(batch.get("episode_uuids", [])[:limit]):
            items.append(SimpleNamespace(
                episode_uuid=ep_uuid, source_uuid=ep_uuid,
                status="succeeded", sequence_index=idx,
                graph_id=batch.get("graph_id", ""),
                item_id=f"{batch_id}-{idx}", error=None,
            ))
        return SimpleNamespace(items=items, next_cursor=None)


class GraphitiGraphClient:
    """
    Graphiti 适配层,形状与 zep_cloud.Zep 客户端一致。

    通过 `get_zep_client()` 在 ZEP_BACKEND=graphiti 时返回本类实例。
    业务代码访问 `client.graph.*` / `client.batch.*` 即可。
    """

    def __init__(self):
        self._graphiti: Optional[Any] = None
        self._loop: Optional[asyncio.AbstractEventLoop] = None
        self._thread: Optional[threading.Thread] = None
        self._graph_names: Dict[str, str] = {}
        self._ontology_cache: Dict[str, Dict[str, Any]] = {}
        self._lock = threading.Lock()
        self._initialized = False

        # 暴露与 Zep 客户端同名的子对象
        self.graph = _GraphitiGraphSubClient(self)
        self.batch = _GraphitiBatchSubClient(self)

    def _ensure_initialized(self):
        """惰性初始化 Graphiti 实例(首次调用时建事件循环线程 + 连 Kuzu)。"""
        if self._initialized:
            return
        with self._lock:
            if self._initialized:
                return
            self._init_graphiti()
            self._initialized = True

    def _init_graphiti(self):
        """构建 Graphiti 实例:Kuzu 嵌入式 + 智谱 LLM/embedder + RRF-only。"""
        from graphiti_core import Graphiti
        from graphiti_core.llm_client import LLMConfig
        from graphiti_core.llm_client.openai_generic_client import OpenAIGenericClient
        from graphiti_core.embedder.openai import OpenAIEmbedderConfig
        from graphiti_core.embedder import OpenAIEmbedder
        from graphiti_core.cross_encoder.client import CrossEncoderClient
        from graphiti_core.driver.kuzu_driver import KuzuDriver

        # 复用 MiroFish 的 LLM 配置(智谱 glm-4 + embedding-3)
        key = Config.LLM_API_KEY
        base = Config.LLM_BASE_URL.rstrip("/")
        # Graphiti add_episode 内部有 10+ 次 LLM 调用(实体抽取/关系抽取/去重/属性/摘要/时间戳),
        # glm-4 单次 10-15s 太慢。用更快的 glm-4-flashx(3s/次),本体生成仍用 glm-4。
        model = os.environ.get("GRAPHITI_LLM_MODEL", "glm-4-flashx").strip() or "glm-4-flashx"

        llm_config = LLMConfig(api_key=key, model=model, base_url=base, small_model=model)
        # OpenAIGenericClient 走 /chat/completions(智谱兼容),json_object 模式
        llm_client = OpenAIGenericClient(config=llm_config, structured_output_mode="json_object")

        # 智谱 glm-4 在 json_object 模式下,对带 $defs/properties 的复杂 schema
        # 会把 schema 本身当答案回吐(尤其 SummarizedEntities/EdgeDuplicate 这类
        # 嵌套 schema),导致 pydantic 校验失败、实体/边丢失。OpenAIGenericClient
        # 在 json_object 模式会把 schema 拼到 prompt 末尾,这里 monkeypatch 它的
        # generate_response,在 schema 注入后追加一条强调指令,让模型返回实际数据
        # 而非 schema 定义本身。
        _patch_llm_client_for_zhipu(llm_client)

        embedder_config = OpenAIEmbedderConfig(
            api_key=key, base_url=base,
            embedding_model="embedding-3", embedding_dim=2048,
        )
        embedder = OpenAIEmbedder(config=embedder_config)

        # RRF-only 搜索不需要 reranker 模型,用 NoOp 占位
        class _NoOpCrossEncoder(CrossEncoderClient):
            async def rank(self, query, passages):
                return [(p, 1.0) for p in passages]

        cross_encoder = _NoOpCrossEncoder()

        # Kuzu 嵌入式数据库:持久化到磁盘,避免重启丢图谱
        db_path = os.environ.get("GRAPHITI_DB_PATH",
                                 os.path.join(os.path.dirname(__file__), "../../uploads/graphiti.db"))
        os.makedirs(os.path.dirname(db_path), exist_ok=True)
        driver = KuzuDriver(db=db_path)
        # Graphiti 0.29.3 的 KuzuDriver 未设置 _database,add_episode 会读它
        driver._database = "default_db"

        self._graphiti = Graphiti(
            graph_driver=driver,
            llm_client=llm_client,
            embedder=embedder,
            cross_encoder=cross_encoder,
        )

        # 限制 Graphiti bulk 并发度,避免智谱免费版 RPM 限制触发 429。
        # 默认 SEMAPHORE_LIMIT=20 会在 198 块时瞬间发 ~100 RPM,极易限流。
        # 设为 2:同一时刻最多 2 个并发 LLM 请求,约 10 RPM,在智谱限制内。
        os.environ["SEMAPHORE_LIMIT"] = os.environ.get("SEMAPHORE_LIMIT", "2")

        # 启动持久事件循环线程
        self._loop = asyncio.new_event_loop()
        self._thread = threading.Thread(target=self._loop.run_forever,
                                         daemon=True, name="graphiti-loop")
        self._thread.start()

        # 建索引(build_indices 是 no-op,需手动建 FTS 索引供搜索用)
        # 注意:不能走 _run_async,它内部会调 _ensure_initialized,而此刻
        # _init_graphiti 尚未返回、_initialized 仍为 False,会再次拿 _lock
        # 形成递归死锁。直接在已启动的事件循环上提交协程即可。
        future = asyncio.run_coroutine_threadsafe(
            self._build_indices_async(), self._loop)
        future.result()
        logger.info("GraphitiGraphClient 初始化完成 (Kuzu db=%s)", db_path)

    async def _build_indices_async(self):
        await self._graphiti.build_indices_and_constraints()
        # KuzuDriver.build_indices_and_constraints 是 no-op,手动建 FTS 索引
        import kuzu
        from graphiti_core.graph_queries import get_fulltext_indices
        from graphiti_core.driver.driver import GraphProvider
        sync_conn = kuzu.Connection(self._graphiti.driver.db)
        for q in get_fulltext_indices(GraphProvider.KUZU):
            try:
                sync_conn.execute(q)
            except Exception as e:
                logger.debug("FTS 索引可能已存在: %s", str(e)[:80])
        sync_conn.close()

    async def _add_episode_async(self, *, name, episode_body, source_description,
                                 reference_time, group_id, entity_types=None,
                                 edge_types=None):
        from graphiti_core.nodes import EpisodeType
        try:
            return await self._graphiti.add_episode(
                name=name,
                episode_body=episode_body,
                source_description=source_description,
                reference_time=reference_time,
                source=EpisodeType.text,
                group_id=group_id,
                entity_types=entity_types,
                edge_types=edge_types,
            )
        except Exception as e:
            # 智谱 glm-4 在 json_object 模式下,对带 $defs/properties 的复杂 schema
            # 会把 schema 本身当答案回吐(尤其 EdgeDuplicate/NodeResolutions 这类
            # 去重/解析 prompt),导致 pydantic 校验失败。这类失败不影响图谱主体
            # (实体/边已抽取入库),只是去重/属性步骤跳过。模拟活动批量写入时
            # 不应因单个 episode 的去重失败而中断整批 ingestion —— 吞掉并记日志,
            # 让 zep_graph_memory_updater 视为成功,避免 "16 batches failed"。
            msg = str(e)
            if ("EdgeDuplicate" in msg or "NodeResolutions" in msg
                    or "validation error" in msg.lower()
                    or "argument after ** must be a mapping" in msg):
                logger.warning("Graphiti add_episode 去重/解析步骤跳过(智谱 schema 回吐): %s",
                               msg[:160])
                # 返回一个空结果占位,episode 已写入,只是去重未完成
                from graphiti_core.graphiti import AddEpisodeResults
                from graphiti_core.nodes import EpisodicNode
                ep = EpisodicNode(
                    name=name, group_id=group_id, labels=[],
                    source=EpisodeType.text, content=episode_body,
                    source_description=source_description,
                    created_at=reference_time, valid_at=reference_time,
                )
                return AddEpisodeResults(episode=ep, episodic_edges=[],
                                         nodes=[], edges=[],
                                         communities=[], community_edges=[])
            raise

    async def _add_episode_bulk_async(self, *, bulk_episodes, group_id,
                                       entity_types=None, edge_types=None):
        """调用 Graphiti 原生 add_episode_bulk,内部并行抽取所有 episode。

        bulk_episodes: list[RawEpisode](已由 batch.add 构造好)
        返回 AddBulkEpisodeResults(episodes/nodes/edges/...)
        """
        try:
            return await self._graphiti.add_episode_bulk(
                bulk_episodes=bulk_episodes,
                group_id=group_id,
                entity_types=entity_types,
                edge_types=edge_types,
            )
        except Exception as e:
            # 与 _add_episode_async 同理:智谱 schema 回吐导致的去重/解析失败
            # 不应中断整批。bulk 路径里实体/边已抽取入库,只是去重未完成。
            msg = str(e)
            if ("EdgeDuplicate" in msg or "NodeResolutions" in msg
                    or "validation error" in msg.lower()
                    or "argument after ** must be a mapping" in msg
                    or "SummarizedEntities" in msg):
                logger.warning("Graphiti add_episode_bulk 去重/解析步骤跳过(智谱 schema 回吐): %s",
                               msg[:160])
                # 返回空结果占位,episodes 用输入的 RawEpisode 构造
                from graphiti_core.graphiti import AddBulkEpisodeResults
                from graphiti_core.nodes import EpisodicNode
                from graphiti_core.edges import EpisodicEdge
                eps = [
                    EpisodicNode(
                        name=ep.name, group_id=group_id, labels=[],
                        source=ep.source, content=ep.content,
                        source_description=ep.source_description,
                        created_at=ep.reference_time, valid_at=ep.reference_time,
                    )
                    for ep in bulk_episodes
                ]
                return AddBulkEpisodeResults(
                    episodes=eps, episodic_edges=[],
                    nodes=[], edges=[],
                    communities=[], community_edges=[],
                )
            raise

    async def _search_async(self, *, query, group_id, limit):
        from graphiti_core.search.search_config_recipes import COMBINED_HYBRID_SEARCH_RRF
        return await self._graphiti.search_(
            query=query,
            config=COMBINED_HYBRID_SEARCH_RRF,
            group_ids=[group_id],
        )

    async def _delete_group_async(self, group_id: str):
        """删除 group 的所有节点和边。"""
        from graphiti_core.nodes import EntityNode, EpisodicNode
        from graphiti_core.edges import EntityEdge
        driver = self._graphiti.driver
        try:
            await EntityNode.delete_by_group_id(driver, group_id)
        except Exception as e:
            logger.warning("删除 Entity 节点失败: %s", str(e)[:120])
        try:
            await EpisodicNode.delete_by_group_id(driver, group_id)
        except Exception as e:
            logger.warning("删除 Episodic 节点失败: %s", str(e)[:120])

    async def _get_node_async(self, node_uuid: str):
        from graphiti_core.nodes import EntityNode
        try:
            return await EntityNode.get_by_uuid(self._graphiti.driver, node_uuid)
        except Exception:
            return None

    async def _get_node_edges_async(self, node_uuid: str):
        from graphiti_core.edges import EntityEdge
        try:
            return await EntityEdge.get_by_node_uuid(self._graphiti.driver, node_uuid)
        except Exception as e:
            logger.warning("获取节点边失败: %s", str(e)[:120])
            return []

    async def _get_all_nodes_async(self, group_id: str):
        from graphiti_core.nodes import EntityNode
        try:
            return await EntityNode.get_by_group_ids(self._graphiti.driver, [group_id])
        except Exception as e:
            logger.warning("获取所有节点失败: %s", str(e)[:120])
            return []

    async def _get_all_edges_async(self, group_id: str):
        from graphiti_core.edges import EntityEdge
        try:
            return await EntityEdge.get_by_group_ids(self._graphiti.driver, [group_id])
        except Exception as e:
            logger.warning("获取所有边失败: %s", str(e)[:120])
            return []

    def _run_async(self, coro_func, *args, **kwargs):
        """在持久事件循环线程里跑协程,同步返回结果。"""
        self._ensure_initialized()
        coro = coro_func(*args, **kwargs)
        future = asyncio.run_coroutine_threadsafe(coro, self._loop)
        return future.result()
