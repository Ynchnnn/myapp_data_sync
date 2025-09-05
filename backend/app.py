# -*- coding: utf-8 -*-
"""
Sync Runner API - backend/app.py

这是一个用于在衡石(Henshi)与飞书多维表(Bitable)之间同步数据的后端服务。
主要功能：
- 从衡石拉取数据（支持分页与重试）
- 预处理记录（日期检测并转成毫秒时间戳、缺失字段自动创建）
- 将数据批量写入飞书多维表，支持清空写入、按合并键更新或追加
- 提供管理控制台接口（任务 CRUD、运行任务、流式 SSE 输出）供前端使用

注意：该模块假设运行环境已通过环境变量配置飞书与衡石的凭证。
代码侧重可观测性（详细步骤日志），并带有网络重试逻辑以提高稳定性。
"""

import os
import re
import json
import time
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Tuple

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry
from requests.exceptions import SSLError, ReadTimeout, ConnectionError as ReqConnError

from fastapi import FastAPI, HTTPException, Header, Query, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import StreamingResponse
from pydantic import BaseModel, Field

# =========================
# 环境变量
# =========================
FEISHU_APP_ID = os.getenv("FEISHU_APP_ID", "")
FEISHU_APP_SECRET = os.getenv("FEISHU_APP_SECRET", "")
HNSHI_BASE_URL = os.getenv("HNSHI_BASE_URL", "https://bi.ttcadvisory.com")
HNSHI_CLIENT_ID = os.getenv("HNSHI_CLIENT_ID", "")
HNSHI_CLIENT_SECRET = os.getenv("HNSHI_CLIENT_SECRET", "")
API_BEARER_TOKEN = os.getenv("API_BEARER_TOKEN", "")  # 可选鉴权令牌

# =========================
# 全局 Session（带重试）
# =========================
# 建立一个全局的 requests.Session，并附带指数退避/重试策略。
# 这样可以在面对短暂网络故障或飞书/衡石的限流时自动重试，
# 同时复用连接池减少 TCP 握手开销。
def _make_session() -> requests.Session:
    s = requests.Session()
    retry = Retry(
        total=6,
        connect=3,
        read=3,
        backoff_factor=0.7,
        status_forcelist=[429, 500, 502, 503, 504],
        allowed_methods={"GET", "POST", "DELETE"},
        raise_on_status=False,
        respect_retry_after_header=True,
    )
    adapter = HTTPAdapter(max_retries=retry, pool_connections=50, pool_maxsize=50)
    s.mount("https://", adapter)
    s.mount("http://", adapter)
    return s

SESSION = _make_session()
DEFAULT_TIMEOUT = 60
FEISHU_BATCH_SIZE = 500

# =========================
# FastAPI 应用与 CORS 设置
# =========================
# 创建 FastAPI 实例并注入跨域中间件，允许前端在本地开发时直接访问。
# 对生产环境请根据实际域名限制 allow_origins。
app = FastAPI(title="Sync Runner API")
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],  # 开发期放开
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# =========================
# 数据模型 & 内存任务库
# =========================
# Task 模型描述了一个同步任务的所有配置项：来源衡石的 endpoint、目标飞书 app/table/view、
# 是否自动创建缺失字段、字段白名单、清表策略以及用于合并更新的列（merge_key）。
# 当前实现使用内存字典 `DB` 存储任务（示例/开发用途）。生产可替换为持久化存储。
class Task(BaseModel):
    id: Optional[str] = None
    task_name: str
    henshi_endpoint: str
    feishu_app_token: str
    feishu_table_id: str
    feishu_view_id: Optional[str] = None
    include_new_fields: bool = True
    selected_field_ids: List[str] = Field(default_factory=list)
    clear_before_write: bool = True
    # 新增：合并键（使用 飞书字段ID 存储）
    merge_key_field_id: Optional[str] = None

DB: Dict[str, Task] = {}

# 示例任务（可删）
DB["1"] = Task(
    id="1",
    task_name="第二团队York KPI同步",
    henshi_endpoint="/api/open/team360_deliver_talent_recommend",
    feishu_app_token="NpZpbZGy3aYtZVsUv0ncJGU5nff",
    feishu_table_id="tbl4fqI6gJSjznaE",
    include_new_fields=True,
    selected_field_ids=[],
    clear_before_write=True,
    merge_key_field_id=None,
)

# =========================
# 工具函数（通用）
# =========================
# 包含鉴权检查与统一的 HTTP 错误抛出辅助函数，便于各个路由复用。
def _check_token(authorization: Optional[str]):
    if not API_BEARER_TOKEN:
        return
    if not authorization or not authorization.lower().startswith("bearer "):
        raise HTTPException(status_code=401, detail="Unauthorized")
    token = authorization.split(" ", 1)[1].strip()
    if token != API_BEARER_TOKEN:
        raise HTTPException(status_code=401, detail="Unauthorized")

def http_raise(msg: str):
    raise HTTPException(status_code=400, detail=msg)

# =========================
# 飞书（Feishu）Token 与请求封装
# =========================
# 封装了获取 tenant_token、GET/POST 封装（带重试回退）以及统一的错误处理，
# 所有与飞书 HTTP 交互应通过这些函数完成，以便集中处理速率限制与错误格式。
def get_feishu_tenant_token() -> str:
    url = "https://open.feishu.cn/open-apis/auth/v3/tenant_access_token/internal/"
    payload = {"app_id": FEISHU_APP_ID, "app_secret": FEISHU_APP_SECRET}
    r = SESSION.post(url, json=payload, timeout=DEFAULT_TIMEOUT)
    if r.status_code != 200:
        http_raise(f"飞书Token获取失败(HTTP): {r.text}")
    data = r.json()
    if data.get("code") != 0:
        http_raise(f"飞书Token获取失败: {data}")
    return data["tenant_access_token"]

def feishu_get(url: str, token: str, params: dict | None = None) -> dict:
    headers = {"Authorization": f"Bearer {token}"}
    try:
        r = SESSION.get(url, headers=headers, params=params or {}, timeout=DEFAULT_TIMEOUT)
    except (SSLError, ReadTimeout, ReqConnError):
        tmp = _make_session()
        r = tmp.get(url, headers=headers, params=params or {}, timeout=DEFAULT_TIMEOUT)
    if r.status_code != 200:
        http_raise(f"飞书接口错误: {r.text}")
    data = r.json()
    if data.get("code") != 0:
        http_raise(f"飞书接口失败: {data}")
    return data

def feishu_post(url: str, token: str, payload: dict) -> dict:
    headers = {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}
    try:
        r = SESSION.post(url, headers=headers, json=payload, timeout=max(DEFAULT_TIMEOUT, 120))
    except (SSLError, ReadTimeout, ReqConnError):
        tmp = _make_session()
        r = tmp.post(url, headers=headers, json=payload, timeout=max(DEFAULT_TIMEOUT, 120))
    if r.status_code != 200:
        http_raise(f"飞书接口错误: {r.text}")
    data = r.json()
    if data.get("code") != 0:
        http_raise(f"飞书接口失败: {data}")
    return data

# =========================
# 飞书多维表（Bitable）的元数据与批量操作工具
# =========================
# 包括表/视图/字段列表获取、记录 ID 列表获取、清表、批量创建与更新等常用操作。
# 所有对飞书表结构的读写都在这里封装，调用处只关注业务逻辑与 steps 日志。
def feishu_list_tables(app_token: str, token: str) -> List[Dict[str, Any]]:
    url = f"https://open.feishu.cn/open-apis/bitable/v1/apps/{app_token}/tables"
    out, page_token = [], None
    while True:
        params = {"page_size": 200}
        if page_token: params["page_token"] = page_token
        data = feishu_get(url, token, params)
        items = (data.get("data") or {}).get("items") or []
        out.extend(items)
        if not (data.get("data") or {}).get("has_more"):
            break
        page_token = (data.get("data") or {}).get("page_token")
    return out

def feishu_list_views(app_token: str, table_id: str, token: str) -> List[Dict[str, Any]]:
    url = f"https://open.feishu.cn/open-apis/bitable/v1/apps/{app_token}/tables/{table_id}/views"
    out, page_token = [], None
    while True:
        params = {"page_size": 200}
        if page_token: params["page_token"] = page_token
        data = feishu_get(url, token, params)
        items = (data.get("data") or {}).get("items") or []
        out.extend(items)
        if not (data.get("data") or {}).get("has_more"):
            break
        page_token = (data.get("data") or {}).get("page_token")
    return out

def feishu_list_fields(app_token: str, table_id: str, token: str) -> list[dict]:
    url = f"https://open.feishu.cn/open-apis/bitable/v1/apps/{app_token}/tables/{table_id}/fields"
    out, page_token = [], None
    while True:
        params = {"page_size": 200}
        if page_token: params["page_token"] = page_token
        data = feishu_get(url, token, params)
        items = (data.get("data") or {}).get("items") or []
        out.extend(items)
        if not (data.get("data") or {}).get("has_more"):
            break
        page_token = (data.get("data") or {}).get("page_token")
    return out

def feishu_field_id_to_name_map(app_token: str, table_id: str, token: str) -> dict[str, str]:
    id2name: dict[str, str] = {}
    for f in feishu_list_fields(app_token, table_id, token):
        fid = f.get("field_id") or f.get("id")
        name = f.get("field_name") or f.get("name")
        if fid and name:
            id2name[fid] = name
    return id2name

def feishu_list_all_record_ids(app_token: str, table_id: str, token: str, steps: List[str] | None = None) -> List[str]:
    url = f"https://open.feishu.cn/open-apis/bitable/v1/apps/{app_token}/tables/{table_id}/records"
    ids: List[str] = []
    page_token = None
    while True:
        params = {"page_size": 200}
        if page_token: params["page_token"] = page_token
        data = feishu_get(url, token, params=params)
        items = (data.get("data") or {}).get("items") or []
        for it in items:
            rid = it.get("record_id") or it.get("id")
            if rid: ids.append(rid)
        has_more = (data.get("data") or {}).get("has_more")
        page_token = (data.get("data") or {}).get("page_token")
        if steps is not None:
            steps.append(f"获取记录ID：累积 {len(ids)} 条")
        if not has_more:
            break
        time.sleep(0.25)
    return ids

def feishu_clear_table(app_token: str, table_id: str, token: str, steps: List[str]) -> None:
    ids = feishu_list_all_record_ids(app_token, table_id, token, steps)
    if not ids:
        steps.append("表中无旧数据，无需清理")
        return
    steps.append(f"检测到 {len(ids)} 条旧记录，开始删除…")
    url = f"https://open.feishu.cn/open-apis/bitable/v1/apps/{app_token}/tables/{table_id}/records/batch_delete"
    for i in range(0, len(ids), 500):
        chunk = ids[i:i+500]
        feishu_post(url, token, {"records": chunk})
        steps.append(f"已删除 {i+len(chunk)}/{len(ids)}")
        time.sleep(0.3)
    steps.append("旧数据清理完毕")

def feishu_batch_create(app_token: str, table_id: str, token: str, records: List[Dict[str, Any]], steps: List[str]) -> None:
    if not records:
        steps.append("无数据需要写入")
        return
    url = f"https://open.feishu.cn/open-apis/bitable/v1/apps/{app_token}/tables/{table_id}/records/batch_create"
    total = len(records)
    steps.append(f"开始写入 {total} 条数据…（{FEISHU_BATCH_SIZE}/批）")
    for i in range(0, total, FEISHU_BATCH_SIZE):
        chunk = records[i:i+FEISHU_BATCH_SIZE]
        payload = {"records": [{"fields": rec} for rec in chunk]}
        feishu_post(url, token, payload)
        steps.append(f"已写入 {i+len(chunk)}/{total}")
        time.sleep(0.35)
    steps.append("写入完成")

def feishu_batch_update(app_token: str, table_id: str, token: str, updates: List[Tuple[str, Dict[str, Any]]], steps: List[str]) -> None:
    """updates: [(record_id, fields), ...] 仅更新提供的字段，其它不动"""
    if not updates:
        return
    url = f"https://open.feishu.cn/open-apis/bitable/v1/apps/{app_token}/tables/{table_id}/records/batch_update"
    total = len(updates)
    steps.append(f"开始更新 {total} 条记录…（{FEISHU_BATCH_SIZE}/批）")
    for i in range(0, total, FEISHU_BATCH_SIZE):
        chunk = updates[i:i+FEISHU_BATCH_SIZE]
        payload = {"records": [{"record_id": rid, "fields": flds} for rid, flds in chunk]}
        feishu_post(url, token, payload)
        steps.append(f"已更新 {i+len(chunk)}/{total}")
        time.sleep(0.35)
    steps.append("更新完成")

# =========================
# 衡石（Henshi）Token 与数据拉取
# =========================
# 获取衡石的 client_credentials token 并分页拉取数据，支持网络异常的重试与日志记录。
def get_henshi_token(steps: List[str]) -> str:
    token_url = f"{HNSHI_BASE_URL.rstrip('/')}/api/oauth2/server/tokens"
    headers = {"Accept": "application/json", "Content-Type": "application/x-www-form-urlencoded"}
    payload = {"grant_type": "client_credentials", "client_id": HNSHI_CLIENT_ID, "client_secret": HNSHI_CLIENT_SECRET}
    r = SESSION.post(token_url, headers=headers, data=payload, timeout=DEFAULT_TIMEOUT)
    if r.status_code != 200:
        http_raise(f"获取衡石Token失败(HTTP): {r.text}")
    data = r.json()
    access_token = data.get("access_token")
    if not access_token:
        http_raise(f"获取衡石Token失败: {data}")
    steps.append("获取衡石 Token 成功")
    return access_token

def henshi_fetch_all(henshi_token: str, base_url: str, endpoint: str, steps: list[str]) -> list[dict]:
    data_url = f"{base_url.rstrip('/')}/{endpoint.lstrip('/')}"
    headers = {"Authorization": f"Bearer {henshi_token}"}
    all_records, offset = [], 0
    steps.append(f"从衡石拉取数据：{endpoint}")
    while True:
        params = {"offset": offset, "limit": 1000}
        try:
            r = SESSION.get(data_url, headers=headers, params=params, timeout=DEFAULT_TIMEOUT)
        except (SSLError, ReadTimeout, ReqConnError) as e:
            steps.append(f"衡石 GET 网络异常，重建连接重试：{e}")
            tmp = _make_session()
            r = tmp.get(data_url, headers=headers, params=params, timeout=DEFAULT_TIMEOUT)
        if r.status_code != 200:
            http_raise(f"衡石数据接口错误: {r.text}")
        batch = r.json().get("data", {}).get("mapData", [])
        if not batch:
            break
        all_records.extend(batch)
        offset += len(batch)
        steps.append(f"已拉取 {len(all_records)} 条…")
        time.sleep(0.3)
    steps.append(f"拉取完成，共 {len(all_records)} 条")
    return all_records

# =========================
# 字段名宽松对齐与重映射工具
# =========================
# 针对来源系统与目标系统字段名细微差异（空格/全角括号/大小写），提供规范化函数
# 以提高自动匹配命中率，避免因为细微字符差异导致字段无法找到的问题。
def _norm_name(s: str) -> str:
    if not isinstance(s, str):
        return s
    t = s.replace("\u3000", " ")
    t = re.sub(r"\s+", "", t)
    t = t.replace("（", "(").replace("）", ")")
    return t.lower()

def build_feishu_name_map(app_token: str, table_id: str, token: str) -> dict[str, str]:
    name_map: dict[str, str] = {}
    for f in feishu_list_fields(app_token, table_id, token):
        n = f.get("field_name") or f.get("name")
        if n:
            name_map.setdefault(_norm_name(n), n)
    return name_map

def remap_record_keys_to_feishu(rec: dict, feishu_name_map: dict[str, str]) -> dict:
    out = {}
    for k, v in rec.items():
        target = feishu_name_map.get(_norm_name(k))
        if target:
            out[target] = v
    return out

# =========================
# 日期/时间预处理：字符串 → 毫秒时间戳
# =========================
# 提供一组常见的日期时间格式，并尝试把看起来像日期的字符串转换为 Unix 毫秒时间戳。
# 这样写入飞书时可以把日期字段直接写为数值（便于飞书识别为 Date 类型）。
_DATE_PATTERNS = [
    "%Y-%m-%d %H:%M:%S",
    "%Y-%m-%d %H:%M",
    "%Y-%m-%d",
    "%Y/%m/%d",
    "%Y/%m/%d %H:%M:%S",
    "%Y-%m-%dT%H:%M:%S",
    "%Y-%m-%dT%H:%M:%SZ",
]
def _to_ts_ms_if_date_like(val: str) -> int | None:
    s = val.strip()
    if not s:
        return None
    if re.match(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?Z$", s):
        dt = datetime.strptime(s.replace("Z", ""), "%Y-%m-%dT%H:%M:%S").replace(tzinfo=timezone.utc)
        return int(dt.timestamp() * 1000)
    m = re.match(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?([+-]\d{2}:\d{2})$", s)
    if m:
        try:
            dt = datetime.fromisoformat(s)
            return int(dt.timestamp() * 1000)
        except Exception:
            pass
    for fmt in _DATE_PATTERNS:
        try:
            dt = datetime.strptime(s, fmt)
            dt = dt.replace(tzinfo=timezone.utc)
            return int(dt.timestamp() * 1000)
        except ValueError:
            continue
    return None

def preprocess_records_for_feishu(records: list[dict]) -> list[dict]:
    processed: list[dict] = []
    for rec in records:
        new_rec = {}
        for k, v in rec.items():
            if v is None or v == "":
                new_rec[k] = None
                continue
            if isinstance(v, str):
                ts = _to_ts_ms_if_date_like(v)
                new_rec[k] = ts if ts is not None else v
            else:
                new_rec[k] = v
        processed.append(new_rec)
    return processed

# =========================
# 字段筛选（白名单）
# =========================
# 支持通过字段名白名单过滤记录，如果未提供白名单则返回原始记录。
def apply_field_selection(record: Dict[str, Any], selected_names: List[str] | None, include_new: bool) -> Dict[str, Any]:
    if not selected_names:
        return record
    allow = set(selected_names)
    return {k: v for k, v in record.items() if k in allow}

# =========================
# 缺失字段：类型推断 + 自动创建
# =========================
# 通过简单策略推断字段类型（日期/数字/文本），并在飞书表中自动创建缺失字段。
# 注意：自动创建字段会使用待写入数据的原始列名，且尽量避免频繁创建导致 API 限流。
def _infer_field_type(values: List[Any]) -> int:
    """
    简化策略：
    - 只要出现符合日期毫秒范围的 int/float -> 5(Date)
    - 否则若均为数值 -> 2(Number)
    - 其他 -> 1(Text)
    """
    sample = values[:200]
    for v in sample:
        if isinstance(v, (int, float)):
            iv = int(v)
            if 946684800000 <= iv <= 4102444800000:  # 2000-01-01 ~ 2100-01-01
                return 5
    if sample and all(isinstance(v, (int, float)) for v in sample if v is not None):
        return 2
    return 1

def feishu_create_field(app_token: str, table_id: str, token: str, field_name: str, ftype: int) -> None:
    url = f"https://open.feishu.cn/open-apis/bitable/v1/apps/{app_token}/tables/{table_id}/fields"
    payload = {"field_name": field_name, "type": ftype}
    feishu_post(url, token, payload)

def ensure_missing_fields(app_token: str, table_id: str, token: str,
                          records_for_scan: List[Dict[str, Any]],
                          feishu_name_map: Dict[str, str],
                          steps: List[str]) -> Dict[str, str]:
    """扫描待写入记录，找不存在的列 -> 自动创建 -> 更新 name_map"""
    col_values: Dict[str, List[Any]] = {}
    for rec in records_for_scan:
        for k, v in rec.items():
            col_values.setdefault(k, []).append(v)

    created = 0
    for raw_name, vals in col_values.items():
        norm = _norm_name(raw_name)
        if norm in feishu_name_map:
            continue
        ftype = _infer_field_type(vals)
        try:
            feishu_create_field(app_token, table_id, token, raw_name, ftype)
            steps.append(f"已创建字段：{raw_name}（type={ftype}）")
            feishu_name_map[norm] = raw_name
            created += 1
            time.sleep(0.2)
        except HTTPException as e:
            steps.append(f"创建字段失败：{raw_name} → {e.detail}")
        except Exception as e:
            steps.append(f"创建字段失败：{raw_name} → {e}")
    if created == 0:
        steps.append("无缺失字段需要创建")
    return feishu_name_map

# =========================
# 记录扫描：构建合并索引（value -> record_id）
# =========================
# 用于合并更新场景：扫描飞书现有记录并基于合并键构建从键值到 record_id 的索引，
# 以便把待更新记录映射到具体的飞书行进行局部更新。
def feishu_records_iter(app_token: str, table_id: str, token: str, view_id: Optional[str] = None):
    url = f"https://open.feishu.cn/open-apis/bitable/v1/apps/{app_token}/tables/{table_id}/records"
    page_token = None
    while True:
        params = {"page_size": 200}
        if page_token: params["page_token"] = page_token
        if view_id: params["view_id"] = view_id
        data = feishu_get(url, token, params=params)
        items = (data.get("data") or {}).get("items") or []
        for it in items:
            yield it
        if not (data.get("data") or {}).get("has_more"):
            break
        page_token = (data.get("data") or {}).get("page_token")
        time.sleep(0.2)

def feishu_build_merge_index(app_token: str, table_id: str, token: str, merge_key_name: str,
                             steps: List[str], view_id: Optional[str] = None) -> Dict[str, str]:
    idx: Dict[str, str] = {}
    scanned = 0
    for it in feishu_records_iter(app_token, table_id, token, view_id=view_id):
        rid = it.get("record_id") or it.get("id")
        fields = it.get("fields") or {}
        key_val = fields.get(merge_key_name)
        if rid is None:
            continue
        # 注意：不变更值，仅用 str 作为索引 key
        if key_val is not None and key_val != "":
            idx[str(key_val)] = rid
        scanned += 1
        if scanned % 1000 == 0:
            steps.append(f"构建合并索引：已扫描 {scanned} 条")
    steps.append(f"合并索引构建完成，共 {len(idx)} 个键")
    return idx

# =========================
# 执行一次任务（非流式）
# =========================
# run_one 实现了同步任务的完整流程：
# 1) 获取飞书 Token
# 2) 获取衡石 Token 并拉取数据
# 3) 字段选择、预处理（日期转换）
# 4) 自动创建缺失字段、重映射列名
# 5) 根据任务配置选择清表/合并/追加逻辑并批量写入
# 全程通过 steps 列表记录可返回的执行日志，便于前端展示。
@app.post("/admin/run/{task_id}")
def run_one(task_id: str, authorization: Optional[str] = Header(None)):
    _check_token(authorization)
    if task_id not in DB:
        raise HTTPException(status_code=404, detail="Task not found")
    task = DB[task_id]
    steps: List[str] = []
    try:
        steps.append(f"开始执行任务：{task.task_name}")

        feishu_token = get_feishu_tenant_token()
        steps.append("获取飞书 Token 成功")

        henshi_token = get_henshi_token(steps)
        raw_records = henshi_fetch_all(henshi_token, HNSHI_BASE_URL, task.henshi_endpoint, steps)
        if not raw_records:
            steps.append("衡石返回空数据，结束任务")
            return {"ok": True, "task": task.task_name, "steps": steps, "output_preview": []}

        # 1) 字段选择
        selected_names: list[str] | None = None
        if task.selected_field_ids:
            id2name = feishu_field_id_to_name_map(task.feishu_app_token, task.feishu_table_id, feishu_token)
            selected_names = [id2name.get(fid) for fid in task.selected_field_ids if id2name.get(fid)]
            steps.append(f"字段映射：由 {len(task.selected_field_ids)} 个ID映射到 {len(selected_names)} 个字段名")
        filtered = [apply_field_selection(r, selected_names, task.include_new_fields) for r in raw_records]
        if filtered:
            steps.append(f"筛选后样本字段：{list(filtered[0].keys())[:8]}")
        steps.append(f"字段筛选完成：{len(filtered)} 条")

        # 2) 预处理（日期 → 毫秒）
        processed = preprocess_records_for_feishu(filtered)
        steps.append("已将日期/时间字符串转换为毫秒级时间戳")

        # 3) 自动创建缺失字段（按待写入记录）
        name_map = build_feishu_name_map(task.feishu_app_token, task.feishu_table_id, feishu_token)
        steps.append(f"飞书字段名（前8个）：{list(name_map.values())[:8]}")
        name_map = ensure_missing_fields(task.feishu_app_token, task.feishu_table_id, feishu_token, processed, name_map, steps)

        # 4) 键名重映射到飞书真实列名
        remapped = [remap_record_keys_to_feishu(r, name_map) for r in processed]
        if remapped:
            steps.append(f"重命名后样本字段（前8个）：{list(remapped[0].keys())[:8]}")
            if not remapped[0]:
                steps.append("警告：重命名后首条记录无任何匹配字段，请核对飞书字段名与衡石字段名（注意空格/全角括号）")

        # 5) 二次白名单（如果前端勾选了字段ID）
        if task.selected_field_ids:
            id2name = feishu_field_id_to_name_map(task.feishu_app_token, task.feishu_table_id, feishu_token)
            selected_raw_names = [id2name.get(fid) for fid in task.selected_field_ids if id2name.get(fid)]
            allow = set()
            for n in selected_raw_names:
                nn = name_map.get(_norm_name(n))
                if nn:
                    allow.add(nn)
            if allow:
                remapped = [{k: v for k, v in r.items() if k in allow} for r in remapped]
                steps.append(f"按飞书列名白名单二次筛选：{len(allow)} 列；样本列：{list(allow)[:6]}")

        # 6) 清空 or 合并更新 or 直接新增
        if task.clear_before_write:
            steps.append(f"准备清空飞书表（表ID：{task.feishu_table_id}）")
            feishu_clear_table(task.feishu_app_token, task.feishu_table_id, feishu_token, steps)
            feishu_batch_create(task.feishu_app_token, task.feishu_table_id, feishu_token, remapped, steps)
            steps.append("任务完成")
            return {"ok": True, "task": task.task_name, "steps": steps, "output_preview": remapped[:5]}

        # 合并键逻辑
        merge_key_name = None
        if task.merge_key_field_id:
            id2name = feishu_field_id_to_name_map(task.feishu_app_token, task.feishu_table_id, feishu_token)
            merge_key_name = id2name.get(task.merge_key_field_id)
            if not merge_key_name:
                steps.append(f"警告：找不到合并键字段ID={task.merge_key_field_id} 对应的列名，跳过合并更新")
                merge_key_name = None

        if not merge_key_name:
            steps.append("未设置合并键：直接追加新行（不清空）")
            feishu_batch_create(task.feishu_app_token, task.feishu_table_id, feishu_token, remapped, steps)
            steps.append("任务完成")
            return {"ok": True, "task": task.task_name, "steps": steps, "output_preview": remapped[:5]}

        # 7) 基于合并键的增量更新
        steps.append(f"使用合并键：{merge_key_name} 进行增量更新")
        idx = feishu_build_merge_index(
            task.feishu_app_token, task.feishu_table_id, feishu_token, merge_key_name, steps, view_id=task.feishu_view_id
        )

        to_create: List[Dict[str, Any]] = []
        to_update: List[Tuple[str, Dict[str, Any]]] = []

        for rec in remapped:
            key_val = rec.get(merge_key_name)
            if key_val is None or key_val == "":
                # 无键值，无法合并，走新增
                to_create.append(rec)
                continue
            rid = idx.get(str(key_val))
            if rid:
                # 更新：为了不“清空”手填列，避免把 None 发给飞书，更新只发非 None 字段
                upd_fields = {k: v for k, v in rec.items() if v is not None}
                if upd_fields:
                    to_update.append((rid, upd_fields))
            else:
                to_create.append(rec)

        steps.append(f"待更新：{len(to_update)} 条；待新增：{len(to_create)} 条")
        if to_update:
            feishu_batch_update(task.feishu_app_token, task.feishu_table_id, feishu_token, to_update, steps)
        if to_create:
            feishu_batch_create(task.feishu_app_token, task.feishu_table_id, feishu_token, to_create, steps)

        steps.append("任务完成")
        return {"ok": True, "task": task.task_name, "steps": steps, "output_preview": (to_create[:2] if to_create else remapped[:2])}
    except HTTPException as e:
        steps.append(f"执行出错（HTTP）：{e.detail}")
        return {"ok": False, "task": task.task_name, "steps": steps, "error": str(e.detail)}
    except Exception as e:
        steps.append(f"执行出错（异常）：{e}")
        return {"ok": False, "task": task.task_name, "steps": steps, "error": str(e)}

# =========================
# SSE（Server-Sent Events）：任务执行的流式输出
# =========================
# run_one_streaming_generator 以生成器形式逐步产出执行日志，配合 StreamingResponse
# 可在前端实时展示任务进度。注意 EventSource 不支持自定义 Header，因此该接口
# 改为通过 query 参数 token 进行简单鉴权（可选）。
def run_one_streaming_generator(task_id: str):
    """每做一步就推送一行"""
    if task_id not in DB:
        yield f"data: {json.dumps('Task not found', ensure_ascii=False)}\n\n"
        yield "data: [END]\n\n"
        return

    task = DB[task_id]
    steps: list[str] = []

    def emit(msg: str):
        steps.append(msg)
        return f"data: {json.dumps(msg, ensure_ascii=False)}\n\n"

    try:
        yield emit(f"开始执行任务：{task.task_name}")

        feishu_token = get_feishu_tenant_token()
        yield emit("获取飞书 Token 成功")

        henshi_token = get_henshi_token(steps)
        yield emit("获取衡石 Token 成功")

        raw_records = henshi_fetch_all(henshi_token, HNSHI_BASE_URL, task.henshi_endpoint, steps)
        for s in steps:
            yield f"data: {json.dumps(s, ensure_ascii=False)}\n\n"
        steps.clear()

        if not raw_records:
            yield emit("衡石返回空数据，结束任务")
            yield "data: [END]\n\n"
            return

        selected_names = None
        if task.selected_field_ids:
            id2name = feishu_field_id_to_name_map(task.feishu_app_token, task.feishu_table_id, feishu_token)
            selected_names = [id2name.get(fid) for fid in task.selected_field_ids if id2name.get(fid)]
            yield emit(f"字段映射：由 {len(task.selected_field_ids)} 个ID映射到 {len(selected_names)} 个字段名")

        filtered = [apply_field_selection(r, selected_names, task.include_new_fields) for r in raw_records]
        if filtered:
            yield emit(f"筛选后样本字段：{list(filtered[0].keys())[:8]}")
        yield emit(f"字段筛选完成：{len(filtered)} 条")

        processed = preprocess_records_for_feishu(filtered)
        yield emit("已将日期/时间字符串转换为毫秒级时间戳")

        name_map = build_feishu_name_map(task.feishu_app_token, task.feishu_table_id, feishu_token)
        yield emit(f"飞书字段名（前8个）：{list(name_map.values())[:8]}")
        name_map = ensure_missing_fields(task.feishu_app_token, task.feishu_table_id, feishu_token, processed, name_map, steps)
        for s in steps:
            yield f"data: {json.dumps(s, ensure_ascii=False)}\n\n"
        steps.clear()

        remapped = [remap_record_keys_to_feishu(r, name_map) for r in processed]
        if remapped:
            yield emit(f"重命名后样本字段（前8个）：{list(remapped[0].keys())[:8]}")
            if not remapped[0]:
                yield emit("警告：重命名后首条记录无任何匹配字段，请核对飞书字段名与衡石字段名（注意空格/全角括号）")

        if task.selected_field_ids:
            id2name = feishu_field_id_to_name_map(task.feishu_app_token, task.feishu_table_id, feishu_token)
            selected_raw_names = [id2name.get(fid) for fid in task.selected_field_ids if id2name.get(fid)]
            allow = set()
            for n in selected_raw_names:
                nn = name_map.get(_norm_name(n))
                if nn:
                    allow.add(nn)
            if allow:
                remapped = [{k: v for k, v in r.items() if k in allow} for r in remapped]
                yield emit(f"按飞书列名白名单二次筛选：{len(allow)} 列；样本列：{list(allow)[:6]}")

        # 清空写入 or 合并更新
        if task.clear_before_write:
            yield emit(f"准备清空飞书表（表ID：{task.feishu_table_id}）")
            feishu_clear_table(task.feishu_app_token, task.feishu_table_id, feishu_token, steps)
            for s in steps:
                yield f"data: {json.dumps(s, ensure_ascii=False)}\n\n"
            steps.clear()
            # 直接新增
            if not remapped:
                yield emit("无数据需要写入")
            else:
                url = f"https://open.feishu.cn/open-apis/bitable/v1/apps/{task.feishu_app_token}/tables/{task.feishu_table_id}/records/batch_create"
                total = len(remapped)
                yield emit(f"开始写入 {total} 条数据…（{FEISHU_BATCH_SIZE}/批）")
                for i in range(0, total, FEISHU_BATCH_SIZE):
                    chunk = remapped[i:i+FEISHU_BATCH_SIZE]
                    payload = {"records": [{"fields": rec} for rec in chunk]}
                    feishu_post(url, feishu_token, payload)
                    yield emit(f"已写入 {i+len(chunk)}/{total}")
                    time.sleep(0.35)
                yield emit("写入完成")
            yield emit("任务完成")
            yield "data: [END]\n\n"
            return

        # 合并键
        merge_key_name = None
        if task.merge_key_field_id:
            id2name = feishu_field_id_to_name_map(task.feishu_app_token, task.feishu_table_id, feishu_token)
            merge_key_name = id2name.get(task.merge_key_field_id)
            if not merge_key_name:
                yield emit(f"警告：找不到合并键字段ID={task.merge_key_field_id} 对应的列名，跳过合并更新")
                merge_key_name = None

        if not merge_key_name:
            # 直接新增
            if not remapped:
                yield emit("无数据需要写入")
            else:
                url = f"https://open.feishu.cn/open-apis/bitable/v1/apps/{task.feishu_app_token}/tables/{task.feishu_table_id}/records/batch_create"
                total = len(remapped)
                yield emit(f"未设置合并键：直接追加新行，共 {total} 条（{FEISHU_BATCH_SIZE}/批）")
                for i in range(0, total, FEISHU_BATCH_SIZE):
                    chunk = remapped[i:i+FEISHU_BATCH_SIZE]
                    payload = {"records": [{"fields": rec} for rec in chunk]}
                    feishu_post(url, feishu_token, payload)
                    yield emit(f"已写入 {i+len(chunk)}/{total}")
                    time.sleep(0.35)
                yield emit("写入完成")
            yield emit("任务完成")
            yield "data: [END]\n\n"
            return

        # 增量更新
        yield emit(f"使用合并键：{merge_key_name} 进行增量更新")
        idx = feishu_build_merge_index(task.feishu_app_token, task.feishu_table_id, feishu_token, merge_key_name, steps, view_id=task.feishu_view_id)
        for s in steps:
            yield f"data: {json.dumps(s, ensure_ascii=False)}\n\n"
        steps.clear()

        to_create: List[Dict[str, Any]] = []
        to_update: List[Tuple[str, Dict[str, Any]]] = []
        for rec in remapped:
            key_val = rec.get(merge_key_name)
            if key_val is None or key_val == "":
                to_create.append(rec)
                continue
            rid = idx.get(str(key_val))
            if rid:
                upd_fields = {k: v for k, v in rec.items() if v is not None}
                if upd_fields:
                    to_update.append((rid, upd_fields))
            else:
                to_create.append(rec)

        yield emit(f"待更新：{len(to_update)} 条；待新增：{len(to_create)} 条")
        if to_update:
            feishu_batch_update(task.feishu_app_token, task.feishu_table_id, feishu_token, to_update, steps)
            for s in steps: yield f"data: {json.dumps(s, ensure_ascii=False)}\n\n"
            steps.clear()
        if to_create:
            url = f"https://open.feishu.cn/open-apis/bitable/v1/apps/{task.feishu_app_token}/tables/{task.feishu_table_id}/records/batch_create"
            total = len(to_create)
            yield emit(f"开始写入 {total} 条新增数据…（{FEISHU_BATCH_SIZE}/批）")
            for i in range(0, total, FEISHU_BATCH_SIZE):
                chunk = to_create[i:i+FEISHU_BATCH_SIZE]
                payload = {"records": [{"fields": rec} for rec in chunk]}
                feishu_post(url, feishu_token, payload)
                yield emit(f"已写入 {i+len(chunk)}/{total}")
                time.sleep(0.35)
            yield emit("写入完成")

        yield emit("任务完成")
    except HTTPException as e:
        yield f"data: {json.dumps(f'执行出错（HTTP）：{e.detail}', ensure_ascii=False)}\n\n"
    except Exception as e:
        yield f"data: {json.dumps(f'执行出错（异常）：{str(e)}', ensure_ascii=False)}\n\n"
    finally:
        yield "data: [END]\n\n"

@app.get("/admin/run/{task_id}/stream")
def run_task_stream(task_id: str, request: Request):
    # EventSource 不带 Header，这里改 query token（可选）
    token = request.query_params.get("token")
    if API_BEARER_TOKEN and token != API_BEARER_TOKEN:
        raise HTTPException(status_code=401, detail="Unauthorized")
    headers = {"Cache-Control": "no-cache", "Connection": "keep-alive", "X-Accel-Buffering": "no"}
    return StreamingResponse(run_one_streaming_generator(task_id), media_type="text/event-stream", headers=headers)

# =========================
# 运行全部任务（一次性 & 流式）
# =========================
# 提供同步运行全部任务的入口，以及对应的流式运行版本，用于批量执行并返回合并日志。
@app.post("/admin/run-all")
def run_all(authorization: Optional[str] = Header(None)):
    _check_token(authorization)
    all_steps: list[str] = []
    ok = True
    for task in DB.values():
        all_steps.append(f"====== 开始任务：{task.task_name} ======")
        try:
            res = run_one(task.id or "")
            all_steps.extend(res.get("steps", []))
            if not res.get("ok", False):
                ok = False
        except Exception as e:
            ok = False
            all_steps.append(f"执行出错：{e}")
        all_steps.append(f"====== 结束任务：{task.task_name} ======")
    return {"ok": ok, "steps": all_steps}

def run_all_streaming_generator():
    if not DB:
        yield f"data: {json.dumps('没有可执行的任务', ensure_ascii=False)}\n\n"
        yield "data: [END]\n\n"
        return
    try:
        for task_id, task in DB.items():
            yield f"data: {json.dumps(f'====== 开始任务：{task.task_name} ======', ensure_ascii=False)}\n\n"
            for chunk in run_one_streaming_generator(task_id):
                if chunk.strip() == "data: [END]":
                    continue
                yield chunk
            yield f"data: {json.dumps(f'====== 结束任务：{task.task_name} ======', ensure_ascii=False)}\n\n"
    except HTTPException as e:
        yield f"data: {json.dumps(f'执行出错（HTTP）：{e.detail}', ensure_ascii=False)}\n\n"
    except Exception as e:
        yield f"data: {json.dumps(f'执行出错（异常）：{str(e)}', ensure_ascii=False)}\n\n"
    finally:
        yield "data: [END]\n\n"

@app.get("/admin/run-all/stream")
def run_all_stream(request: Request):
    token = request.query_params.get("token")
    if API_BEARER_TOKEN and token != API_BEARER_TOKEN:
        raise HTTPException(status_code=401, detail="Unauthorized")
    headers = {"Cache-Control": "no-cache", "Connection": "keep-alive", "X-Accel-Buffering": "no"}
    return StreamingResponse(run_all_streaming_generator(), media_type="text/event-stream", headers=headers)

# =========================
# 任务 CRUD
# =========================
# 提供最小的任务管理能力：列出、创建、更新、删除任务。当前使用内存存储，仅适用于开发或短期运行。
@app.get("/admin/tasks")
def list_all_tasks(authorization: Optional[str] = Header(None)):
    _check_token(authorization)
    return list(DB.values())

@app.post("/admin/tasks")
def create_task(task: Task, authorization: Optional[str] = Header(None)):
    _check_token(authorization)
    new_id = str(int(time.time() * 1000))
    task.id = new_id
    DB[new_id] = task
    return task

@app.patch("/admin/tasks/{task_id}")
def update_task(task_id: str, patch: Dict[str, Any], authorization: Optional[str] = Header(None)):
    _check_token(authorization)
    if task_id not in DB:
        raise HTTPException(status_code=404, detail="Task not found")
    old = DB[task_id].dict()
    old.update(patch)
    DB[task_id] = Task(**old)
    return DB[task_id]

@app.delete("/admin/tasks/{task_id}")
def delete_task(task_id: str, authorization: Optional[str] = Header(None)):
    _check_token(authorization)
    if task_id in DB:
        del DB[task_id]
    return {"ok": True}

# =========================
# 飞书: 表/视图/字段（前端联动）
# =========================
# 前端在展示任务配置页面时会调用这些接口以拉取目标 app 下的表视图与字段信息，
# 便于用户在 UI 上选择表、视图与字段 ID 做进一步配置。
@app.get("/admin/feishu/{app_token}/tables")
def api_list_tables(app_token: str, authorization: Optional[str] = Header(None)):
    _check_token(authorization)
    token = get_feishu_tenant_token()
    tables = feishu_list_tables(app_token, token)
    return {"tables": [{"id": t.get("table_id") or t.get("id"), "name": t.get("name")} for t in tables]}

@app.get("/admin/feishu/{app_token}/tables/{table_id}/views")
def api_list_views(app_token: str, table_id: str, authorization: Optional[str] = Header(None)):
    _check_token(authorization)
    token = get_feishu_tenant_token()
    views = feishu_list_views(app_token, table_id, token)
    return {"views": [{"id": v.get("view_id") or v.get("id"), "name": v.get("name")} for v in views]}

@app.get("/admin/feishu/{app_token}/tables/{table_id}/fields")
def api_list_fields(app_token: str, table_id: str, view_id: Optional[str] = Query(default=None), authorization: Optional[str] = Header(None)):
    _check_token(authorization)
    token = get_feishu_tenant_token()
    fields = feishu_list_fields(app_token, table_id, token)
    return {"fields": [{"id": f.get("field_id") or f.get("id"), "name": f.get("field_name") or f.get("name"), "type": f.get("type")} for f in fields]}

# =========================
# 健康检查
# =========================
# 简单的健康检查路由，用于确认服务在线。
@app.get("/health")
def health():
    return {"ok": True}
