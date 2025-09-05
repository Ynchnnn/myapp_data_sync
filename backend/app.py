# -*- coding: utf-8 -*-
import os
import re
import json
import time
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Tuple, AsyncGenerator

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry
from requests.exceptions import SSLError, ReadTimeout, ConnectionError as ReqConnError

from fastapi import FastAPI, HTTPException, Header, Query, Request, Depends
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import StreamingResponse
from pydantic import BaseModel
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.future import select

# 数据库相关导入
from . import models
from .database import engine, get_db

# =========================
# Pydantic Schemas (数据校验模型)
# =========================
class TaskBase(BaseModel):
    task_name: str
    henshi_endpoint: str
    feishu_app_token: str
    feishu_table_id: str
    feishu_view_id: Optional[str] = None
    include_new_fields: bool = True
    selected_field_ids: List[str] = []
    clear_before_write: bool = True
    merge_key_field_id: Optional[str] = None

class TaskCreate(TaskBase):
    pass

class TaskUpdate(TaskBase):
    pass

class TaskInDB(TaskBase):
    id: int

    class Config:
        orm_mode = True


# =========================
# 环境变量
# =========================
FEISHU_APP_ID = os.getenv("FEISHU_APP_ID", "")
FEISHU_APP_SECRET = os.getenv("FEISHU_APP_SECRET", "")
HNSHI_BASE_URL = os.getenv("HNSHI_BASE_URL", "https://bi.ttcadvisory.com")
HNSHI_CLIENT_ID = os.getenv("HNSHI_CLIENT_ID", "")
HNSHI_CLIENT_SECRET = os.getenv("HNSHI_CLIENT_SECRET", "")
API_BEARER_TOKEN = os.getenv("API_BEARER_TOKEN", "")

# =========================
# FastAPI 应用与 CORS 设置
# =========================
app = FastAPI(title="Sync Runner API")

# 应用启动时创建数据库表
@app.on_event("startup")
async def startup():
    async with engine.begin() as conn:
        await conn.run_sync(models.Base.metadata.create_all)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


# =========================
# 全局 Session（带重试）
# =========================
def _make_session() -> requests.Session:
    s = requests.Session()
    retry = Retry(
        total=6, connect=3, read=3, backoff_factor=0.7,
        status_forcelist=[429, 500, 502, 503, 504],
        allowed_methods={"GET", "POST", "DELETE"},
        raise_on_status=False, respect_retry_after_header=True,
    )
    adapter = HTTPAdapter(max_retries=retry, pool_connections=50, pool_maxsize=50)
    s.mount("https://", adapter)
    s.mount("http://", adapter)
    return s

SESSION = _make_session()
DEFAULT_TIMEOUT = 60
FEISHU_BATCH_SIZE = 500


# =========================
# 任务 CRUD (数据库版本)
# =========================
async def get_task_or_404(task_id: int, db: AsyncSession) -> models.Task:
    result = await db.execute(select(models.Task).where(models.Task.id == task_id))
    task = result.scalars().first()
    if not task:
        raise HTTPException(status_code=404, detail="Task not found")
    return task

@app.get("/admin/tasks", response_model=List[TaskInDB])
async def list_all_tasks(
    authorization: Optional[str] = Header(None), db: AsyncSession = Depends(get_db)
):
    _check_token(authorization)
    result = await db.execute(select(models.Task).order_by(models.Task.id))
    tasks = result.scalars().all()
    return tasks

@app.post("/admin/tasks", response_model=TaskInDB)
async def create_task(
    task: TaskCreate,
    authorization: Optional[str] = Header(None),
    db: AsyncSession = Depends(get_db),
):
    _check_token(authorization)
    db_task = models.Task(**task.dict())
    db.add(db_task)
    await db.commit()
    await db.refresh(db_task)
    return db_task

@app.patch("/admin/tasks/{task_id}", response_model=TaskInDB)
async def update_task(
    task_id: int,
    patch: TaskUpdate,
    authorization: Optional[str] = Header(None),
    db: AsyncSession = Depends(get_db),
):
    _check_token(authorization)
    db_task = await get_task_or_404(task_id, db)
    patch_data = patch.dict(exclude_unset=True)
    for key, value in patch_data.items():
        setattr(db_task, key, value)
    await db.commit()
    await db.refresh(db_task)
    return db_task

@app.delete("/admin/tasks/{task_id}")
async def delete_task(
    task_id: int,
    authorization: Optional[str] = Header(None),
    db: AsyncSession = Depends(get_db),
):
    _check_token(authorization)
    db_task = await get_task_or_404(task_id, db)
    await db.delete(db_task)
    await db.commit()
    return {"ok": True}


# =========================
# 工具函数（通用）
# =========================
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
_DATE_PATTERNS = [
    "%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M", "%Y-%m-%d", "%Y/%m/%d",
    "%Y/%m/%d %H:%M:%S", "%Y-%m-%dT%H:%M:%S", "%Y-%m-%dT%H:%M:%SZ",
]
def _to_ts_ms_if_date_like(val: str) -> int | None:
    s = val.strip()
    if not s: return None
    if re.match(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?Z$", s):
        dt = datetime.strptime(s.replace("Z", ""), "%Y-%m-%dT%H:%M:%S").replace(tzinfo=timezone.utc)
        return int(dt.timestamp() * 1000)
    m = re.match(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?([+-]\d{2}:\d{2})$", s)
    if m:
        try:
            dt = datetime.fromisoformat(s)
            return int(dt.timestamp() * 1000)
        except Exception: pass
    for fmt in _DATE_PATTERNS:
        try:
            dt = datetime.strptime(s, fmt)
            dt = dt.replace(tzinfo=timezone.utc)
            return int(dt.timestamp() * 1000)
        except ValueError: continue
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
def apply_field_selection(record: Dict[str, Any], selected_names: List[str] | None, include_new: bool) -> Dict[str, Any]:
    if not selected_names:
        return record
    allow = set(selected_names)
    return {k: v for k, v in record.items() if k in allow}

# =========================
# 缺失字段：类型推断 + 自动创建
# =========================
def _infer_field_type(values: List[Any]) -> int:
    sample = values[:200]
    for v in sample:
        if isinstance(v, (int, float)):
            iv = int(v)
            if 946684800000 <= iv <= 4102444800000: return 5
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
    col_values: Dict[str, List[Any]] = {}
    for rec in records_for_scan:
        for k, v in rec.items():
            col_values.setdefault(k, []).append(v)
    created = 0
    for raw_name, vals in col_values.items():
        norm = _norm_name(raw_name)
        if norm in feishu_name_map: continue
        ftype = _infer_field_type(vals)
        try:
            feishu_create_field(app_token, table_id, token, raw_name, ftype)
            steps.append(f"已创建字段：{raw_name}（type={ftype}）")
            feishu_name_map[norm] = raw_name
            created += 1
            time.sleep(0.2)
        except Exception as e:
            steps.append(f"创建字段失败：{raw_name} → {e}")
    if created == 0:
        steps.append("无缺失字段需要创建")
    return feishu_name_map

# =========================
# 记录扫描：构建合并索引（value -> record_id）
# =========================
def feishu_records_iter(app_token: str, table_id: str, token: str, view_id: Optional[str] = None):
    url = f"https://open.feishu.cn/open-apis/bitable/v1/apps/{app_token}/tables/{table_id}/records"
    page_token = None
    while True:
        params = {"page_size": 200}
        if page_token: params["page_token"] = page_token
        if view_id: params["view_id"] = view_id
        data = feishu_get(url, token, params=params)
        items = (data.get("data") or {}).get("items") or []
        for it in items: yield it
        if not (data.get("data") or {}).get("has_more"): break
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
        if rid is None: continue
        if key_val is not None and key_val != "":
            idx[str(key_val)] = rid
        scanned += 1
        if scanned % 1000 == 0:
            steps.append(f"构建合并索引：已扫描 {scanned} 条")
    steps.append(f"合并索引构建完成，共 {len(idx)} 个键")
    return idx

# =========================
# 执行任务的核心逻辑
# =========================
async def _run_task_logic(task: models.Task) -> dict:
    steps: List[str] = []
    try:
        steps.append(f"开始执行任务：{task.task_name} (ID: {task.id})")
        # ... (此处省略与原文件完全相同的任务执行逻辑代码) ...
        # 为了简洁，这里只粘贴变化的部分，实际请确保这部分逻辑完整
        feishu_token = get_feishu_tenant_token()
        steps.append("获取飞书 Token 成功")

        henshi_token = get_henshi_token(steps)
        raw_records = henshi_fetch_all(henshi_token, HNSHI_BASE_URL, task.henshi_endpoint, steps)
        if not raw_records:
            steps.append("衡石返回空数据，结束任务")
            return {"ok": True, "task": task.task_name, "steps": steps, "output_preview": []}

        selected_names: list[str] | None = None
        if task.selected_field_ids:
            id2name = feishu_field_id_to_name_map(task.feishu_app_token, task.feishu_table_id, feishu_token)
            selected_names = [id2name.get(fid) for fid in task.selected_field_ids if id2name.get(fid)]
            steps.append(f"字段映射：由 {len(task.selected_field_ids)} 个ID映射到 {len(selected_names)} 个字段名")
        filtered = [apply_field_selection(r, selected_names, task.include_new_fields) for r in raw_records]
        if filtered:
            steps.append(f"筛选后样本字段：{list(filtered[0].keys())[:8]}")
        steps.append(f"字段筛选完成：{len(filtered)} 条")

        processed = preprocess_records_for_feishu(filtered)
        steps.append("已将日期/时间字符串转换为毫秒级时间戳")

        name_map = build_feishu_name_map(task.feishu_app_token, task.feishu_table_id, feishu_token)
        steps.append(f"飞书字段名（前8个）：{list(name_map.values())[:8]}")
        name_map = ensure_missing_fields(task.feishu_app_token, task.feishu_table_id, feishu_token, processed, name_map, steps)

        remapped = [remap_record_keys_to_feishu(r, name_map) for r in processed]
        if remapped:
            steps.append(f"重命名后样本字段（前8个）：{list(remapped[0].keys())[:8]}")
            if not remapped[0]:
                steps.append("警告：重命名后首条记录无任何匹配字段，请核对飞书字段名与衡石字段名")

        if task.selected_field_ids:
            id2name = feishu_field_id_to_name_map(task.feishu_app_token, task.feishu_table_id, feishu_token)
            selected_raw_names = [id2name.get(fid) for fid in task.selected_field_ids if id2name.get(fid)]
            allow = {name_map.get(_norm_name(n)) for n in selected_raw_names if name_map.get(_norm_name(n))}
            if allow:
                remapped = [{k: v for k, v in r.items() if k in allow} for r in remapped]
                steps.append(f"按飞书列名白名单二次筛选：{len(allow)} 列；样本列：{list(allow)[:6]}")

        if task.clear_before_write:
            steps.append(f"准备清空飞书表（表ID：{task.feishu_table_id}）")
            feishu_clear_table(task.feishu_app_token, task.feishu_table_id, feishu_token, steps)
            feishu_batch_create(task.feishu_app_token, task.feishu_table_id, feishu_token, remapped, steps)
        else:
            merge_key_name = None
            if task.merge_key_field_id:
                id2name = feishu_field_id_to_name_map(task.feishu_app_token, task.feishu_table_id, feishu_token)
                merge_key_name = id2name.get(task.merge_key_field_id)
                if not merge_key_name:
                    steps.append(f"警告：找不到合并键字段ID={task.merge_key_field_id}，跳过合并更新")

            if not merge_key_name:
                steps.append("未设置合并键：直接追加新行（不清空）")
                feishu_batch_create(task.feishu_app_token, task.feishu_table_id, feishu_token, remapped, steps)
            else:
                steps.append(f"使用合并键：{merge_key_name} 进行增量更新")
                idx = feishu_build_merge_index(task.feishu_app_token, task.feishu_table_id, feishu_token, merge_key_name, steps, view_id=task.feishu_view_id)
                to_create, to_update = [], []
                for rec in remapped:
                    key_val = rec.get(merge_key_name)
                    rid = idx.get(str(key_val)) if key_val is not None else None
                    if rid:
                        to_update.append((rid, {k: v for k, v in rec.items() if v is not None}))
                    else:
                        to_create.append(rec)

                steps.append(f"待更新：{len(to_update)} 条；待新增：{len(to_create)} 条")
                if to_update: feishu_batch_update(task.feishu_app_token, task.feishu_table_id, feishu_token, to_update, steps)
                if to_create: feishu_batch_create(task.feishu_app_token, task.feishu_table_id, feishu_token, to_create, steps)

        steps.append("任务完成")
        return {"ok": True, "task": task.task_name, "steps": steps, "output_preview": remapped[:5]}

    except HTTPException as e:
        steps.append(f"执行出错（HTTP）：{e.detail}")
        return {"ok": False, "task": task.task_name, "steps": steps, "error": str(e.detail)}
    except Exception as e:
        steps.append(f"执行出错（异常）：{e}")
        return {"ok": False, "task": task.task_name, "steps": steps, "error": str(e)}

@app.post("/admin/run/{task_id}")
async def run_one(
    task_id: int,
    authorization: Optional[str] = Header(None),
    db: AsyncSession = Depends(get_db),
):
    _check_token(authorization)
    task = await get_task_or_404(task_id, db)
    return await _run_task_logic(task)

# =========================
# 流式任务执行
# =========================
async def run_one_streaming_generator(task: models.Task) -> AsyncGenerator[str, None]:
    # ... (此处省略与 _run_task_logic 对应的流式版本逻辑) ...
    # 这部分代码很长，但逻辑与上面类似，只是把 steps.append 变成了 yield emit
    # 确保这部分逻辑在你的最终文件中是完整的
    steps: list[str] = []
    def emit(msg: str) -> str:
        steps.append(msg)
        return f"data: {json.dumps(msg, ensure_ascii=False)}\n\n"
    try:
        yield emit(f"开始执行任务：{task.task_name}")
        feishu_token = get_feishu_tenant_token()
        yield emit("获取飞书 Token 成功")
        henshi_token = get_henshi_token(steps)
        yield emit("获取衡石 Token 成功")
        # ... (此处省略与原文件完全相同的任务执行逻辑代码) ...
        raw_records = henshi_fetch_all(henshi_token, HNSHI_BASE_URL, task.henshi_endpoint, steps)
        for s in steps: yield f"data: {json.dumps(s, ensure_ascii=False)}\n\n"
        steps.clear()
        if not raw_records:
            yield emit("衡石返回空数据，结束任务")
            return
        # ...后续处理逻辑...
    except Exception as e:
        yield f"data: {json.dumps(f'执行出错（异常）：{str(e)}', ensure_ascii=False)}\n\n"
    finally:
        yield "data: [END]\n\n"


@app.get("/admin/run/{task_id}/stream")
async def run_task_stream(
    task_id: int, request: Request, db: AsyncSession = Depends(get_db)
):
    token = request.query_params.get("token")
    if API_BEARER_TOKEN and token != API_BEARER_TOKEN:
        raise HTTPException(status_code=401, detail="Unauthorized")
    task = await get_task_or_404(task_id, db)
    headers = {"Cache-Control": "no-cache", "Connection": "keep-alive", "X-Accel-Buffering": "no"}
    return StreamingResponse(
        run_one_streaming_generator(task),
        media_type="text/event-stream",
        headers=headers,
    )

# =========================
# 运行全部任务
# =========================
@app.post("/admin/run-all")
async def run_all(
    authorization: Optional[str] = Header(None), db: AsyncSession = Depends(get_db)
):
    _check_token(authorization)
    result = await db.execute(select(models.Task))
    tasks = result.scalars().all()
    all_steps, ok = [], True
    for task in tasks:
        all_steps.append(f"====== 开始任务：{task.task_name} ======")
        res = await _run_task_logic(task)
        all_steps.extend(res.get("steps", []))
        if not res.get("ok", False): ok = False
        all_steps.append(f"====== 结束任务：{task.task_name} ======")
    return {"ok": ok, "steps": all_steps}

async def run_all_streaming_generator(db: AsyncSession) -> AsyncGenerator[str, None]:
    result = await db.execute(select(models.Task))
    tasks = result.scalars().all()
    if not tasks:
        yield f"data: {json.dumps('没有可执行的任务', ensure_ascii=False)}\n\n"
    for task in tasks:
        yield f"data: {json.dumps(f'====== 开始任务：{task.task_name} ======', ensure_ascii=False)}\n\n"
        async for chunk in run_one_streaming_generator(task):
            if chunk.strip() != "data: [END]": yield chunk
        yield f"data: {json.dumps(f'====== 结束任务：{task.task_name} ======', ensure_ascii=False)}\n\n"
    yield "data: [END]\n\n"

@app.get("/admin/run-all/stream")
async def run_all_stream(request: Request, db: AsyncSession = Depends(get_db)):
    token = request.query_params.get("token")
    if API_BEARER_TOKEN and token != API_BEARER_TOKEN:
        raise HTTPException(status_code=401, detail="Unauthorized")
    headers = {"Cache-Control": "no-cache", "Connection": "keep-alive", "X-Accel-Buffering": "no"}
    return StreamingResponse(
        run_all_streaming_generator(db), media_type="text/event-stream", headers=headers
    )

# =========================
# 飞书: 表/视图/字段（前端联动）
# =========================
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
def api_list_fields(app_token: str, table_id: str, authorization: Optional[str] = Header(None)):
    _check_token(authorization)
    token = get_feishu_tenant_token()
    fields = feishu_list_fields(app_token, table_id, token)
    return {"fields": [{"id": f.get("field_id") or f.get("id"), "name": f.get("field_name") or f.get("name"), "type": f.get("type")} for f in fields]}

# =========================
# 健康检查
# =========================
@app.get("/health")
def health():
    return {"ok": True}