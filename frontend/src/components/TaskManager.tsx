import React, { useEffect, useMemo, useState } from "react";
import "../ui-luxe.css";

/** ---- 类型 ---- */
type Task = {
  id?: string;
  task_name: string;
  henshi_endpoint: string;
  feishu_app_token: string;
  feishu_table_id: string;
  feishu_view_id?: string;
  include_new_fields: boolean;
  selected_field_ids: string[];
  clear_before_write?: boolean;
  merge_key_field_id?: string | null;
};

type RunResult = {
  ok: boolean;
  task?: string;
  steps?: string[];
  error?: string;
};
type FeishuItem = { id: string; name: string };
type FeishuField = { id: string; name: string; type?: number };

const API_BASE = "http://localhost:8000";
const AUTH_TOKEN = ""; // 如果后端启用了 API_BEARER_TOKEN，这里填相同值

/** ---- 通用请求 ---- */
async function api<T>(path: string, init?: RequestInit): Promise<T> {
  const headers: Record<string, string> = {
    "Content-Type": "application/json",
    ...(init?.headers as any),
  };
  if (AUTH_TOKEN) headers["Authorization"] = `Bearer ${AUTH_TOKEN}`;
  const r = await fetch(`${API_BASE}${path}`, { ...init, headers });
  const text = await r.text();
  if (!r.ok) throw new Error(text || `HTTP ${r.status}`);
  return text ? (JSON.parse(text) as T) : (undefined as any);
}

const listTasks = () => api<Task[]>("/admin/tasks");
const createTask = (t: Task) =>
  api<Task>("/admin/tasks", { method: "POST", body: JSON.stringify(t) });
const updateTask = (id: string, patch: Partial<Task>) =>
  api<Task>(`/admin/tasks/${id}`, {
    method: "PATCH",
    body: JSON.stringify(patch),
  });
const deleteTaskApi = (id: string) =>
  api<{ ok: boolean }>(`/admin/tasks/${id}`, { method: "DELETE" });
const runOnce = (id: string) =>
  api<RunResult>(`/admin/run/${id}`, { method: "POST" });

const fetchTables = (appToken: string) =>
  api<{ tables: FeishuItem[] }>(`/admin/feishu/${appToken}/tables`);
const fetchViews = (appToken: string, tableId: string) =>
  api<{ views: FeishuItem[] }>(
    `/admin/feishu/${appToken}/tables/${tableId}/views`
  );
const fetchFields = (appToken: string, tableId: string) =>
  api<{ fields: FeishuField[] }>(
    `/admin/feishu/${appToken}/tables/${tableId}/fields`
  );

/** ---- 轻量缓存（前端） ---- */
const tableCache = new Map<string, Map<string, string>>(); // appToken -> (tableId -> name)
const fieldNameCache = new Map<string, Map<string, string>>(); // `${appToken}:${tableId}` -> (fieldId -> name)

function useTableName(appToken: string, tableId: string | undefined) {
  const [name, setName] = useState<string>("");
  useEffect(() => {
    if (!appToken || !tableId) return;
    const cachedByApp = tableCache.get(appToken);
    if (cachedByApp && cachedByApp.has(tableId)) {
      setName(cachedByApp.get(tableId) || "");
      return;
    }
    fetchTables(appToken)
      .then((res) => {
        const map = tableCache.get(appToken) || new Map<string, string>();
        (res.tables || []).forEach((t) => map.set(t.id, t.name));
        tableCache.set(appToken, map);
        setName(map.get(tableId) || "");
      })
      .catch(() => setName(""));
  }, [appToken, tableId]);
  return name;
}

function useFieldName(
  appToken: string,
  tableId: string | undefined,
  fieldId: string | null | undefined
) {
  const [name, setName] = useState<string>("");
  useEffect(() => {
    if (!appToken || !tableId || !fieldId) {
      setName("");
      return;
    }
    const key = `${appToken}:${tableId}`;
    const cached = fieldNameCache.get(key);
    if (cached?.has(fieldId)) {
      setName(cached.get(fieldId) || "");
      return;
    }
    fetchFields(appToken, tableId)
      .then((res) => {
        const map = fieldNameCache.get(key) || new Map<string, string>();
        (res.fields || []).forEach((f) => map.set(f.id, f.name));
        fieldNameCache.set(key, map);
        setName(map.get(fieldId) || "");
      })
      .catch(() => setName(""));
  }, [appToken, tableId, fieldId]);
  return name;
}

/** ---- 小工具 ---- */
const copyText = async (txt: string) => {
  try {
    await navigator.clipboard.writeText(txt);
    alert("已复制到剪贴板");
  } catch {
    alert("复制失败");
  }
};

/** ---- 任务表单（样式一致，逻辑不变） ---- */
function TaskForm({
  value,
  onCancel,
  onSaved,
}: {
  value?: Task;
  onCancel: () => void;
  onSaved: (t: Task) => void;
}) {
  const [model, setModel] = useState<Task>(
    value || {
      task_name: "",
      henshi_endpoint: "/api/open/your_endpoint",
      feishu_app_token: "",
      feishu_table_id: "",
      feishu_view_id: "",
      include_new_fields: true,
      selected_field_ids: [],
      clear_before_write: true,
      merge_key_field_id: null,
    }
  );

  const [tables, setTables] = useState<FeishuItem[]>([]);
  const [views, setViews] = useState<FeishuItem[]>([]);
  const [fields, setFields] = useState<FeishuField[]>([]);
  const [fieldFilter, setFieldFilter] = useState("");

  const filteredFields = useMemo(() => {
    const q = fieldFilter.trim().toLowerCase();
    if (!q) return fields;
    return fields.filter((f) => f.name.toLowerCase().includes(q));
  }, [fieldFilter, fields]);

  useEffect(() => {
    if (!model.feishu_app_token) {
      setTables([]);
      return;
    }
    fetchTables(model.feishu_app_token)
      .then((res) => setTables(res.tables || []))
      .catch(() => setTables([]));
  }, [model.feishu_app_token]);

  useEffect(() => {
    if (!model.feishu_app_token || !model.feishu_table_id) {
      setViews([]);
      return;
    }
    fetchViews(model.feishu_app_token, model.feishu_table_id)
      .then((res) => setViews(res.views || []))
      .catch(() => setViews([]));
  }, [model.feishu_app_token, model.feishu_table_id]);

  useEffect(() => {
    if (!model.feishu_app_token || !model.feishu_table_id) {
      setFields([]);
      return;
    }
    fetchFields(model.feishu_app_token, model.feishu_table_id)
      .then((res) => setFields(res.fields || []))
      .catch(() => setFields([]));
  }, [model.feishu_app_token, model.feishu_table_id]);

  const toggleField = (id: string) => {
    const cur = new Set(model.selected_field_ids);
    if (cur.has(id)) cur.delete(id);
    else cur.add(id);
    setModel({ ...model, selected_field_ids: Array.from(cur) });
  };

  const selectAll = () =>
    setModel({ ...model, selected_field_ids: fields.map((f) => f.id) });
  const clearAll = () => setModel({ ...model, selected_field_ids: [] });

  const save = async () => {
    if (!model.task_name.trim()) return alert("请填写任务名称");
    if (!model.henshi_endpoint.trim()) return alert("请填写衡石接口路径");
    if (!model.feishu_app_token.trim()) return alert("请填写飞书 App Token");
    if (!model.feishu_table_id.trim()) return alert("请选择表");
    try {
      if (model.id) {
        const saved = await updateTask(model.id, model);
        onSaved(saved);
      } else {
        const saved = await createTask(model);
        onSaved(saved);
      }
    } catch (e: any) {
      alert(`保存失败：${e.message}`);
    }
  };

  return (
    <div className="card">
      <div className="card__title">编辑任务</div>
      <div className="grid">
        <label className="label">任务名称</label>
        <input
          className="input"
          value={model.task_name}
          onChange={(e) => setModel({ ...model, task_name: e.target.value })}
          placeholder="例如：第二团队York KPI同步"
        />

        <label className="label">衡石接口</label>
        <input
          className="input"
          value={model.henshi_endpoint}
          onChange={(e) =>
            setModel({ ...model, henshi_endpoint: e.target.value })
          }
          placeholder="/api/open/team360_deliver_talent_recommend"
        />

        <label className="label">飞书 App Token</label>
        <input
          className="input"
          value={model.feishu_app_token}
          onChange={(e) =>
            setModel({ ...model, feishu_app_token: e.target.value })
          }
          placeholder="例如：NpZpbZ..."
        />

        <label className="label">选择表</label>
        <select
          className="select"
          value={model.feishu_table_id}
          onChange={(e) =>
            setModel({
              ...model,
              feishu_table_id: e.target.value,
              feishu_view_id: "",
              selected_field_ids: [],
              merge_key_field_id: null,
            })
          }
        >
          <option value="">请选择</option>
          {tables.map((t) => (
            <option key={t.id} value={t.id}>
              {t.name}
            </option>
          ))}
        </select>

        <label className="label">选择视图（可选）</label>
        <select
          className="select"
          value={model.feishu_view_id || ""}
          onChange={(e) =>
            setModel({ ...model, feishu_view_id: e.target.value })
          }
        >
          <option value="">全部</option>
          {views.map((v) => (
            <option key={v.id} value={v.id}>
              {v.name}
            </option>
          ))}
        </select>

        <label className="label">字段筛选</label>
        <div>
          <div className="row">
            <input
              className="input input--xs"
              placeholder="搜索字段名…"
              value={fieldFilter}
              onChange={(e) => setFieldFilter(e.target.value)}
            />
            <div className="spacer" />
            <button className="btn btn--soft" onClick={selectAll}>
              全选
            </button>
            <button className="btn btn--soft" onClick={clearAll}>
              全不选
            </button>
            <span className="muted">
              已选 {model.selected_field_ids.length} / {fields.length}
            </span>
          </div>
          <div className="field-box">
            {fields.length === 0 && (
              <div className="muted">请先选择 App 与表以加载字段</div>
            )}
            {filteredFields.map((f) => {
              const checked = model.selected_field_ids.includes(f.id);
              return (
                <label
                  key={f.id}
                  className={`chip ${checked ? "chip--active" : ""}`}
                >
                  <input
                    type="checkbox"
                    checked={checked}
                    onChange={() => toggleField(f.id)}
                  />
                  <span className="chip__text">{f.name}</span>
                  <span className="chip__tag">{f.id}</span>
                </label>
              );
            })}
          </div>
        </div>

        <label className="label">合并键（可选）</label>
        <select
          className="select"
          value={model.merge_key_field_id || ""}
          onChange={(e) =>
            setModel({ ...model, merge_key_field_id: e.target.value || null })
          }
        >
          <option value="">不设置（只新增，不更新）</option>
          {fields.map((f) => (
            <option key={f.id} value={f.id}>
              {f.name}
            </option>
          ))}
        </select>

        <label className="label">其他</label>
        <div className="row">
          <label className="checkbox">
            <input
              type="checkbox"
              checked={!!model.clear_before_write}
              onChange={(e) =>
                setModel({ ...model, clear_before_write: e.target.checked })
              }
            />
            <span>写入前清空表</span>
          </label>
          <label className="checkbox">
            <input
              type="checkbox"
              checked={!!model.include_new_fields}
              onChange={(e) =>
                setModel({ ...model, include_new_fields: e.target.checked })
              }
            />
            <span>未勾选字段时自动包含未来新增字段</span>
          </label>
        </div>
      </div>

      <div className="row row--end btn-group">
        <button className="btn btn--primary" onClick={save}>
          保存
        </button>
        <button className="btn btn--outline" onClick={onCancel}>
          取消
        </button>
      </div>
    </div>
  );
}

/** ---- 任务行（子组件里用 Hook，避免在 map 中用 Hook） ---- */
function TaskRow({
  task,
  opened,
  busy,
  logs,
  onRun,
  onRunStream,
  onToggleOpen,
  onEdit,
  onDelete,
  onClearLog,
}: {
  task: Task;
  opened: boolean;
  busy: boolean;
  logs: string[];
  onRun: () => void;
  onRunStream: () => void;
  onToggleOpen: () => void;
  onEdit: () => void;
  onDelete: () => void;
  onClearLog: () => void;
}) {
  const tableName = useTableName(task.feishu_app_token, task.feishu_table_id);
  const mergeKeyName = useFieldName(
    task.feishu_app_token,
    task.feishu_table_id,
    task.merge_key_field_id || undefined
  );

  return (
    <div className="taskbar card">
      <div className="tb-left">
        <div className="tb-title">{task.task_name}</div>
      </div>

      <div className="tb-meta meta-scroll">
        <span className="meta">衡石</span>
        <code className="code" title={task.henshi_endpoint}>
          {task.henshi_endpoint}
        </code>

        <span className="dot" />

        <span className="meta">飞书 App</span>
        <code className="code" title={task.feishu_app_token}>
          {task.feishu_app_token}
        </code>

        <span className="dot" />

        <span className="meta">表</span>
        <span className="pill" title={`表ID：${task.feishu_table_id}`}>
          {tableName || "（加载中…）"}
        </span>

        <span className="dot" />

        <span className="meta">字段</span>
        <span className="pill">
          {task.selected_field_ids?.length
            ? `已选 ${task.selected_field_ids.length}`
            : "未限制"}
        </span>

        <span className="dot" />

        <span className="meta">合并键</span>
        <span
          className={`pill ${task.merge_key_field_id ? "" : "pill--muted"}`}
        >
          {mergeKeyName ||
            (task.merge_key_field_id ? task.merge_key_field_id : "未设置")}
        </span>
      </div>

      <div className="tb-ops btn-group">
        <button className="btn btn--primary" disabled={busy} onClick={onRun}>
          {busy ? "执行中…" : "执行（一次性）"}
        </button>
        <button
          className="btn btn--primary"
          disabled={busy}
          onClick={onRunStream}
        >
          {busy ? "执行中…" : "执行（流式）"}
        </button>
        <button className="btn btn--outline" onClick={onToggleOpen}>
          {opened ? "收起日志" : "展开日志"}
        </button>
        <button className="btn btn--outline" onClick={onEdit}>
          编辑
        </button>
        <button className="btn btn--danger" onClick={onDelete}>
          删除
        </button>
      </div>

      {opened && (
        <div className="tb-log">
          <div className="logbar btn-group">
            <button className="btn btn--outline" onClick={onToggleOpen}>
              收起
            </button>
            <div className="spacer" />
            <button className="btn btn--outline" onClick={onClearLog}>
              清空
            </button>
            <button
              className="btn btn--outline"
              onClick={() => copyText(logs.join("\n"))}
            >
              复制
            </button>
          </div>
          <pre className="log">
            {logs.length ? logs.join("\n") : "（暂无日志，请执行任务）"}
          </pre>
        </div>
      )}
    </div>
  );
}

/** ---- 主组件 ---- */
export default function TaskManager() {
  const [tasks, setTasks] = useState<Task[]>([]);
  const [editing, setEditing] = useState<Task | null>(null);
  const [showForm, setShowForm] = useState(false);

  const [logs, setLogs] = useState<Record<string, string[]>>({});
  const [logOpen, setLogOpen] = useState<Record<string, boolean>>({});
  const [busy, setBusy] = useState<Record<string, boolean>>({});

  const [globalLogs, setGlobalLogs] = useState<string[]>([]);
  const [globalBusy, setGlobalBusy] = useState(false);
  const [globalOpen, setGlobalOpen] = useState(true);

  useEffect(() => {
    listTasks()
      .then(setTasks)
      .catch((e) => console.error("加载任务失败", e));
  }, []);

  const refresh = () => listTasks().then(setTasks);
  const appendLog = (id: string, line: string) =>
    setLogs((prev) => ({ ...prev, [id]: [...(prev[id] || []), line] }));

  const runTask = async (id: string) => {
    try {
      setBusy((b) => ({ ...b, [id]: true }));
      setLogOpen((o) => ({ ...o, [id]: true }));
      const res = await runOnce(id);
      setLogs((p) => ({ ...p, [id]: res.steps || [res.error || "没有日志"] }));
    } catch (e: any) {
      appendLog(id, `请求失败：${e.message}`);
    } finally {
      setBusy((b) => ({ ...b, [id]: false }));
    }
  };

  const runTaskStream = (id: string) => {
    try {
      setBusy((b) => ({ ...b, [id]: true }));
      setLogs((p) => ({ ...p, [id]: [] }));
      setLogOpen((o) => ({ ...o, [id]: true }));
      const qs = AUTH_TOKEN ? `?token=${encodeURIComponent(AUTH_TOKEN)}` : "";
      const es = new EventSource(`${API_BASE}/admin/run/${id}/stream${qs}`);
      es.onmessage = (ev) => {
        if (ev.data === "[END]") {
          es.close();
          setBusy((b) => ({ ...b, [id]: false }));
          return;
        }
        try {
          appendLog(id, JSON.parse(ev.data));
        } catch {
          appendLog(id, String(ev.data));
        }
      };
      es.onerror = () => {
        appendLog(id, "SSE 连接出错");
        es.close();
        setBusy((b) => ({ ...b, [id]: false }));
      };
    } catch (e: any) {
      appendLog(id, `SSE 启动失败：${e.message}`);
      setBusy((b) => ({ ...b, [id]: false }));
    }
  };

  const runAll = async () => {
    try {
      setGlobalBusy(true);
      setGlobalLogs([]);
      setGlobalOpen(true);
      const headers: Record<string, string> = {};
      if (AUTH_TOKEN) headers["Authorization"] = `Bearer ${AUTH_TOKEN}`;
      const r = await fetch(`${API_BASE}/admin/run-all`, {
        method: "POST",
        headers,
      });
      const data = await r.json();
      setGlobalLogs(data.steps || [data.error || "没有日志"]);
    } catch (e: any) {
      setGlobalLogs([`请求失败：${e.message}`]);
    } finally {
      setGlobalBusy(false);
    }
  };

  const runAllStream = () => {
    try {
      setGlobalBusy(true);
      setGlobalLogs([]);
      setGlobalOpen(true);
      const qs = AUTH_TOKEN ? `?token=${encodeURIComponent(AUTH_TOKEN)}` : "";
      const es = new EventSource(`${API_BASE}/admin/run-all/stream${qs}`);
      es.onmessage = (ev) => {
        if (ev.data === "[END]") {
          es.close();
          setGlobalBusy(false);
          return;
        }
        try {
          setGlobalLogs((prev) => [...prev, JSON.parse(ev.data)]);
        } catch {
          setGlobalLogs((prev) => [...prev, String(ev.data)]);
        }
      };
      es.onerror = () => {
        setGlobalLogs((prev) => [...prev, "SSE 连接出错"]);
        es.close();
        setGlobalBusy(false);
      };
    } catch (e: any) {
      setGlobalLogs([`SSE 启动失败：${e.message}`]);
      setGlobalBusy(false);
    }
  };

  const onCreate = () => {
    setEditing(null);
    setShowForm(true);
    window.scrollTo({ top: 0, behavior: "smooth" });
  };
  const onEdit = (t: Task) => {
    setEditing(t);
    setShowForm(true);
    window.scrollTo({ top: 0, behavior: "smooth" });
  };
  const onSaved = async () => {
    setShowForm(false);
    setEditing(null);
    await refresh();
  };

  const onDelete = async (id?: string) => {
    if (!id) return;
    if (!confirm("确认删除该任务？")) return;
    try {
      await deleteTaskApi(id);
      await refresh();
    } catch (e: any) {
      alert(`删除失败：${e.message}`);
    }
  };

  const clearLog = (id: string) => setLogs((p) => ({ ...p, [id]: [] }));

  return (
    <div className="page">
      <header className="header">
        <div className="header__title">任务同步中心</div>
        <div className="header__desc">
          衡石 ↔ 飞书多维表格 · 自动建字段 · 合并键增量更新 · 实时日志
        </div>
        <div className="hero__actions btn-group">
          <button className="btn btn--primary" onClick={onCreate}>
            新增任务
          </button>
          <div className="divider" />
          <button
            className="btn btn--primary"
            onClick={runAll}
            disabled={globalBusy}
          >
            {globalBusy ? "执行中…" : "全部执行（一次性）"}
          </button>
          <button
            className="btn btn--primary"
            onClick={runAllStream}
            disabled={globalBusy}
          >
            {globalBusy ? "执行中…" : "全部执行（流式）"}
          </button>
        </div>
      </header>

      {showForm && (
        <TaskForm
          value={editing || undefined}
          onCancel={() => {
            setShowForm(false);
            setEditing(null);
          }}
          onSaved={onSaved}
        />
      )}

      <section className="section">
        <div className="section__head">
          <div className="section__title">任务列表</div>
          <div className="btn-group">
            <button
              className="btn btn--outline"
              onClick={listTasks().then.bind(null, setTasks)}
            >
              刷新
            </button>
          </div>
        </div>

        <div className="stack">
          {tasks.map((t) => (
            <TaskRow
              key={t.id}
              task={t}
              opened={!!logOpen[t.id!]}
              busy={!!busy[t.id!]}
              logs={logs[t.id!] || []}
              onRun={() => runTask(t.id!)}
              onRunStream={() => runTaskStream(t.id!)}
              onToggleOpen={() =>
                setLogOpen((o) => ({ ...o, [t.id!]: !o[t.id!] }))
              }
              onEdit={() => onEdit(t)}
              onDelete={() => onDelete(t.id)}
              onClearLog={() => clearLog(t.id!)}
            />
          ))}
        </div>
      </section>

      <section className="section">
        <div className="section__head">
          <div className="section__title">全部执行日志</div>
          <div className="btn-group">
            <button
              className="btn btn--outline"
              onClick={() => setGlobalOpen((o) => !o)}
            >
              {globalOpen ? "收起" : "展开"}
            </button>
            <button
              className="btn btn--outline"
              onClick={() => setGlobalLogs([])}
            >
              清空
            </button>
            <button
              className="btn btn--outline"
              onClick={() => copyText(globalLogs.join("\n"))}
            >
              复制
            </button>
          </div>
        </div>
        {globalOpen && (
          <pre className="log">
            {globalLogs.length ? globalLogs.join("\n") : "（暂无日志）"}
          </pre>
        )}
      </section>
    </div>
  );
}
