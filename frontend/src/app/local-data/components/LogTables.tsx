import React from "react";
import { datasetLabel as formatDatasetLabel } from "../datasetLabels";
import { formatDateTime } from "../localDataShared";

export function TestingRunsTable({ runs }: { runs: any[] }) {
  if (!runs || runs.length === 0) {
    return (
      <p style={{ fontSize: 13, color: "#6b7280" }}>暂无测试执行记录</p>
    );
  }
  return (
    <div
      style={{
        width: "100%",
        overflowX: "auto",
        marginTop: 4,
        marginBottom: 8,
      }}
    >
      <table
        style={{
          width: "100%",
          borderCollapse: "collapse",
          fontSize: 12,
        }}
      >
        <thead>
          <tr style={{ background: "#f3f4f6" }}>
            <th style={{ padding: 6, borderBottom: "1px solid #e5e7eb" }}>
              执行ID
            </th>
            <th style={{ padding: 6, borderBottom: "1px solid #e5e7eb" }}>
              调度
            </th>
            <th style={{ padding: 6, borderBottom: "1px solid #e5e7eb" }}>
              发起者
            </th>
            <th style={{ padding: 6, borderBottom: "1px solid #e5e7eb" }}>
              状态
            </th>
            <th style={{ padding: 6, borderBottom: "1px solid #e5e7eb" }}>
              开始时间
            </th>
            <th style={{ padding: 6, borderBottom: "1px solid #e5e7eb" }}>
              结束时间
            </th>
            <th style={{ padding: 6, borderBottom: "1px solid #e5e7eb" }}>
              成功数
            </th>
            <th style={{ padding: 6, borderBottom: "1px solid #e5e7eb" }}>
              失败数
            </th>
          </tr>
        </thead>
        <tbody>
          {runs.map((item: any, idx: number) => {
            const summary = item.summary || {};
            return (
              <tr key={idx}>
                <td
                  style={{ padding: 6, borderBottom: "1px solid #f3f4f6" }}
                >
                  {item.run_id}
                </td>
                <td
                  style={{ padding: 6, borderBottom: "1px solid #f3f4f6" }}
                >
                  {item.schedule_id || "手动"}
                </td>
                <td
                  style={{ padding: 6, borderBottom: "1px solid #f3f4f6" }}
                >
                  {item.triggered_by}
                </td>
                <td
                  style={{ padding: 6, borderBottom: "1px solid #f3f4f6" }}
                >
                  {item.status}
                </td>
                <td
                  style={{ padding: 6, borderBottom: "1px solid #f3f4f6" }}
                >
                  {formatDateTime(item.started_at)}
                </td>
                <td
                  style={{ padding: 6, borderBottom: "1px solid #f3f4f6" }}
                >
                  {formatDateTime(item.finished_at)}
                </td>
                <td
                  style={{ padding: 6, borderBottom: "1px solid #f3f4f6" }}
                >
                  {summary.success ?? "—"}
                </td>
                <td
                  style={{ padding: 6, borderBottom: "1px solid #f3f4f6" }}
                >
                  {summary.failed ?? "—"}
                </td>
              </tr>
            );
          })}
        </tbody>
      </table>
    </div>
  );
}

export function IngestionLogsTable({
  logs,
  selectedKeys,
  onToggleItem,
}: {
  logs: any[];
  selectedKeys: string[];
  onToggleItem: (item: any, checked: boolean, key: string) => void;
}) {
  const rows: Array<{
    key: string;
    raw: any;
    task: string;
    run_id: string | null;
    ts: string | null;
    level: string | null;
    dataset: string;
    mode?: string;
    status?: string;
    note?: string | null;
  }> = [];

  for (const item of logs || []) {
    const payload = item.payload || {};
    const summary = payload.summary || {};
    let dataset: string | undefined =
      item.dataset ||
      summary.dataset ||
      (Array.isArray(summary.datasets) && summary.datasets.length > 0
        ? summary.datasets[0]
        : undefined);
    if (!dataset && typeof payload.raw === "string" && payload.raw.trim()) {
      dataset = payload.raw.split(" ")[0];
    }
    const mode: string | undefined =
      item.mode || summary.mode || payload.status;
    let note: string | null = null;
    if (payload.error != null) {
      note = String(payload.error);
    } else if (summary && Object.keys(summary).length > 0) {
      try {
        note = JSON.stringify(summary);
      } catch {
        note = String(summary);
      }
    } else if (typeof payload.raw === "string" && payload.raw.trim()) {
      note = payload.raw;
    }
    if (!note && typeof payload.logs === "string" && payload.logs.trim()) {
      let snippet = payload.logs.trim();
      if (snippet.length > 300) snippet = "..." + snippet.slice(-300);
      note = snippet;
    }

    const key = `${item.run_id || ""}||${item.timestamp || ""}`;
    rows.push({
      key,
      raw: item,
      task: mode ? `${formatDatasetLabel(dataset)} · ${mode}` : formatDatasetLabel(dataset),
      run_id: item.run_id || null,
      ts: item.timestamp || null,
      level: item.level || null,
      dataset: dataset || "—",
      mode,
      status: payload.status,
      note,
    });
  }

  if (rows.length === 0) {
    return (
      <p style={{ fontSize: 13, color: "#6b7280" }}>暂无入库日志</p>
    );
  }

  return (
    <div
      style={{
        width: "100%",
        overflowX: "auto",
        marginTop: 4,
        marginBottom: 8,
      }}
    >
      <table
        style={{
          width: "100%",
          borderCollapse: "collapse",
          fontSize: 12,
        }}
      >
        <thead>
          <tr style={{ background: "#f3f4f6" }}>
            <th style={{ padding: 6, borderBottom: "1px solid #e5e7eb" }}>
              选择
            </th>
            <th style={{ padding: 6, borderBottom: "1px solid #e5e7eb" }}>
              任务内容
            </th>
            <th style={{ padding: 6, borderBottom: "1px solid #e5e7eb" }}>
              运行ID
            </th>
            <th style={{ padding: 6, borderBottom: "1px solid #e5e7eb" }}>
              日志时间
            </th>
            <th style={{ padding: 6, borderBottom: "1px solid #e5e7eb" }}>
              级别
            </th>
            <th style={{ padding: 6, borderBottom: "1px solid #e5e7eb" }}>
              数据集
            </th>
            <th style={{ padding: 6, borderBottom: "1px solid #e5e7eb" }}>
              模式
            </th>
            <th style={{ padding: 6, borderBottom: "1px solid #e5e7eb" }}>
              状态
            </th>
            <th style={{ padding: 6, borderBottom: "1px solid #e5e7eb" }}>
              备注
            </th>
          </tr>
        </thead>
        <tbody>
          {rows.map((r) => {
            const checked = selectedKeys.includes(r.key);
            return (
              <tr key={r.key}>
                <td
                  style={{ padding: 6, borderBottom: "1px solid #f3f4f6" }}
                >
                  <input
                    type="checkbox"
                    checked={checked}
                    onChange={(e) =>
                      onToggleItem(r.raw, e.target.checked, r.key)
                    }
                  />
                </td>
                <td
                  style={{ padding: 6, borderBottom: "1px solid #f3f4f6" }}
                >
                  {r.task}
                </td>
                <td
                  style={{ padding: 6, borderBottom: "1px solid #f3f4f6" }}
                >
                  {r.run_id}
                </td>
                <td
                  style={{ padding: 6, borderBottom: "1px solid #f3f4f6" }}
                >
                  {formatDateTime(r.ts || undefined)}
                </td>
                <td
                  style={{ padding: 6, borderBottom: "1px solid #f3f4f6" }}
                >
                  {r.level}
                </td>
                <td
                  style={{ padding: 6, borderBottom: "1px solid #f3f4f6" }}
                >
                  {formatDatasetLabel(r.dataset)}
                </td>
                <td
                  style={{ padding: 6, borderBottom: "1px solid #f3f4f6" }}
                >
                  {r.mode || "—"}
                </td>
                <td
                  style={{ padding: 6, borderBottom: "1px solid #f3f4f6" }}
                >
                  {r.status || "—"}
                </td>
                <td
                  style={{ padding: 6, borderBottom: "1px solid #f3f4f6" }}
                >
                  {r.note || "—"}
                </td>
              </tr>
            );
          })}
        </tbody>
      </table>
    </div>
  );
}
