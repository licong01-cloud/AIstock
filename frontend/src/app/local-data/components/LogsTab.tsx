import React from "react";
import { useLogs } from "../hooks/useLogs";
import { backendRequest } from "../localDataShared";
import { IngestionLogsTable, TestingRunsTable } from "./LogTables";

export function LogsTab() {
  const {
    logsLimit, setLogsLimit, testingRuns, ingestionLogs, loading, error, setError,
    testingOffset, setTestingOffset, logsOffset, setLogsOffset, selectedLogKeys,
    setSelectedLogKeys, testingTotal, logsTotal, loadLogs, refreshLogs,
  } = useLogs();
  const makeLogKey = (item: any): string => {
    return `${item.run_id || ""}||${item.timestamp || ""}`;
  };

  const handleToggleLogItem = (
    item: any,
    checked: boolean,
    key: string,
  ) => {
    setSelectedLogKeys((prev) => {
      if (checked) {
        if (prev.includes(key)) return prev;
        return [...prev, key];
      }
      return prev.filter((k) => k !== key);
    });
  };

  const handleSelectAllLogsOnPage = () => {
    const keysOnPage = (ingestionLogs || []).map((it: any) => makeLogKey(it));
    setSelectedLogKeys((prev) => {
      const set = new Set(prev);
      for (const k of keysOnPage) {
        set.add(k);
      }
      return Array.from(set);
    });
  };

  const handleClearLogSelection = () => {
    setSelectedLogKeys([]);
  };

  const handleDeleteSelectedLogs = async () => {
    if (!selectedLogKeys.length) return;
    if (!window.confirm("确认删除当前页选中的入库日志记录？")) return;
    try {
      const items = (ingestionLogs || [])
        .filter((it: any) => selectedLogKeys.includes(makeLogKey(it)))
        .map((it: any) => ({ job_id: it.run_id, ts: it.timestamp }));
      await backendRequest("DELETE", "/api/ingestion/logs", {
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ items, delete_all: false }),
      });
      setSelectedLogKeys([]);
      await refreshLogs();
    } catch (e: any) {
      setError(e?.message || "删除入库日志失败");
    }
  };

  const handleDeleteAllLogs = async () => {
    if (!window.confirm("确认删除全部入库运行日志？该操作不可恢复！")) return;
    try {
      await backendRequest("DELETE", "/api/ingestion/logs", {
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ delete_all: true }),
      });
      setSelectedLogKeys([]);
      await refreshLogs();
    } catch (e: any) {
      setError(e?.message || "删除全部入库日志失败");
    }
  };

  const handleDeleteAllTestingRuns = async () => {
    if (!window.confirm("确认删除全部测试执行记录？该操作不可恢复！")) return;
    try {
      await backendRequest("DELETE", "/api/testing/runs", {
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ delete_all: true }),
      });
      await refreshLogs();
    } catch (e: any) {
      setError(e?.message || "删除测试执行记录失败");
    }
  };

  // 计算分页信息（测试执行记录与入库日志各自独立）
  const testingPageSize = 30;
  const testingTotalPages = Math.max(
    1,
    Math.ceil((testingTotal || 0) / testingPageSize),
  );
  const testingCurrentPage = Math.min(
    testingTotalPages,
    Math.floor(testingOffset / testingPageSize) + 1,
  );

  const logsTotalPages = Math.max(
    1,
    Math.ceil((logsTotal || 0) / Math.max(1, logsLimit)),
  );
  const logsCurrentPage = Math.min(
    logsTotalPages,
    Math.floor(logsOffset / Math.max(1, logsLimit)) + 1,
  );

  return (
    <div style={{ display: "flex", flexDirection: "column", gap: 10 }}>
      <h3 style={{ marginTop: 0, fontSize: 15 }}>📝 执行日志</h3>
      <div
        style={{
          display: "flex",
          alignItems: "center",
          gap: 8,
          marginBottom: 4,
        }}
      >
        <label style={{ fontSize: 13 }}>
          日志条数
          <input
            type="number"
            min={10}
            max={200}
            step={10}
            value={logsLimit}
            onChange={(e) => {
              const v = Number(e.target.value) || 50;
              const clamped = Math.min(200, Math.max(10, v));
              setLogsLimit(clamped);
              setLogsOffset(0);
            }}
            style={{
              marginLeft: 4,
              width: 80,
              padding: "4px 6px",
              borderRadius: 6,
              border: "1px solid #d4d4d4",
            }}
          />
        </label>
        <button
          type="button"
          onClick={loadLogs}
          disabled={loading}
          style={{
            padding: "6px 10px",
            borderRadius: 8,
            border: "1px solid #d4d4d4",
            background: "#fff",
            cursor: "pointer",
            fontSize: 13,
          }}
        >
          {loading ? "刷新中..." : "刷新日志"}
        </button>
        <button
          type="button"
          onClick={handleDeleteAllTestingRuns}
          disabled={loading}
          style={{
            padding: "6px 10px",
            borderRadius: 8,
            border: "1px solid #d4d4d4",
            background: "#fff7ed",
            cursor: "pointer",
            fontSize: 13,
          }}
        >
          清空测试执行记录
        </button>
      </div>

      {error && (
        <p style={{ fontSize: 12, color: "#b91c1c" }}>{error}</p>
      )}

      <div
        style={{
          marginTop: 4,
          borderTop: "1px dashed #e5e7eb",
          paddingTop: 6,
        }}
      >
        <h4 style={{ fontSize: 14, margin: "0 0 4px" }}>测试执行记录</h4>
        <div
          style={{
            display: "flex",
            alignItems: "center",
            gap: 8,
            marginBottom: 4,
          }}
        >
          <button
            type="button"
            onClick={() =>
              setTestingOffset((prev) =>
                Math.max(0, prev - testingPageSize),
              )
            }
            disabled={loading || testingOffset <= 0}
            style={{
              padding: "4px 8px",
              borderRadius: 6,
              border: "1px solid #d4d4d4",
              background: "#fff",
              cursor: "pointer",
              fontSize: 12,
            }}
          >
            上一页
          </button>
          <button
            type="button"
            onClick={() =>
              setTestingOffset((prev) => prev + testingPageSize)
            }
            disabled={
              loading || testingOffset + testingPageSize >= testingTotal
            }
            style={{
              padding: "4px 8px",
              borderRadius: 6,
              border: "1px solid #d4d4d4",
              background: "#fff",
              cursor: "pointer",
              fontSize: 12,
            }}
          >
            下一页
          </button>
          <span style={{ fontSize: 12, color: "#6b7280" }}>
            第 {testingCurrentPage} / {testingTotalPages} 页
          </span>
        </div>
        <TestingRunsTable runs={testingRuns} />
      </div>

      <div
        style={{
          marginTop: 8,
          borderTop: "1px dashed #e5e7eb",
          paddingTop: 6,
        }}
      >
        <h4 style={{ fontSize: 14, margin: "0 0 4px" }}>入库运行日志</h4>
        <div
          style={{
            display: "flex",
            alignItems: "center",
            gap: 8,
            marginBottom: 4,
          }}
        >
          <button
            type="button"
            onClick={() =>
              setLogsOffset((prev) => Math.max(0, prev - logsLimit))
            }
            disabled={loading || logsOffset <= 0}
            style={{
              padding: "4px 8px",
              borderRadius: 6,
              border: "1px solid #d4d4d4",
              background: "#fff",
              cursor: "pointer",
              fontSize: 12,
            }}
          >
            上一页
          </button>
          <button
            type="button"
            onClick={() => setLogsOffset((prev) => prev + logsLimit)}
            disabled={
              loading || logsOffset + logsLimit >= logsTotal || logsTotal === 0
            }
            style={{
              padding: "4px 8px",
              borderRadius: 6,
              border: "1px solid #d4d4d4",
              background: "#fff",
              cursor: "pointer",
              fontSize: 12,
            }}
          >
            下一页
          </button>
          <span style={{ fontSize: 12, color: "#6b7280" }}>
            第 {logsCurrentPage} / {logsTotalPages} 页
          </span>
          <button
            type="button"
            onClick={handleSelectAllLogsOnPage}
            disabled={ingestionLogs.length === 0}
            style={{
              padding: "4px 8px",
              borderRadius: 6,
              border: "1px solid #d4d4d4",
              background: "#f9fafb",
              cursor: "pointer",
              fontSize: 12,
            }}
          >
            本页全选
          </button>
          <button
            type="button"
            onClick={handleClearLogSelection}
            disabled={!selectedLogKeys.length}
            style={{
              padding: "4px 8px",
              borderRadius: 6,
              border: "1px solid #d4d4d4",
              background: "#fff",
              cursor: "pointer",
              fontSize: 12,
            }}
          >
            清除选择
          </button>
          <button
            type="button"
            onClick={handleDeleteSelectedLogs}
            disabled={!selectedLogKeys.length || loading}
            style={{
              padding: "6px 10px",
              borderRadius: 8,
              border: "1px solid #f97316",
              background: "#fffbeb",
              cursor: "pointer",
              fontSize: 13,
              color: "#c2410c",
            }}
          >
            删除选中日志
          </button>
          <button
            type="button"
            onClick={handleDeleteAllLogs}
            disabled={loading}
            style={{
              padding: "6px 10px",
              borderRadius: 8,
              border: "1px solid #dc2626",
              background: "#fef2f2",
              cursor: "pointer",
              fontSize: 13,
              color: "#b91c1c",
            }}
          >
            清空全部入库日志
          </button>
        </div>
        <IngestionLogsTable
          logs={ingestionLogs}
          selectedKeys={selectedLogKeys}
          onToggleItem={handleToggleLogItem}
        />
      </div>
    </div>
  );
}
