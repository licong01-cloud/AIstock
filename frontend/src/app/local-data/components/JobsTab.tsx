import React, { useCallback, useState } from "react";
import { datasetLabel as formatDatasetLabel } from "../datasetLabels";
import { useJobs } from "../hooks/useJobs";
import { backendRequest, formatDateTime, INGESTION_DATASETS } from "../localDataShared";

export function JobsTab() {
  const {
    items, loading, error, setError, activeOnly, setActiveOnly, limit, setLimit,
    autoRefresh, setAutoRefresh, setLastUserActionAt, qmtTasks, qmtLoading,
    selectedQmtTask, showQmtTaskLogs, qmtTaskLogs, openQmtLogs, closeQmtLogs,
    logJobId, logItems, logLoading, openJobLogs, closeJobLogs, loadJobs, refreshJobs,
  } = useJobs();
  const [annsPdfLimit, setAnnsPdfLimit] = useState<number>(200);
  const [annsPdfSleep, setAnnsPdfSleep] = useState<number>(0);
  const [annsPdfTimeout, setAnnsPdfTimeout] = useState<number>(25);
  const [annsPdfRetryFailed, setAnnsPdfRetryFailed] = useState<boolean>(false);
  const [annsPdfSubmitting, setAnnsPdfSubmitting] = useState<boolean>(false);

  const handleDelete = useCallback(
    async (jobId: string, status: string) => {
      if (typeof window !== "undefined") {
        const ok = window.confirm(
          "确定要删除该任务及其相关历史记录吗？此操作不可恢复。",
        );
        if (!ok) return;
      }
      try {
        await backendRequest("DELETE", `/api/ingestion/job/${jobId}`);
        setLastUserActionAt(Date.now());
        await refreshJobs();
      } catch (e: any) {
        setError(e?.message || "删除任务失败");
      }
    },
    [refreshJobs],
  );

  const handleCancel = useCallback(
    async (jobId: string, status: string) => {
      if (typeof window !== "undefined") {
        const ok = window.confirm("确定要停止该任务吗？正在执行的同步任务会被强制取消。");
        if (!ok) return;
      }
      try {
        await backendRequest("POST", `/api/ingestion/job/${jobId}/cancel`);
        setLastUserActionAt(Date.now());
        await refreshJobs();
      } catch (e: any) {
        setError(e?.message || "停止任务失败");
      }
    },
    [refreshJobs],
  );

  const handleClearQueued = useCallback(async () => {
    if (typeof window !== "undefined") {
      const ok = window.confirm("确定要清除所有排队/待执行的任务吗？此操作不可恢复。");
      if (!ok) return;
    }
    try {
      await backendRequest("DELETE", "/api/ingestion/jobs/queued");
      setLastUserActionAt(Date.now());
      await refreshJobs();
    } catch (e: any) {
      setError(e?.message || "清除排队任务失败");
    }
  }, [refreshJobs]);

  // loadJobs preserves the original retry capture on filter changes. refreshJobs reads the latest filters after POST.
  const handleRunAnnsPdf = useCallback(async () => {
    setError(null);
    setAnnsPdfSubmitting(true);
    try {
      const payload = {
        dataset: "anns_pdf",
        mode: "init",
        options: {
          limit: annsPdfLimit,
          sleep: annsPdfSleep,
          timeout: annsPdfTimeout,
          retry_failed: annsPdfRetryFailed,
        },
        triggered_by: "manual",
      };
      await backendRequest("POST", "/api/ingestion/run", {
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(payload),
      });
      setLastUserActionAt(Date.now());
      await refreshJobs();
    } catch (e: any) {
      setError(e?.message || "触发公告 PDF 下载任务失败");
    } finally {
      setAnnsPdfSubmitting(false);
    }
  }, [annsPdfLimit, annsPdfSleep, annsPdfTimeout, loadJobs, refreshJobs]);

  return (
    <div style={{ display: "flex", flexDirection: "column", gap: 8 }}>
      <h3 style={{ marginTop: 0, fontSize: 15 }}>📊 任务监视器</h3>

      {/* QMT 数据同步任务 */}
      <div style={{ marginBottom: 16 }}>
        <div style={{ fontSize: 13, fontWeight: 600, marginBottom: 8, color: "#6b7280" }}>
          miniQMT 数据同步任务
        </div>
        {qmtLoading ? (
          <p style={{ fontSize: 12, color: "#6b7280" }}>加载 QMT 任务中...</p>
        ) : qmtTasks.length > 0 ? (
          <div style={{ border: "1px solid #e5e7eb", borderRadius: 8, overflow: "hidden" }}>
            <table style={{ width: "100%", fontSize: 12, borderCollapse: "collapse" }}>
              <thead style={{ background: "#f9fafb" }}>
                <tr>
                  <th style={{ padding: 8, textAlign: "left", borderBottom: "1px solid #e5e7eb" }}>任务 ID</th>
                  <th style={{ padding: 8, textAlign: "left", borderBottom: "1px solid #e5e7eb" }}>数据集</th>
                  <th style={{ padding: 8, textAlign: "left", borderBottom: "1px solid #e5e7eb" }}>类型</th>
                  <th style={{ padding: 8, textAlign: "left", borderBottom: "1px solid #e5e7eb" }}>状态</th>
                  <th style={{ padding: 8, textAlign: "left", borderBottom: "1px solid #e5e7eb" }}>进度</th>
                  <th style={{ padding: 8, textAlign: "left", borderBottom: "1px solid #e5e7eb" }}>操作</th>
                </tr>
              </thead>
              <tbody>
                {qmtTasks.map((task: any, idx: number) => (
                  <tr key={task.task_id || task.job_id || idx} style={{ borderBottom: "1px solid #f3f4f6" }}>
                    <td style={{ padding: 8, fontSize: 11 }}>{(task.task_id || task.job_id || "—").slice(0, 8)}...</td>
                    <td style={{ padding: 8 }}>{formatDatasetLabel(task.dataset_id || task.summary?.dataset, task.dataset_name)}</td>
                    <td style={{ padding: 8 }}>{task.type || task.job_type || "—"}</td>
                    <td style={{ padding: 8 }}>
                      <span style={{
                        color: task.status === "success" ? "#16a34a" : task.status === "failed" ? "#b91c1c" : "#374151",
                        fontWeight: 500
                      }}>
                        {task.status === "running" ? "运行中" :
                         task.status === "success" ? "成功" :
                         task.status === "failed" ? "失败" :
                         task.status === "queued" ? "排队" : task.status}
                      </span>
                    </td>
                    <td style={{ padding: 8 }}>
                      <div style={{ display: "flex", alignItems: "center", gap: 4 }}>
                        <div style={{ width: 60, background: "#e5e7eb", height: 6, borderRadius: 3, overflow: "hidden" }}>
                          <div
                            style={{
                              width: `${task.progress || 0}%`,
                              height: "100%",
                              background: task.status === "failed" ? "#ef4444" : "#0ea5e9"
                            }}
                          />
                        </div>
                        <span style={{ fontSize: 11 }}>{task.progress || 0}%</span>
                      </div>
                    </td>
                    <td style={{ padding: 8 }}>
                      <button
                        type="button"
                        onClick={() => openQmtLogs(task)}
                        style={{
                          padding: "2px 6px",
                          borderRadius: 4,
                          border: "1px solid #d4d4d4",
                          background: "#fff",
                          cursor: "pointer",
                          fontSize: 11
                        }}
                      >
                        日志
                      </button>
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        ) : (
          <p style={{ fontSize: 12, color: "#6b7280" }}>暂无 QMT 数据同步任务</p>
        )}
      </div>

      {/* QMT 任务日志弹窗 */}
      {showQmtTaskLogs && selectedQmtTask && (
        <div style={{
          position: "fixed",
          top: 0,
          left: 0,
          right: 0,
          bottom: 0,
          background: "rgba(0, 0, 0, 0.5)",
          display: "flex",
          alignItems: "center",
          justifyContent: "center",
          zIndex: 1000
        }}>
          <div style={{
            background: "#fff",
            borderRadius: 12,
            maxWidth: 700,
            maxHeight: "80vh",
            overflow: "auto",
            padding: 24,
            boxShadow: "0 4px 20px rgba(0, 0, 0, 0.15)"
          }}>
            <h3 style={{ margin: 0, fontSize: 16, marginBottom: 16 }}>
              📝 任务日志 - {formatDatasetLabel(selectedQmtTask.dataset_id, selectedQmtTask.dataset_name)}
            </h3>

            <div style={{ marginBottom: 16 }}>
              <div style={{ fontSize: 12, marginBottom: 8 }}>
                <div>• 任务 ID: {selectedQmtTask.task_id}</div>
                <div>• 状态: {selectedQmtTask.status}</div>
                <div>• 进度: {selectedQmtTask.progress || 0}%</div>
                {selectedQmtTask.counters && (
                  <>
                    <div>• 总数: {selectedQmtTask.counters.total || 0}</div>
                    <div>• 完成: {selectedQmtTask.counters.finished || 0}</div>
                    <div>• 成功: {selectedQmtTask.counters.success || 0}</div>
                    <div>• 失败: {selectedQmtTask.counters.failed || 0}</div>
                  </>
                )}
              </div>
            </div>

            <div style={{ marginBottom: 16 }}>
              <h4 style={{ margin: 0, fontSize: 13, color: "#6b7280", marginBottom: 8 }}>日志记录</h4>
              <div style={{
                background: "#f9fafb",
                borderRadius: 8,
                padding: 12,
                maxHeight: 400,
                overflow: "auto",
                fontSize: 11
              }}>
                {qmtTaskLogs.length > 0 ? (
                  qmtTaskLogs.map((log: any, idx: number) => (
                    <div key={idx} style={{ marginBottom: 4, fontFamily: "monospace" }}>
                      <span style={{ color: "#6b7280" }}>[{log.timestamp}]</span>
                      <span style={{ color: log.level === "error" ? "#b91c1c" : log.level === "success" ? "#16a34a" : "#374151" }}>
                        [{log.level?.toUpperCase() || "INFO"}]
                      </span>
                      <span>{log.message}</span>
                      {log.stock_code && <span style={{ color: "#6b7280" }}> ({log.stock_code})</span>}
                    </div>
                  ))
                ) : (
                  <p style={{ color: "#6b7280" }}>暂无日志记录</p>
                )}
              </div>
            </div>

            <button
              type="button"
              onClick={closeQmtLogs}
              style={{
                padding: "6px 12px",
                borderRadius: 6,
                border: "1px solid #d4d4d4",
                background: "#fff",
                cursor: "pointer",
                fontSize: 13
              }}
            >
              关闭
            </button>
          </div>
        </div>
      )}

      {/* 数据入库任务 */}
      <div
        style={{
          display: "flex",
          flexWrap: "wrap",
          gap: 12,
          marginBottom: 8,
          fontSize: 13,
        }}
      >
        <label>
          <input
            type="checkbox"
            checked={activeOnly}
            onChange={(e) => setActiveOnly(e.target.checked)}
            style={{ marginRight: 4 }}
          />
          仅显示运行中/排队
        </label>
        <label>
          最多显示
          <input
            type="number"
            min={10}
            max={200}
            step={10}
            value={limit}
            onChange={(e) => setLimit(Number(e.target.value) || 50)}
            style={{
              marginLeft: 4,
              width: 80,
              padding: "4px 6px",
              borderRadius: 6,
              border: "1px solid #d4d4d4",
            }}
          />
        </label>
        <label style={{ display: "flex", alignItems: "center", gap: 4 }}>
          <input
            type="checkbox"
            checked={annsPdfRetryFailed}
            onChange={(e) => setAnnsPdfRetryFailed(e.target.checked)}
          />
          同时重试上次失败记录
        </label>
        <label>
          <input
            type="checkbox"
            checked={autoRefresh}
            onChange={(e) => setAutoRefresh(e.target.checked)}
            style={{ marginRight: 4 }}
          />
          自动刷新
        </label>
        <button
          type="button"
          onClick={loadJobs}
          disabled={loading}
          style={{
            padding: "4px 10px",
            borderRadius: 6,
            border: "1px solid #d4d4d4",
            background: "#fff",
            cursor: "pointer",
            fontSize: 13,
          }}
        >
          {loading ? "刷新中..." : "手动刷新"}
        </button>
        <button
          type="button"
          onClick={handleClearQueued}
          disabled={loading}
          style={{
            padding: "4px 10px",
            borderRadius: 6,
            border: "1px solid #d4d4d4",
            background: "#fff6f6",
            cursor: "pointer",
            fontSize: 13,
            color: "#b91c1c",
          }}
        >
          清除排队任务
        </button>
      </div>

      <div
        style={{
          marginBottom: 8,
          padding: 8,
          borderRadius: 8,
          border: "1px dashed #e5e7eb",
          background: "#f9fafb",
          fontSize: 13,
          display: "flex",
          flexWrap: "wrap",
          gap: 8,
          alignItems: "center",
        }}
      >
        <div style={{ fontWeight: 500 }}>📄 公告 PDF 下载（dataset = anns_pdf）</div>
        <label>
          每次处理条数
          <input
            type="number"
            min={1}
            max={5000}
            value={annsPdfLimit}
            onChange={(e) =>
              setAnnsPdfLimit(Math.min(5000, Math.max(1, Number(e.target.value) || 200)))
            }
            style={{
              marginLeft: 4,
              width: 80,
              padding: "4px 6px",
              borderRadius: 6,
              border: "1px solid #d4d4d4",
            }}
          />
        </label>
        <label>
          每条间隔秒数
          <input
            type="number"
            min={0}
            step={0.1}
            value={annsPdfSleep}
            onChange={(e) => setAnnsPdfSleep(Number(e.target.value) || 0)}
            style={{
              marginLeft: 4,
              width: 80,
              padding: "4px 6px",
              borderRadius: 6,
              border: "1px solid #d4d4d4",
            }}
          />
        </label>
        <label>
          请求超时
          <input
            type="number"
            min={5}
            max={120}
            value={annsPdfTimeout}
            onChange={(e) =>
              setAnnsPdfTimeout(Math.min(120, Math.max(5, Number(e.target.value) || 25)))
            }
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
          onClick={handleRunAnnsPdf}
          disabled={annsPdfSubmitting}
          style={{
            padding: "4px 10px",
            borderRadius: 6,
            border: "1px solid #16a34a",
            background: annsPdfSubmitting ? "#dcfce7" : "#22c55e",
            color: "#ffffff",
            cursor: "pointer",
            fontSize: 13,
          }}
        >
          {annsPdfSubmitting ? "正在提交..." : "开始下载公告 PDF"}
        </button>
      </div>

      {error && (
        <p style={{ fontSize: 12, color: "#b91c1c" }}>{error}</p>
      )}

      {items.length === 0 && !loading ? (
        <p style={{ fontSize: 13, color: "#6b7280" }}>暂无任务。</p>
      ) : (
        <div style={{ display: "flex", flexDirection: "column", gap: 8 }}>
          {items.map((job: any, idx: number) => {
            const summary = job?.summary || {};
            const meta = job?.meta || {};
            const dataset =
              meta.dataset || summary.dataset || (summary.datasets && summary.datasets[0]);
            const mode = (meta.mode || summary.mode || job.job_type || "").toLowerCase();
            const status = (job.status || "").toLowerCase();
            const counters = job.counters || {};
            const percent = Number(job.progress || 0);
            const errorSamples = job.error_samples || [];
            const jobId: string | undefined = job.job_id;

            let cat = "其他";
            const dsLower = String(dataset || "").toLowerCase();
            if (
              ["kline_daily", "kline_daily_raw"].includes(dsLower) &&
              mode === "init"
            ) {
              cat = "日线初始化";
            } else if (
              ["kline_daily", "kline_daily_raw"].includes(dsLower) &&
              mode === "incremental"
            ) {
              cat = "日线增量";
            } else if (dsLower === "adjust_daily" && ["rebuild", "init"].includes(mode)) {
              cat = "复权计算";
            } else if (["kline_weekly", "kline_weekly_qfq"].includes(dsLower)) {
              cat = "周线聚合";
            } else if (dsLower === "stock_moneyflow_ts") {
              cat = "资金流数据";
            }

            const createdAt = job.created_at || job.started_at;

            const startDate =
              meta.start_date ||
              summary.start_date ||
              summary.start ||
              summary.date_from ||
              null;
            const endDate =
              meta.end_date ||
              summary.end_date ||
              summary.end ||
              summary.date_to ||
              null;
            const targetDate = summary.date || summary.target_date || null;

            let dateRangeText: string;
            if (startDate || endDate) {
              dateRangeText = `${startDate || "—"} .. ${endDate || "—"}`;
            } else if (targetDate) {
              dateRangeText = String(targetDate);
            } else {
              dateRangeText = "—";
            }

            let exchangesText: string | null = null;
            const exVal = (meta.exchanges ?? summary.exchanges) as any;
            if (Array.isArray(exVal)) {
              exchangesText = exVal.join(",");
            } else if (typeof exVal === "string") {
              exchangesText = exVal;
            }

            const extraParts: string[] = [];
            if (exchangesText) extraParts.push(`交易所：${exchangesText}`);
            if (dateRangeText && dateRangeText !== "—") {
              extraParts.push(`日期：${dateRangeText}`);
            }
            if (summary.which) extraParts.push(`复权类型：${summary.which}`);
            if (summary.workers) extraParts.push(`并行度：${summary.workers}`);
            if (meta.freq_minutes)
              extraParts.push(`频率：${meta.freq_minutes} 分钟`);
            if (meta.symbols_scope)
              extraParts.push(`代码范围：${meta.symbols_scope}`);

            const rangeText =
              extraParts.length > 0 ? extraParts.join(" · ") : "—";

            const datasetLabel = formatDatasetLabel(dataset, INGESTION_DATASETS[String(dataset)]);

            const typeText =
              mode === "init"
                ? "全量"
                : mode === "incremental"
                  ? "增量"
                  : meta.type || job.job_type || "—";

            const sourceText =
              meta.source === "tdx_api"
                ? "TDX 接口"
                : meta.source === "tushare"
                  ? "Tushare"
                  : meta.source === "derived_from_kline_daily_raw"
                    ? "本地日线聚合"
                    : meta.source === "tdx_api_minute_trade_all"
                      ? "TDX 分钟成交聚合"
                      : meta.source === "eastmoney_cninfo"
                        ? "Eastmoney/Cninfo"
                        : meta.source || "—";

            const canDelete = !!jobId;
            // 仅当任务由 Go 驱动（即 summary/meta 中存在 go_task_id）且仍在运行/排队时，才允许前端发起停止请求，
            // 否则后端 /api/ingestion/job/{job_id}/cancel 会返回 400（go_task_id not found for this job）。
            const hasGoTaskId =
              !!(meta as any)?.go_task_id ||
              !!(summary && (summary as any).go_task_id);
            const canCancel =
              !!jobId &&
              hasGoTaskId &&
              ["running", "queued", "pending"].includes(status);

            return (
              <div
                key={jobId || idx}
                style={{
                  borderRadius: 10,
                  border: "1px solid #e5e7eb",
                  padding: 10,
                  background: "#fafafa",
                }}
              >
                <div
                  style={{
                    display: "flex",
                    justifyContent: "space-between",
                    alignItems: "center",
                    gap: 8,
                    marginBottom: 4,
                    fontSize: 13,
                  }}
                >
                  <div>
                    <div>
                      {cat} · 数据集: {datasetLabel} · 类型: {typeText} · 来源:{" "}
                      {sourceText}
                    </div>
                    <div
                      style={{
                        fontSize: 11,
                        color: "#6b7280",
                        marginTop: 2,
                      }}
                    >
                      开始时间：{formatDateTime(createdAt)}
                    </div>
                  </div>
                  <div
                    style={{
                      fontSize: 11,
                      color:
                        status === "success"
                          ? "#16a34a"
                          : status === "failed"
                            ? "#b91c1c"
                            : "#374151",
                      display: "flex",
                      alignItems: "center",
                      gap: 6,
                    }}
                  >
                    状态：{job.status || "—"}

                    {jobId && (
                      <button
                        type="button"
                        onClick={() => openJobLogs(jobId)}
                        style={{
                          padding: "2px 6px",
                          borderRadius: 6,
                          border: "1px solid #d4d4d4",
                          background: "#fff",
                          cursor: "pointer",
                          fontSize: 11,
                        }}
                      >
                        详情
                      </button>
                    )}
                    {canCancel && jobId && (
                      <button
                        type="button"
                        onClick={() => handleCancel(jobId, status)}
                        style={{
                          padding: "2px 6px",
                          borderRadius: 6,
                          border: "1px solid #fed7aa",
                          background: "#ffedd5",
                          color: "#c2410c",
                          cursor: "pointer",
                          fontSize: 11,
                        }}
                      >
                        停止
                      </button>
                    )}
                    {canDelete && jobId && (
                      <button
                        type="button"
                        onClick={() => handleDelete(jobId, status)}
                        style={{
                          padding: "2px 6px",
                          borderRadius: 6,
                          border: "1px solid #fecaca",
                          background: "#fee2e2",
                          color: "#b91c1c",
                          cursor: "pointer",
                          fontSize: 11,
                        }}
                      >
                        删除
                      </button>
                    )}
                  </div>
                </div>

                <div
                  style={{
                    width: "100%",
                    background: "#e5e7eb",
                    borderRadius: 999,
                    overflow: "hidden",
                    marginTop: 4,
                  }}
                >
                  <div
                    style={{
                      width: `${Math.min(100, Math.max(0, percent))}%`,
                      height: 8,
                      background: "#0ea5e9",
                    }}
                  />
                </div>
                <div
                  style={{
                    fontSize: 12,
                    color: "#4b5563",
                    marginTop: 4,
                  }}
                >
                  进度 {percent}% · 完成 {counters.done ?? 0}/
                  {counters.total ?? 0} · 新增 {counters.inserted_rows ?? 0} 条
                </div>
                <div
                  style={{
                    fontSize: 12,
                    color: "#6b7280",
                    marginTop: 2,
                  }}
                >
                  总数 {counters.total ?? 0} · 已完成 {counters.done ?? 0} ·
                  运行中 {counters.running ?? 0} · 排队 {" "}
                  {counters.pending ?? 0} · 成功 {counters.success ?? 0} · 失败 {" "}
                  {counters.failed ?? 0}
                </div>
                <div
                  style={{
                    fontSize: 12,
                    color: "#4b5563",
                    marginTop: 4,
                  }}
                >
                  范围：{rangeText}
                </div>
                {counters.failed > 0 && errorSamples?.length > 0 && (
                  <details style={{ marginTop: 6 }}>
                    <summary style={{ cursor: "pointer", fontSize: 12 }}>
                      查看失败明细（样本）
                    </summary>
                    <ul
                      style={{
                        marginTop: 4,
                        paddingLeft: 18,
                        fontSize: 12,
                      }}
                    >
                      {errorSamples.map((err: any, i: number) => {
                        const tsCode = err.ts_code || "—";
                        const detail = err.detail || {};
                        const tradeDate =
                          detail.trade_date ||
                          detail.date ||
                          detail.start_date ||
                          null;
                        let msg = String(err.message || "").trim();
                        if (msg.length > 200) {
                          msg = `${msg.slice(0, 200)}...`;
                        }
                        return (
                          <li key={i} style={{ marginBottom: 2 }}>
                            <span>
                              代码：{tsCode} · 日期/范围：
                              {tradeDate || "未知"}
                            </span>
                            <br />
                            <span>错误：{msg}</span>
                          </li>
                        );
                      })}
                    </ul>
                  </details>
                )}
              </div>
            );
          })}
        </div>
      )}

      {logJobId && (
        <div
          style={{
            position: "fixed",
            inset: 0,
            background: "rgba(0,0,0,0.35)",
            display: "flex",
            alignItems: "center",
            justifyContent: "center",
            zIndex: 1000,
          }}
        >
          <div
            style={{
              width: "80%",
              maxWidth: 900,
              maxHeight: "80vh",
              background: "#fff",
              borderRadius: 10,
              padding: 12,
              boxShadow: "0 10px 30px rgba(0,0,0,0.25)",
              display: "flex",
              flexDirection: "column",
              gap: 8,
            }}
          >
            <div
              style={{
                display: "flex",
                justifyContent: "space-between",
                alignItems: "center",
              }}
            >
              <h4 style={{ margin: 0, fontSize: 14 }}>
                运行日志详情 · Job {logJobId}
              </h4>
              <button
                type="button"
                onClick={closeJobLogs}
                style={{
                  padding: "2px 8px",
                  borderRadius: 6,
                  border: "1px solid #d4d4d4",
                  background: "#fff",
                  cursor: "pointer",
                  fontSize: 12,
                }}
              >
                关闭
              </button>
            </div>
            <div
              style={{
                flex: 1,
                overflowY: "auto",
                border: "1px solid #e5e7eb",
                borderRadius: 8,
                padding: 8,
                fontFamily:
                  "SFMono-Regular, Menlo, Monaco, Consolas, 'Liberation Mono', 'Courier New', monospace",
                fontSize: 12,
                background: "#fafafa",
              }}
            >
              {logLoading ? (
                <p style={{ fontSize: 12 }}>日志加载中...</p>
              ) : logItems.length === 0 ? (
                <p style={{ fontSize: 12, color: "#6b7280" }}>
                  暂无日志记录。
                </p>
              ) : (
                logItems.map((it: any, idx: number) => {
                  const ts = it?.timestamp || "";
                  const level = it?.level || "";
                  const datasetLabel = formatDatasetLabel(it?.dataset);
                  const modeLabel = it?.mode || "";
                  const payload = it?.payload ?? {};
                  const text = JSON.stringify(payload, null, 2);
                  return (
                    <div
                      key={`${ts}-${idx}`}
                      style={{
                        marginBottom: 8,
                        paddingBottom: 8,
                        borderBottom: "1px solid #e5e7eb",
                      }}
                    >
                      <div
                        style={{
                          fontSize: 11,
                          color: "#4b5563",
                          marginBottom: 2,
                        }}
                      >
                        [{ts}] [{level}] {datasetLabel} {modeLabel}
                      </div>
                      <pre
                        style={{
                          margin: 0,
                          whiteSpace: "pre-wrap",
                          wordBreak: "break-all",
                        }}
                      >
                        {text}
                      </pre>
                    </div>
                  );
                })
              )}
            </div>
          </div>
        </div>
      )}
    </div>
  );
}
