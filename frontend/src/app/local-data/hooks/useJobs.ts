import { useCallback, useEffect, useState } from "react";
import { backendRequest } from "../localDataShared";
import { useLatestRead, useLiveRefresh } from "./useLatestRead";

export function useJobs() {
  const [items, setItems] = useState<any[]>([]);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [activeOnly, setActiveOnly] = useState(true);
  const [limit, setLimit] = useState<number>(50);
  const [autoRefresh, setAutoRefresh] = useState(true);
  const [lastUserActionAt, setLastUserActionAt] = useState<number>(0);

  // QMT 任务相关状态
  const [qmtTasks, setQmtTasks] = useState<any[]>([]);
  const [qmtLoading, setQmtLoading] = useState(false);
  const [selectedQmtTask, setSelectedQmtTask] = useState<any>(null);
  const [showQmtTaskLogs, setShowQmtTaskLogs] = useState(false);
  const [qmtTaskLogs, setQmtTaskLogs] = useState<any[]>([]);

  const [logJobId, setLogJobId] = useState<string | null>(null);
  const [logItems, setLogItems] = useState<any[]>([]);
  const [logLoading, setLogLoading] = useState(false);

  const filter = `${activeOnly}:${limit}`;
  const { begin: beginJobs } = useLatestRead(filter);
  const { begin: beginTasks } = useLatestRead(filter);
  const { begin: beginProgress, invalidate: cancelProgress } = useLatestRead("progress");
  const { begin: beginDetails, invalidate: cancelDetails } = useLatestRead("details");

  // 加载 QMT 任务列表
  const loadQmtTasks = useCallback(async () => {
    const read = beginTasks();
    if (!read) return;
    setQmtLoading(true);
    try {
      const data = await backendRequest("GET", `/api/v1/qmt/data/tasks?active_only=${activeOnly}&limit=${limit}`, { signal: read.signal });
      if (!read.current()) return;
      setQmtTasks(data.tasks || []);
    } catch (e: any) {
      if (!read.current()) return;
      console.error("加载 QMT 任务失败:", e);
    } finally {
      if (read.current()) setQmtLoading(false);
    }
  }, [beginTasks, activeOnly, limit]);

  // 加载 QMT 任务日志
  const loadQmtTaskLogs = useCallback(async (taskId: string) => {
    const read = beginProgress();
    if (!read) return;
    try {
      const data = await backendRequest("GET", `/api/v1/qmt/data/tasks/${taskId}/progress`, { signal: read.signal });
      if (!read.current()) return;
      setQmtTaskLogs(data.logs || []);
    } catch (e: any) {
      if (!read.current()) return;
      console.error("加载 QMT 任务日志失败:", e);
    }
  }, [beginProgress]);

  useEffect(() => {
    loadQmtTasks();
  }, [loadQmtTasks]);

  const loadJobs = useCallback(async () => {
    const read = beginJobs();
    if (!read) return;
    setLoading(true);
    setError(null);
    try {
      const qs = new URLSearchParams();
      qs.set("limit", String(limit));
      qs.set("active_only", String(activeOnly));
      const data: any = await backendRequest(
        "GET",
        `/api/ingestion/jobs?${qs.toString()}`,
        { signal: read.signal },
      );
      if (!read.current()) return;
      setItems(Array.isArray(data?.items) ? data.items : []);
    } catch (e: any) {
      if (!read.current()) return;
      setError(e?.message || "加载任务失败");
    } finally {
      if (read.current()) setLoading(false);
    }
  }, [beginJobs, activeOnly, limit]);

  const refreshJobs = useLiveRefresh(loadJobs);

  useEffect(() => {
    loadJobs();
  }, [loadJobs]);

  useEffect(() => {
    if (!autoRefresh) return;
    const anyActive = items.some((job: any) => {
      const st = String(job?.status || "").toLowerCase();
      return ["running", "queued", "pending"].includes(st);
    });
    const recentActionWindowMs = 60_000;
    const recentlyTriggered = lastUserActionAt > 0 && Date.now() - lastUserActionAt <= recentActionWindowMs;
    if (!anyActive && !recentlyTriggered) return;
    const id = setTimeout(() => {
      loadJobs();
    }, 5000);
    return () => clearTimeout(id);
  }, [autoRefresh, items, loadJobs, lastUserActionAt]);

  const openQmtLogs = (task: any) => {
    setSelectedQmtTask(task);
    loadQmtTaskLogs(task.task_id);
    setShowQmtTaskLogs(true);
  };

  const closeQmtLogs = () => {
    cancelProgress();
    setShowQmtTaskLogs(false);
  };

  const openJobLogs = async (jobIdValue: string) => {
    const read = beginDetails();
    if (!read) return;
    try {
      setLogLoading(true);
      setLogJobId(jobIdValue);
      const data: any = await backendRequest(
        "GET",
        `/api/ingestion/logs?job_id=${jobIdValue}&limit=500&offset=0`,
        { signal: read.signal },
      );
      const items = Array.isArray(data?.items) ? data.items : [];
      if (!read.current()) return;
      setLogItems(items);
    } catch (e: any) {
      if (!read.current()) return;
      setError(e?.message || "加载运行日志失败");
    } finally {
      if (read.current()) setLogLoading(false);
    }
  };

  const closeJobLogs = () => {
    cancelDetails();
    setLogJobId(null);
    setLogItems([]);
    setLogLoading(false);
  };

  return {
    items, loading, error, setError, activeOnly, setActiveOnly, limit, setLimit,
    autoRefresh, setAutoRefresh, setLastUserActionAt, qmtTasks, qmtLoading,
    selectedQmtTask, showQmtTaskLogs, qmtTaskLogs, openQmtLogs, closeQmtLogs,
    logJobId, logItems, logLoading, openJobLogs, closeJobLogs, loadJobs, refreshJobs,
  };
}
