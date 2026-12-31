import { useCallback, useEffect, useState } from "react";
import { backendRequest } from "../localDataShared";
import { useLatestRead, useLiveRefresh } from "./useLatestRead";

export function useLogs() {
  const [logsLimit, setLogsLimit] = useState<number>(50);
  const [testingRuns, setTestingRuns] = useState<any[]>([]);
  const [ingestionLogs, setIngestionLogs] = useState<any[]>([]);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState<string | null>(null);

  const [testingOffset, setTestingOffset] = useState<number>(0);
  const [logsOffset, setLogsOffset] = useState<number>(0);
  const [selectedLogKeys, setSelectedLogKeys] = useState<string[]>([]);
  const [testingTotal, setTestingTotal] = useState<number>(0);
  const [logsTotal, setLogsTotal] = useState<number>(0);

  const { begin } = useLatestRead(`${testingOffset}:${logsOffset}:${logsLimit}`);
  const loadLogs = useCallback(async () => {
    const read = begin();
    if (!read) return;
    setLoading(true);
    setError(null);
    try {
      const [runs, logs] = await Promise.all([
        backendRequest(
          "GET",
          `/api/testing/runs?limit=30&offset=${testingOffset}`,
          { signal: read.signal },
        ),
        backendRequest(
          "GET",
          `/api/ingestion/logs?limit=${logsLimit}&offset=${logsOffset}`,
          { signal: read.signal },
        ),
      ]);
      if (!read.current()) return;
      setTestingRuns(Array.isArray(runs?.items) ? runs.items : []);
      setIngestionLogs(Array.isArray(logs?.items) ? logs.items : []);
      setTestingTotal(Number(runs?.total || 0));
      setLogsTotal(Number(logs?.total || 0));
    } catch (e: any) {
      if (!read.current()) return;
      setError(e?.message || "加载日志失败");
    } finally {
      if (read.current()) setLoading(false);
    }
  }, [begin, logsLimit, testingOffset, logsOffset]);

  const refreshLogs = useLiveRefresh(loadLogs);

  useEffect(() => {
    loadLogs();
  }, [loadLogs]);

  // 当翻页或修改每页条数时，自动清空当前所有选择，实现“每页独立选择”语义
  useEffect(() => {
    setSelectedLogKeys([]);
  }, [logsOffset, logsLimit]);

  return {
    logsLimit, setLogsLimit, testingRuns, ingestionLogs, loading, error, setError,
    testingOffset, setTestingOffset, logsOffset, setLogsOffset, selectedLogKeys,
    setSelectedLogKeys, testingTotal, logsTotal, loadLogs, refreshLogs,
  };
}
