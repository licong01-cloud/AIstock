const POLL_MS = 60_000;

export type DataAlerts = { count: number | null; issue?: "delayed" | "failed" };

export function startDataAlertPolling(
  request: (signal: AbortSignal) => Promise<Response>,
  publish: (alerts: DataAlerts) => void,
) {
  const controller = new AbortController();
  let sequence = 0;
  let timer: ReturnType<typeof setTimeout>;
  let count: number | null = null;

  async function poll() {
    const id = ++sequence;
    // A slow response is still usable. Mark the old count stale without starting a second request.
    timer = setTimeout(() => {
      if (id === sequence) publish({ count, issue: "delayed" });
    }, POLL_MS);
    try {
      const response = await request(controller.signal);
      if (!response.ok) throw new Error(`HTTP ${response.status}`);
      const data = await response.json();
      if (!Number.isSafeInteger(data?.count) || data.count < 0) throw new Error("无效告警数量");
      if (id !== sequence) return;
      count = data.count;
      publish({ count });
    } catch (error) {
      if (id !== sequence) return;
      console.warn("未确认告警数量读取失败", error);
      publish({ count, issue: "failed" });
    } finally {
      if (id === sequence) {
        clearTimeout(timer);
        timer = setTimeout(poll, POLL_MS);
      }
    }
  }

  // Strict Mode can dispose and recreate the effect in the same turn.
  queueMicrotask(() => {
    if (!controller.signal.aborted) void poll();
  });
  return () => {
    ++sequence;
    clearTimeout(timer);
    controller.abort();
  };
}
