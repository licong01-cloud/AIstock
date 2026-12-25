import { Badge } from "@/components/ui/badge";
import { chinaTime, replayDiagnosticItems, replayPresentation } from "@/lib/simulation/localsim/presentation";
import type { LocalSimReplay } from "@/lib/simulation/localsim/types";
import styles from "../localsim.module.css";

export function LocalSimReplayStatus({ replay }: { replay: LocalSimReplay }) {
  const view = replayPresentation(replay);
  const diagnostics = replayDiagnosticItems(replay);
  return (
    <div className={styles.replayStatus}>
      <Badge
        className={`${styles.replayBadge} ${view.blocked ? styles.replayBlocked : ""}`}
        variant={view.blocked ? "destructive" : "secondary"}
      >
        {view.label}
      </Badge>
      {view.message && <p>{view.message}</p>}
      <p className={styles.statusMeta}>任务更新时间：{chinaTime(replay.updated_at)}</p>
      <details className={styles.statusDetails}>
        <summary>查看回放诊断说明</summary>
        <dl className={styles.diagnosticList}>
          {diagnostics.map((item) => (
            <div key={item.label} className={styles.diagnosticRow}>
              <dt>{item.label}</dt>
              <dd
                className={
                  item.tone === "error"
                    ? styles.diagnosticError
                    : item.tone === "warning"
                      ? styles.diagnosticWarn
                      : item.tone === "ok"
                        ? styles.diagnosticOk
                        : undefined
                }
              >
                {item.value}
              </dd>
            </div>
          ))}
        </dl>
      </details>
    </div>
  );
}
