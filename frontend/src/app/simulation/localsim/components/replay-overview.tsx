"use client";

import { Alert, AlertDescription, AlertTitle } from "@/components/ui/alert";
import { chinaTime, summarizeAccountReplays } from "@/lib/simulation/localsim/presentation";
import type { LocalSimAccount, LocalSimListResponse, LocalSimReplay } from "@/lib/simulation/localsim/types";
import type { LocalSimReadback } from "@/lib/simulation/localsim/use-readback";
import styles from "../localsim.module.css";

type Props = {
  replays: LocalSimReadback<LocalSimListResponse<LocalSimReplay>>;
  accounts?: LocalSimAccount[];
  accountsError?: boolean;
  globalReady: boolean;
};

export function LocalSimReplayOverview({ replays, accounts = [], accountsError = false, globalReady }: Props) {
  const items = replays.data?.items ?? [];
  const summary = summarizeAccountReplays(items, accounts);
  const hasData = replays.data !== null;
  const fresh = hasData && !replays.error && !replays.stale;
  const hasBlocked = fresh && summary.blockedAccountCount > 0;
  const allLive = fresh && summary.accountCount > 0
    && summary.liveAccountCount === summary.accountCount
    && summary.blockedCount === 0;

  const blockedHeadline = summary.blockedCount > summary.blockedAccountCount
    ? `${summary.blockedAccountCount} 个账户回放受阻（共 ${summary.blockedCount} 项受阻任务）`
    : `${summary.blockedAccountCount} 个账户回放受阻`;

  const title = replays.error
    ? "各账户回放与接续状态 · 回放进度读取失败"
    : !hasData
      ? "各账户回放与接续状态 · 正在读取各账户回放进度"
      : replays.stale
        ? "各账户回放与接续状态 · 回放状态已过期，等待重新核验"
        : hasBlocked
          ? `各账户回放与接续状态 · ${blockedHeadline}`
          : summary.total === 0
            ? "各账户回放与接续状态 · 暂无历史回放任务"
            : allLive
              ? `各账户回放与接续状态 · 全部 ${summary.accountCount} 个账户已接续实时模拟盘`
              : `各账户回放与接续状态 · 共 ${summary.accountCount} 个账户 / ${summary.total} 项任务（进行中 ${summary.inProgressCount + summary.waitingInferenceCount} / 待接续 ${summary.readyForLiveCount} / 实时运行 ${summary.liveActiveCount}）`;

  const cardTone = replays.error || hasBlocked
    ? styles.statusError
    : !fresh
      ? (hasData ? styles.statusWaiting : "")
      : allLive
        ? styles.statusSuccess
        : summary.waitingInferenceCount > 0 || summary.inProgressCount > 0 || summary.readyForLiveCount > 0
          ? styles.statusWaiting
          : "";

  return (
    <Alert
      aria-label="各账户回放与接续状态"
      className={`${styles.statusCard} ${styles.replayOverviewCard} ${cardTone}`}
      variant={replays.error || hasBlocked ? "destructive" : "default"}
    >
      <AlertTitle className={styles.statusTitle}>{title}</AlertTitle>
      <AlertDescription className={styles.statusContent}>
        {replays.error ? (
          <p>回放进度读取失败，各账户回放结论待核验；切流前置通过不代表各账户无阻塞，请刷新重试。</p>
        ) : !hasData ? (
          <p>正在核验各账户历史回放进度与实时模拟盘接续状态。</p>
        ) : replays.stale ? (
          <p>回放进度已过期，各账户回放结论待重新核验；请等待自动刷新或点击刷新运行状态。</p>
        ) : hasBlocked ? (
          <p>
            {globalReady
              ? `全局切流前置检查已通过，但仍有 ${blockedHeadline}（已终止 ${summary.terminalBlockedCount} 项、受阻重试 ${summary.retryableBlockedCount} 项）；切流前置与逐账户回放进度相互独立，不可将受阻账户视为可接续实时模拟盘。`
              : `当前有 ${blockedHeadline}（已终止 ${summary.terminalBlockedCount} 项、受阻重试 ${summary.retryableBlockedCount} 项），请逐账户排查阻塞原因与受阻交易日。`}
          </p>
        ) : summary.total === 0 ? (
          <p>当前尚未登记历史回放任务；如需先验证历史表现再接续实时模拟盘，可前往历史回放页准备任务。</p>
        ) : (
          <p className={styles.replayOverviewSummary}>
            当前无账户回放阻塞（共 {summary.accountCount} 个账户 / {summary.total} 项任务）：进行中 {summary.inProgressCount} 项、等待选股推理 {summary.waitingInferenceCount} 项、待接续实时模拟盘 {summary.readyForLiveCount} 项、已接续实时运行 {summary.liveActiveCount} 项
            {summary.cancelledCount > 0 ? `、已取消 ${summary.cancelledCount} 项` : ""}。
          </p>
        )}
        {accountsError && (
          <p className={styles.diagnosticWarn}>账户名称目录读取失败，暂以默认名称展示；点击刷新运行状态将重试读取。</p>
        )}
        {!fresh && summary.items.length > 0 && (
          <p className={styles.statusMeta}>
            以下为上次成功读取（{chinaTime(replays.updatedAt)}）的账户回放记录，当前状态待核验：
          </p>
        )}
        {summary.items.length > 0 && (
          <ul className={styles.replayOverviewList}>
            {summary.items.map((item) => (
              <li
                key={item.replayJobId}
                className={`${styles.replayOverviewItem} ${item.view.blocked ? styles.replayOverviewItemBlocked : ""}`}
              >
                <div className={styles.replayOverviewHeader}>
                  <strong>{item.accountLabel}</strong>
                  <span className={styles.replayOverviewStage}>回放阶段：{item.view.overviewStage}</span>
                </div>
                <p className={styles.replayOverviewMeta}>
                  已完成 {item.completedDate}；待执行 {item.nextDate}；计划截止 {item.endDate}
                  {item.activationDate ? `；实时接续 ${item.activationDate}` : ""}
                </p>
                {item.view.message && (
                  <p className={styles.replayOverviewReason}>
                    {item.view.blocked
                      ? `阻塞原因${item.blockedTradeDate ? `（受阻日 ${item.blockedTradeDate}）` : ""}：${item.view.message}`
                      : `当前说明：${item.view.message}`}
                  </p>
                )}
                <p className={styles.replayOverviewNext}>下一步：{item.view.nextStep}</p>
              </li>
            ))}
          </ul>
        )}
        <p className={styles.statusMeta}>
          回放状态最近读取：{chinaTime(replays.updatedAt)}{replays.refreshing ? " · 正在刷新" : ""}
        </p>
      </AlertDescription>
    </Alert>
  );
}
