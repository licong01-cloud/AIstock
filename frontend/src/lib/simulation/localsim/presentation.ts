import type {
  LocalSimAccount,
  LocalSimCutoverReadiness,
  LocalSimReplay,
  LocalSimReplayStatus,
  LocalSimSchedulerVerification,
} from "./types";
import { human, safeDate } from "./workbench";

export type DiagnosticTone = "normal" | "ok" | "warning" | "error";

export type DiagnosticItem = {
  label: string;
  value: string;
  tone?: DiagnosticTone;
};

export type ReplayCategory =
  | "blocked_terminal"
  | "blocked_retryable"
  | "waiting_inference"
  | "running"
  | "ready_live"
  | "live_active"
  | "cancelled";

export type ReplayView = {
  label: string;
  overviewStage: string;
  blocked: boolean;
  waitingInference: boolean;
  category: ReplayCategory;
  message: string | null;
  nextStep: string;
};

export type AccountReplayOverviewItem = {
  replayJobId: string;
  accountId: string;
  accountLabel: string;
  status: LocalSimReplayStatus;
  view: ReplayView;
  startDate: string;
  endDate: string;
  completedDate: string;
  nextDate: string;
  activationDate: string | null;
  blockedTradeDate: string | null;
  updatedAt: string;
};

export type AccountReplaySummary = {
  total: number;
  accountCount: number;
  blockedAccountCount: number;
  liveAccountCount: number;
  blockedCount: number;
  terminalBlockedCount: number;
  retryableBlockedCount: number;
  waitingInferenceCount: number;
  inProgressCount: number;
  readyForLiveCount: number;
  liveActiveCount: number;
  cancelledCount: number;
  items: AccountReplayOverviewItem[];
};

export function chinaTime(value: string | number | null | undefined): string {
  if (value == null) return "尚未读取";
  const date = new Date(value);
  if (!Number.isFinite(date.getTime())) return "时间无效";
  return `${new Intl.DateTimeFormat("zh-CN", {
    timeZone: "Asia/Shanghai", year: "numeric", month: "2-digit", day: "2-digit",
    hour: "2-digit", minute: "2-digit", second: "2-digit", hourCycle: "h23",
  }).format(date)}（北京时间）`;
}

export function onlyInFlightBlocker(readiness: LocalSimCutoverReadiness): boolean {
  return !readiness.ready && readiness.in_flight_economic_run_count > 0
    && readiness.blockers.length > 0
    && readiness.blockers.every((reason) => reason === `in_flight_economic_run_count:${readiness.in_flight_economic_run_count}`);
}

const blockerLabels: Record<string, string> = {
  required_relation_missing: "必要的账户或账本结构缺失",
  ledger_scope_runtime_fk_count: "账本关联约束不完整",
  orphan_ledger_scope_count: "存在未关联的账本记录",
  invalid_ledger_scope_count: "账本身份校验未通过",
  retained_lineage_missing: "保留账户缺少迁移关联记录",
  legacy_active_session_count: "旧版交易会话尚未结束",
  legacy_auto_run_count: "旧版自动运行尚未关闭",
  legacy_sentinel_count: "旧版校验账户尚未结束",
  in_flight_economic_run_count: "仍有交易日正在执行",
};

export function cutoverBlockerText(reason: string): string {
  const [code, ...values] = reason.split(":");
  const label = blockerLabels[code];
  const count = values.length === 1 && /^\d+$/.test(values[0]) ? `：${values[0]} 项` : "";
  return label ? `${label}${count}` : "存在尚未分类的前置条件，请按核验时间联系模拟盘维护人员";
}

function relationSummary(relationPresence: Record<string, boolean> | undefined): DiagnosticItem | null {
  if (!relationPresence || typeof relationPresence !== "object") return null;
  const entries = Object.entries(relationPresence);
  if (!entries.length) return null;
  const missingCount = entries.filter(([, present]) => !present).length;
  return {
    label: "核心数据结构",
    value: missingCount === 0
      ? `已全部就绪（${entries.length} / ${entries.length} 项）`
      : `缺失 ${missingCount} 项（共 ${entries.length} 项），请核查数据库初始化`,
    tone: missingCount === 0 ? "ok" : "error",
  };
}

export function cutoverDiagnosticItems(
  readiness: LocalSimCutoverReadiness,
  blockedAccountCount = 0,
  options?: { blockedTaskCount?: number; replayState?: "verified" | "unverified" },
): DiagnosticItem[] {
  const waiting = onlyInFlightBlocker(readiness);
  const replayUnverified = options?.replayState === "unverified";
  const blockedTaskCount = options?.blockedTaskCount ?? blockedAccountCount;
  const blockedSuffix = blockedTaskCount > blockedAccountCount
    ? `（共 ${blockedTaskCount} 项受阻任务）`
    : "";

  const conclusion = waiting
    ? `存在 ${readiness.in_flight_economic_run_count} 项在途经济交易日，切流暂缓等待`
    : readiness.ready
      ? replayUnverified
        ? "全局前置条件已满足，但各账户回放状态待核验"
        : blockedAccountCount > 0
          ? `全局前置条件已满足，但仍有 ${blockedAccountCount} 个账户回放受阻${blockedSuffix}`
          : "全局切流前置条件已全部满足"
      : `存在 ${readiness.blockers.length} 项前置阻塞，已保持后端保护`;

  const conclusionTone: DiagnosticTone = waiting
    ? "warning"
    : readiness.ready
      ? (replayUnverified || blockedAccountCount > 0 ? "warning" : "ok")
      : "error";

  const items: DiagnosticItem[] = [
    {
      label: "全局前置结论",
      value: conclusion,
      tone: conclusionTone,
    },
    {
      label: "在途经济交易日",
      value: readiness.in_flight_economic_run_count > 0
        ? `${readiness.in_flight_economic_run_count} 项正在执行`
        : "0 项（当前无在途交易日）",
      tone: readiness.in_flight_economic_run_count > 0 ? "warning" : "ok",
    },
    {
      label: "旧版运行清理",
      value: `活跃会话 ${readiness.legacy_active_session_count} 项；自动运行 ${readiness.legacy_auto_run_count} 项；校验账户 ${readiness.legacy_sentinel_count} 项`,
      tone: readiness.legacy_active_session_count + readiness.legacy_auto_run_count + readiness.legacy_sentinel_count > 0
        ? "error"
        : "ok",
    },
    {
      label: "历史账户迁移关联",
      value: readiness.missing_lineage_account_ids.length > 0
        ? `保留账户 ${readiness.retained_legacy_account_ids.length} 个，其中 ${readiness.missing_lineage_account_ids.length} 个缺少迁移关联`
        : `保留账户 ${readiness.retained_legacy_account_ids.length} 个，迁移关联完整`,
      tone: readiness.missing_lineage_account_ids.length > 0 ? "error" : "ok",
    },
  ];

  const relationItem = relationSummary(readiness.relation_presence);
  if (relationItem) items.push(relationItem);

  if (typeof readiness.runtime_fk_count === "number") {
    items.push({
      label: "账本外键约束",
      value: readiness.runtime_fk_count === 2
        ? "完整（2 / 2 项）"
        : `异常（当前 ${readiness.runtime_fk_count} / 2 项）`,
      tone: readiness.runtime_fk_count === 2 ? "ok" : "error",
    });
  }

  if (
    typeof readiness.orphan_ledger_scope_count === "number"
    || typeof readiness.invalid_ledger_scope_count === "number"
  ) {
    const orphan = readiness.orphan_ledger_scope_count ?? 0;
    const invalid = readiness.invalid_ledger_scope_count ?? 0;
    items.push({
      label: "账本范围核验",
      value: orphan === 0 && invalid === 0
        ? "未发现未关联或异常账本"
        : `未关联账本 ${orphan} 项；身份校验异常 ${invalid} 项`,
      tone: orphan === 0 && invalid === 0 ? "ok" : "error",
    });
  }

  items.push({
    label: "核验时间",
    value: chinaTime(readiness.checked_at),
  });

  items.push({
    label: "处理建议",
    value: waiting
      ? "等待在途交易日自动结束，页面将重新核验并恢复切流操作。"
      : readiness.ready
        ? replayUnverified
          ? "全局前置已通过，但各账户回放状态尚未取得最新核验；请刷新运行状态并确认各账户无阻塞。"
          : blockedAccountCount > 0
            ? "全局结构与旧版清理已达标；请先排查下方受阻账户的回放原因，再评估实时模拟盘接续。"
            : "全局前置条件已通过；实际接续实时模拟盘仍以各账户回放追赶完成与安全切换时点为准。"
        : "请先逐项解除上方列出的前置阻塞，待后端重新核验通过后再执行切流。",
  });

  return items;
}

const schedulerLoopReasonLabels: Record<string, string> = {
  SIMULATION_BACKGROUND_SCHEDULER_RUN_LOOP_OK: "后台调度循环正常",
  SIMULATION_BACKGROUND_SCHEDULER_STOPPED: "后台调度器未运行",
  SIMULATION_BACKGROUND_SCHEDULER_THREAD_DEAD: "后台调度线程不可用",
};

const schedulerRuntimeHealthLabels: Record<string, string> = {
  NO_CURRENT_DAY_BLOCKER: "当日无调度阻塞",
  CURRENT_DAY_BLOCKED: "当日存在调度阻塞",
  SCHEDULER_UNHEALTHY: "后台调度器状态异常",
};

export function schedulerDiagnosticItems(health: LocalSimSchedulerVerification): DiagnosticItem[] {
  const loop = health.scheduler_loop_health;
  const current = health.current_trade_date_blockers;
  const loopHealthy = loop?.status === "HEALTHY";
  const blockerClear = current?.status === "CLEAR" && current.blocker_count === 0;
  const loopReason = loop?.reason_code
    ? schedulerLoopReasonLabels[loop.reason_code] || "调度循环存在异常信号，请结合核验时间排查"
    : loopHealthy ? "调度循环运行正常" : "调度循环状态未返回";
  const consecutiveFailures = typeof loop?.consecutive_failure_count === "number"
    ? `；连续失败 ${loop.consecutive_failure_count} 次`
    : "";
  const effectiveLabel = health.effective_runtime_health
    ? schedulerRuntimeHealthLabels[health.effective_runtime_health] || "当日调度状态需要人工核查"
    : "综合健康结论未返回";

  return [
    {
      label: "核验交易日",
      value: safeDate(current?.trade_date),
    },
    {
      label: "调度器与线程",
      value: `调度器${health.running ? "运行中" : "已停止"}；后台线程${health.thread_alive ? "存活" : "不可用"}`,
      tone: health.running && health.thread_alive ? "ok" : "error",
    },
    {
      label: "调度循环健康度",
      value: `${loopHealthy ? "健康" : "需要检查"}（${loopReason}${consecutiveFailures}）`,
      tone: loopHealthy ? "ok" : "error",
    },
    {
      label: "当日阻塞核验",
      value: blockerClear
        ? "当日无阻塞（0 项）"
        : `发现当日阻塞或状态未清空（${Number.isInteger(current?.blocker_count) ? `${current?.blocker_count} 项` : "数量未返回"}）`,
      tone: blockerClear ? "ok" : "error",
    },
    {
      label: "当日综合结论",
      value: effectiveLabel,
      tone: health.effective_runtime_health === "NO_CURRENT_DAY_BLOCKER" ? "ok" : "error",
    },
    {
      label: "核验边界说明",
      value: "此项仅核验当日实时调度链路；历史回放是否追赶完成或受阻须查看各账户回放状态。",
    },
  ];
}

const replayLabels: Record<LocalSimReplayStatus, string> = {
  CREATED: "等待开始",
  RUNNING_HISTORICAL: "历史回放进行中",
  CAUGHT_UP: "已追赶至回放截止日",
  READY_FOR_LIVE: "等待接续实时模拟盘",
  ACTIVATION_PENDING_SAFE_BOUNDARY: "等待安全切换时点",
  LIVE_ACTIVE: "实时模拟盘已接续",
  FAILED_RETRYABLE: "执行受阻，等待自动重试",
  FAILED_TERMINAL: "回放已终止，需诊断",
  CANCELLED: "回放已取消",
};

const replayOverviewStages: Record<LocalSimReplayStatus, string> = {
  CREATED: "待启动",
  RUNNING_HISTORICAL: "历史回放中",
  CAUGHT_UP: "已追平历史区间",
  READY_FOR_LIVE: "待接续实时模拟盘",
  ACTIVATION_PENDING_SAFE_BOUNDARY: "等待安全切换时点",
  LIVE_ACTIVE: "已接续实时模拟盘",
  FAILED_RETRYABLE: "受阻待自动重试",
  FAILED_TERMINAL: "已终止（需排查）",
  CANCELLED: "已取消",
};

export function replaySourceLabel(sourceId: string | null | undefined): string {
  if (sourceId === "localsim.task_input_source_plan.v1") return "按已冻结的文件与数据库分界";
  if (sourceId === "dataset_files.frozen_market.v1") return "数据集文件";
  if (sourceId === "market.kline_minute_raw.v1") return "行情数据库";
  return "来源待核验";
}

export function replayFailureCategoryLabel(replay: LocalSimReplay): string {
  const reasonCode = typeof replay.failure_context?.reason_code === "string"
    ? replay.failure_context.reason_code
    : "";
  const rawMessage = typeof replay.failure_context?.message === "string"
    ? replay.failure_context.message
    : "";
  if (replay.status === "FAILED_RETRYABLE" && reasonCode === "SIMULATION_SELECTION_INFERENCE_IN_PROGRESS") {
    return "异步选股推理进行中（非故障）";
  }
  if (rawMessage === "LocalSim could not load minute market data") {
    return "历史分钟行情读取失败";
  }
  if (reasonCode === "REFERENCE_CLOSE_MISSING") {
    return "收盘参考价缺失";
  }
  if (reasonCode === "SIMULATION_SELECTION_INFERENCE_TIMEOUT") {
    return "选股推理超时";
  }
  if (reasonCode === "SIMULATION_SUBMIT_OUTSIDE_TRADING_WINDOW") {
    return "交易窗口校验受限";
  }
  if (reasonCode.startsWith("LOCALSIM_REPLAY_CALENDAR")) {
    return "交易日历范围校验失败";
  }
  if (reasonCode.startsWith("LOCALSIM_REPLAY_SOURCE")) {
    return "历史行情来源不一致";
  }
  if (replay.failure_code === "BrokerConnectivityError") {
    return "行情或模拟连接异常";
  }
  if (replay.failure_code === "DataUnavailableError") {
    return "历史行情或选股数据暂不可用";
  }
  if (replay.failure_code === "CanonicalPitRuntimeError") {
    return "PIT 资格校验未通过";
  }
  if (replay.failure_code === "RuntimeConfigInvalidError") {
    return "运行配置或交易窗口校验异常";
  }
  if (replay.failure_code === "ArtifactGenerationFailedError") {
    return "选股产物生成失败";
  }
  if (replay.failure_code || reasonCode) {
    return "后端执行异常（请按受阻交易日与任务时间核查）";
  }
  return "无异常记录";
}

export function replayPresentation(replay: LocalSimReplay): ReplayView {
  const reasonCode = typeof replay.failure_context?.reason_code === "string"
    ? replay.failure_context.reason_code
    : "";
  const rawMessage = typeof replay.failure_context?.message === "string"
    ? replay.failure_context.message
    : "";
  const inferencePending = replay.status === "FAILED_RETRYABLE"
    && reasonCode === "SIMULATION_SELECTION_INFERENCE_IN_PROGRESS";
  const label = inferencePending ? "等待选股推理（自动接续）" : replayLabels[replay.status] || "未识别的回放状态";
  const overviewStage = inferencePending ? "等待选股推理" : replayOverviewStages[replay.status] || "状态待核验";
  const blocked = !inferencePending && (replay.status === "FAILED_RETRYABLE" || replay.status === "FAILED_TERMINAL");

  let message: string | null = null;
  if (inferencePending) {
    message = "选股正在后台计算，完成后由调度器继续。";
  } else if (rawMessage === "LocalSim could not load minute market data") {
    message = "历史分钟行情读取失败，需要核对数据及交易资格；尚未完成该交易日。";
  } else if (reasonCode === "REFERENCE_CLOSE_MISSING") {
    message = "真实参考价缺失，需要核对合法估值依据。";
  } else if (reasonCode === "SIMULATION_SELECTION_INFERENCE_TIMEOUT") {
    message = "选股推理超时，需要核查选股服务状态后再评估恢复。";
  } else if (reasonCode === "SIMULATION_SUBMIT_OUTSIDE_TRADING_WINDOW") {
    message = "任务触发处于交易窗口之外，请核对交易时段与正式恢复条件。";
  } else if (reasonCode.startsWith("LOCALSIM_REPLAY_CALENDAR")) {
    message = "交易日历范围校验未通过，请核对回放区间与冻结日历。";
  } else if (reasonCode.startsWith("LOCALSIM_REPLAY_SOURCE")) {
    message = "历史行情来源与冻结配置不一致，请核对数据来源。";
  } else if (replay.failure_code === "CanonicalPitRuntimeError") {
    message = "PIT 资格校验未通过，需要核对历史数据覆盖与资产准入。";
  } else if (blocked) {
    message = "原任务尚未完成当前交易日；请核对数据、交易资格与正式恢复条件，资产以最后合法估值为准。";
  }

  let category: ReplayCategory = "running";
  let nextStep = "等待调度器继续推进历史回放。";
  if (replay.status === "FAILED_TERMINAL") {
    category = "blocked_terminal";
    nextStep = "核对受阻交易日的行情、交易资格与诊断归类，排除故障后按正式恢复流程处理。";
  } else if (inferencePending) {
    category = "waiting_inference";
    nextStep = "等待后台选股推理完成后由调度器自动接续，无需手动干预。";
  } else if (replay.status === "FAILED_RETRYABLE") {
    category = "blocked_retryable";
    nextStep = "等待调度器自动重试；若连续受阻，请核查受阻交易日的行情与参考价数据。";
  } else if (replay.status === "LIVE_ACTIVE") {
    category = "live_active";
    nextStep = "已完成历史追赶并接续实时模拟盘，按交易日持续运行。";
  } else if (
    replay.status === "CAUGHT_UP"
    || replay.status === "READY_FOR_LIVE"
    || replay.status === "ACTIVATION_PENDING_SAFE_BOUNDARY"
  ) {
    category = "ready_live";
    nextStep = "历史回放已追赶完成，等待下一个安全切换时点自动接续实时模拟盘。";
  } else if (replay.status === "CANCELLED") {
    category = "cancelled";
    nextStep = "该回放任务已取消；如需继续验证，请准备新的历史回放任务。";
  } else if (replay.status === "CREATED") {
    category = "running";
    nextStep = "确认账户已启动后，等待调度器按计划区间开始执行历史回放。";
  } else if (replay.status === "RUNNING_HISTORICAL") {
    category = "running";
    nextStep = "正在按冻结行情来源追赶历史交易日，完成后进入实时接续检查。";
  }

  return { label, overviewStage, blocked, waitingInference: inferencePending, category, message, nextStep };
}

export function replayBlockedTradeDate(replay: LocalSimReplay): string | null {
  const fromContext = typeof replay.failure_context?.trade_date === "string"
    ? replay.failure_context.trade_date
    : null;
  if (fromContext && /^\d{4}-\d{2}-\d{2}$/.test(fromContext)) return fromContext;
  if (replay.next_trade_date && /^\d{4}-\d{2}-\d{2}$/.test(replay.next_trade_date)) {
    return replay.next_trade_date;
  }
  return null;
}

export function replayDiagnosticItems(replay: LocalSimReplay): DiagnosticItem[] {
  const view = replayPresentation(replay);
  const blockedDate = view.blocked ? replayBlockedTradeDate(replay) : null;
  const items: DiagnosticItem[] = [
    {
      label: "诊断归类",
      value: replayFailureCategoryLabel(replay),
      tone: view.blocked ? "error" : view.waitingInference ? "warning" : "ok",
    },
    {
      label: "回放进度",
      value: `计划 ${safeDate(replay.start_trade_date)} 至 ${safeDate(replay.end_trade_date)}；已完成 ${safeDate(replay.completed_trade_date)}；待执行 ${safeDate(replay.next_trade_date)}`,
    },
  ];
  if (blockedDate) {
    items.push({
      label: "受阻交易日",
      value: blockedDate,
      tone: "error",
    });
  }
  items.push(
    {
      label: "实时接续日",
      value: safeDate(replay.activation_trade_date),
    },
    {
      label: "行情来源",
      value: replaySourceLabel(replay.historical_source_id),
    },
    {
      label: "任务版本",
      value: `第 ${replay.version} 版`,
    },
    {
      label: "下一步建议",
      value: view.nextStep,
      tone: view.blocked ? "warning" : "normal",
    },
  );
  return items;
}

const categoryPriority: Record<ReplayCategory, number> = {
  blocked_terminal: 0,
  blocked_retryable: 1,
  waiting_inference: 2,
  running: 3,
  ready_live: 4,
  live_active: 5,
  cancelled: 6,
};

export function summarizeAccountReplays(
  replays: LocalSimReplay[],
  accounts: LocalSimAccount[] = [],
): AccountReplaySummary {
  const accountMap = new Map(accounts.map((account) => [account.account_id, account]));

  // Assign deterministic per-account display labels based on immutable account identity
  // (created_at asc, then account_id asc), never mutable replay status or updated_at.
  const distinctAccountIds = Array.from(new Set(replays.map((replay) => replay.simulation_account_id)));
  const accountBaseNames = new Map<string, string>();
  const accountsByBaseName = new Map<string, string[]>();
  for (const accountId of distinctAccountIds) {
    const account = accountMap.get(accountId);
    const baseName = human(account?.account_name, "历史模拟账户");
    accountBaseNames.set(accountId, baseName);
    const group = accountsByBaseName.get(baseName) ?? [];
    group.push(accountId);
    accountsByBaseName.set(baseName, group);
  }
  const stableAccountLabels = new Map<string, string>();
  for (const [baseName, ids] of accountsByBaseName.entries()) {
    if (ids.length === 1) {
      stableAccountLabels.set(ids[0], baseName);
      continue;
    }
    const ordered = [...ids].sort((leftId, rightId) => {
      const leftCreated = accountMap.get(leftId)?.created_at ?? "";
      const rightCreated = accountMap.get(rightId)?.created_at ?? "";
      if (leftCreated !== rightCreated) return leftCreated.localeCompare(rightCreated);
      return leftId.localeCompare(rightId);
    });
    ordered.forEach((accountId, index) => {
      stableAccountLabels.set(accountId, `${baseName}（账户 ${index + 1}）`);
    });
  }

  // Assign deterministic task sequence numbers when one account owns multiple replay jobs.
  const jobsByAccount = new Map<string, LocalSimReplay[]>();
  for (const replay of replays) {
    const list = jobsByAccount.get(replay.simulation_account_id) ?? [];
    list.push(replay);
    jobsByAccount.set(replay.simulation_account_id, list);
  }
  const stableTaskNumber = new Map<string, number>();
  for (const jobs of jobsByAccount.values()) {
    if (jobs.length <= 1) continue;
    const orderedJobs = [...jobs].sort((left, right) => {
      if (left.created_at !== right.created_at) return left.created_at.localeCompare(right.created_at);
      return left.replay_job_id.localeCompare(right.replay_job_id);
    });
    orderedJobs.forEach((job, index) => {
      stableTaskNumber.set(job.replay_job_id, index + 1);
    });
  }

  const resolved = replays.map((replay) => {
    const accountLabelBase = stableAccountLabels.get(replay.simulation_account_id) ?? "历史模拟账户";
    const taskNo = stableTaskNumber.get(replay.replay_job_id);
    const accountLabel = taskNo ? `${accountLabelBase} · 任务 ${taskNo}` : accountLabelBase;
    return { replay, accountLabel, view: replayPresentation(replay) };
  });

  const sorted = [...resolved].sort((left, right) => {
    const priorityDiff = categoryPriority[left.view.category] - categoryPriority[right.view.category];
    if (priorityDiff !== 0) return priorityDiff;
    const updatedDiff = right.replay.updated_at.localeCompare(left.replay.updated_at);
    if (updatedDiff !== 0) return updatedDiff;
    return left.replay.replay_job_id.localeCompare(right.replay.replay_job_id);
  });

  const items: AccountReplayOverviewItem[] = sorted.map(({ replay, accountLabel, view }) => ({
    replayJobId: replay.replay_job_id,
    accountId: replay.simulation_account_id,
    accountLabel,
    status: replay.status,
    view,
    startDate: safeDate(replay.start_trade_date),
    endDate: safeDate(replay.end_trade_date),
    completedDate: safeDate(replay.completed_trade_date),
    nextDate: safeDate(replay.next_trade_date),
    activationDate: replay.activation_trade_date && /^\d{4}-\d{2}-\d{2}$/.test(replay.activation_trade_date)
      ? replay.activation_trade_date
      : null,
    blockedTradeDate: view.blocked ? replayBlockedTradeDate(replay) : null,
    updatedAt: chinaTime(replay.updated_at),
  }));

  let terminalBlockedCount = 0;
  let retryableBlockedCount = 0;
  let waitingInferenceCount = 0;
  let inProgressCount = 0;
  let readyForLiveCount = 0;
  let liveActiveCount = 0;
  let cancelledCount = 0;

  const blockedAccounts = new Set<string>();
  const accountCategories = new Map<string, ReplayCategory[]>();

  for (const item of items) {
    const cats = accountCategories.get(item.accountId) ?? [];
    cats.push(item.view.category);
    accountCategories.set(item.accountId, cats);
    if (item.view.blocked) blockedAccounts.add(item.accountId);

    switch (item.view.category) {
      case "blocked_terminal":
        terminalBlockedCount += 1;
        break;
      case "blocked_retryable":
        retryableBlockedCount += 1;
        break;
      case "waiting_inference":
        waitingInferenceCount += 1;
        break;
      case "running":
        inProgressCount += 1;
        break;
      case "ready_live":
        readyForLiveCount += 1;
        break;
      case "live_active":
        liveActiveCount += 1;
        break;
      case "cancelled":
        cancelledCount += 1;
        break;
    }
  }

  let liveAccountCount = 0;
  for (const cats of accountCategories.values()) {
    const activeCats = cats.filter((category) => category !== "cancelled");
    if (activeCats.length > 0 && activeCats.every((category) => category === "live_active")) {
      liveAccountCount += 1;
    }
  }

  return {
    total: items.length,
    accountCount: distinctAccountIds.length,
    blockedAccountCount: blockedAccounts.size,
    liveAccountCount,
    blockedCount: terminalBlockedCount + retryableBlockedCount,
    terminalBlockedCount,
    retryableBlockedCount,
    waitingInferenceCount,
    inProgressCount,
    readyForLiveCount,
    liveActiveCount,
    cancelledCount,
    items,
  };
}

export const readableName = human;
