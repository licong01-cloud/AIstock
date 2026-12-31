export const TDX_BASE =
  process.env.NEXT_PUBLIC_TDX_BACKEND_BASE || "http://127.0.0.1:8001";

export type DataSource = "TDX" | "Tushare" | "xtquant" | "News";

export const INGESTION_DATASETS_BY_SOURCE: Record<DataSource, Record<string, string>> = {
  TDX: {
    kline_daily_raw: "日线（未复权 RAW）",
    kline_daily_raw_go: "日线（未复权 RAW · Go 直连）",
  },
  Tushare: {
    stk_shock: "个股异常波动（原文；可选）",
    stk_high_shock: "个股严重异常波动（原文；可选）",
    stk_alert: "个股重点提示（参考区间；可选）",
    idx_anns: "指数公司公告（原文；可选）",
    stk_seasoned: "增发进程（原文及修订；可选）",
    vix_index: "VIX 美国日频指数（可选；美国交易日历）",
    index_global: "美股三大指数（标普500/纳斯达克/道琼斯）",
    us_tradecal: "美股交易日历（含开市及休市日）",
    stock_daily_afterhours: "股票盘后成交量额（手/千元；可选）",
    etf_share_size: "ETF 每日份额和规模（Tushare etf_share_size）",
    etf_basic_snapshots: "ETF 基础信息每日观察快照（Tushare etf_basic）",
    stock_moneyflow_ts: "个股资金流（moneyflow · Tushare）",
    daily_basic: "股票每日指标（Tushare daily_basic）",
    index_daily: "指数日线行情（Tushare index_daily）",
    cyq_perf: "筹码分布绩效（Tushare cyq_perf）",
    cyq_chips: "每日筹码分布（Tushare cyq_chips）",
    sw_sector: "申万行业板块（分类+成分股+日线）",
    sw_index_classify: "申万行业分类（Tushare index_classify）",
    sw_index_member: "申万行业成分股PIT映射（Tushare index_member_all）",
    sw_daily: "申万行业指数日线（Tushare sw_daily）",
    sector_data: "申万L2行业展开到个股（22列，后处理）",
    suspend_d: "每日停复牌信息（Tushare）",
    stk_limit: "每日涨跌停价格（Tushare stk_limit）",
    margin_detail: "融资融券明细（Tushare margin_detail）",
    anns_metadata: "公告元数据（Eastmoney/Cninfo，滚动两天）",
    tushare_forecast_raw: "业绩预告原始数据（Tushare forecast_vip）",
    tushare_express_raw: "业绩快报原始数据（Tushare express_vip）",
    tushare_fina_indicator_raw: "财务指标原始数据（Tushare fina_indicator_vip）",
    stock_st_events: "ST 风险警示事件（Tushare st）",
    stock_universe_pit_events: "ST PIT 派生事件（本地规则）",
    stock_universe_pit_spans: "ST PIT 可选区间（本地规则）",
    stock_universe_pit_state: "ST PIT 派生表状态（本地规则）",
  },
  xtquant: {
    xtquant_pershare_index: "每股主要指标（PershareIndex）",
  },
  News: {
    news_realtime: "新闻实时入库（多源快讯）",
  },
};

// 合并所有数据集为平面映射（用于任务列表显示）
export const INGESTION_DATASETS: Record<string, string> = Object.values(
  INGESTION_DATASETS_BY_SOURCE
).reduce((acc, sourceMap) => ({ ...acc, ...sourceMap }), {});

export async function backendRequest<T = any>(
  method: string,
  path: string,
  options: RequestInit = {},
): Promise<T> {
  const url = `${TDX_BASE.replace(/\/$/, "")}${path}`;
  const controller = new AbortController();
  // Increase timeout to 10 minutes (600000ms) as requested for long-running data checks
  const timeoutId = setTimeout(() => controller.abort(), 600000);
  const caller = options.signal;
  const abort = () => controller.abort();
  if (caller?.aborted) abort();
  else caller?.addEventListener("abort", abort, { once: true });
  try {
    let res: Response;
    try {
      res = await fetch(url, {
        ...options,
        method,
        signal: controller.signal,
      });
    } catch (err: any) {
      // 统一处理浏览器/Next.js 的 AbortError，避免出现“signal is aborted without reason”这类底层报错
      if (err && (err.name === "AbortError" || String(err.message || "").includes("aborted"))) {
        throw new Error("请求已超时或被中断，请稍后重试。");
      }
      throw err;
    }
    if (!res.ok) {
      let content: string | undefined;
      try {
        content = await res.text();
      } catch {
        content = undefined;
      }
      throw new Error(
        `后端请求失败: HTTP ${res.status} ${res.statusText}${
          content ? ` | ${content}` : ""
        }`,
      );
    }
    if (!res.body) return {} as T;
    const text = await res.text();
    if (!text) return {} as T;
    return JSON.parse(text) as T;
  } finally {
    caller?.removeEventListener("abort", abort);
    clearTimeout(timeoutId);
  }
}

export function formatDateTime(value?: string | null): string {
  if (!value) return "—";
  try {
    const d = new Date(value);
    if (Number.isNaN(d.getTime())) return String(value);
    const s = d.toLocaleString("zh-CN", {
      timeZone: "Asia/Shanghai",
      year: "numeric",
      month: "2-digit",
      day: "2-digit",
      hour: "2-digit",
      minute: "2-digit",
      second: "2-digit",
      hour12: false,
    });
    return s.replace(/\//g, "-");
  } catch {
    return String(value);
  }
}
