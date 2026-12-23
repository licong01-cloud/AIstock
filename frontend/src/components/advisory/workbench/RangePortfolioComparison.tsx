"use client";

import type { ReferenceBasis, ReferenceComparison, ReferenceMetrics, ReferenceNavPoint } from "@/lib/api/advisoryWorkbench";
import { Empty } from "./shared";
import styles from "./workbench.module.css";

type NamedRun = { range_run_id: string; name: string };
type Trace = { id: string; name: string; points: ReferenceNavPoint[]; color: string; benchmark?: boolean };
const colors = ["#2563eb", "#7c3aed", "#0891b2", "#d97706", "#db2777", "#059669", "#be123c", "#9333ea"];
const color = (i: number) => colors[i] || `hsl(${i * 137.5 % 360} 65% 43%)`;
const percent = (n: number | null) => n == null ? "—" : `${(n * 100).toFixed(2)}%`;
const decimal = (n: number | null) => n == null ? "—" : n.toFixed(2);
const integer = (n: number | null) => n == null ? "—" : String(n);

const columns: { group: string; metrics: { key: keyof ReferenceMetrics; label: string; format: (n: number | null) => string }[] }[] = [
  { group: "收益与超额", metrics: [
    { key: "cumulative_return", label: "累计净收益", format: percent },
    { key: "annualized_return", label: "年化收益", format: percent },
    { key: "benchmark_cumulative_return", label: "沪深300累计收益", format: percent },
    { key: "cumulative_excess_return", label: "相对基准累计超额", format: percent },
  ] },
  { group: "回撤与风险调整", metrics: [
    { key: "max_drawdown", label: "最大回撤", format: percent },
    { key: "max_drawdown_duration", label: "最长水下交易日", format: integer },
    { key: "excess_max_drawdown", label: "超额最大回撤", format: percent },
    { key: "annualized_volatility", label: "年化波动率", format: percent },
    { key: "sharpe", label: "夏普", format: decimal },
    { key: "calmar", label: "卡玛", format: decimal },
    { key: "information_ratio", label: "信息比率", format: decimal },
  ] },
  { group: "交易摩擦与可执行性", metrics: [
    { key: "mean_daily_turnover", label: "日均双边换手", format: percent },
    { key: "cumulative_cost_bps", label: "累计费用 (bps)", format: decimal },
    { key: "cash_fraction", label: "日均现金闲置", format: percent },
    { key: "blocked_buy_fraction", label: "涨停 / 停牌买入受限", format: percent },
    { key: "mean_holding_days", label: "平均观察持仓交易日", format: decimal },
  ] },
  { group: "稳健性", metrics: [
    { key: "monthly_win_rate", label: "月度跑赢率", format: percent },
    { key: "worst_month_return", label: "最差单月收益", format: percent },
    { key: "worst_week_return", label: "最差单周收益", format: percent },
  ] },
];

const reasons: Record<string, string> = {
  NO_COMMON_PUBLICATIONS: "暂无共同发布名单", COMMON_CALENDAR_GAP: "共同名单交易日存在缺口",
  LIST_IDENTITY_UNKNOWN: "冻结名单身份不完整", LIST_TRANSITION_UNKNOWN: "名单持仓变更链不完整",
  PUBLICATION_MISSING_IN_SCOPE: "区间内缺少名单", DUPLICATE_PUBLICATION: "当日名单重复",
  PRICE_OR_ADJUSTMENT_MISSING: "行情或复权数据缺失", LIMIT_DATA_MISSING: "涨跌停价格数据缺失",
  BENCHMARK_OPEN_MISSING: "基准开盘价缺失", BENCHMARK_CLOSE_MISSING: "基准收盘价缺失",
  CALENDAR_UNKNOWN: "交易日历缺失", SUSPENDED: "停牌估值缺失", EXIT_NOT_EXECUTABLE: "卖出受限",
};
const reasonText = (reason: string | null, fallback = "暂无可评估净值") => reason ? reasons[reason] ?? reason : fallback;

function Curve({ traces, dates, drawdown }: { traces: Trace[]; dates: string[]; drawdown: boolean }) {
  const baseline = drawdown ? 0 : 1;
  const value = (point: ReferenceNavPoint) => drawdown ? point.drawdown_bps == null ? null : point.drawdown_bps / 10000 : point.nav;
  const valid = traces.flatMap(trace => trace.points.map(value).filter((v): v is number => v != null));
  if (!valid.length) return <Empty>共同窗口暂无可绘制的估值。</Empty>;
  const low = Math.min(drawdown ? -.01 : .99, ...valid);
  const high = Math.max(drawdown ? 0 : 1.01, ...valid);
  const spread = high - low;
  const x = (i: number) => 62 + i / Math.max(1, dates.length) * 626;
  const y = (v: number) => 207 - (v - low) / spread * 176;
  const path = (trace: Trace) => {
    let pen = true;
    const points = [`M${x(0)},${y(baseline)}`];
    for (const [i, point] of trace.points.entries()) {
      const v = value(point);
      if (v == null) { pen = false; continue; }
      points.push(`${pen ? "L" : "M"}${x(i + 1)},${y(v)}`);
      pen = true;
    }
    return points.join(" ");
  };
  return <svg className={styles.chartSvg} viewBox="0 0 720 245" role="img" aria-label={drawdown ? "策略与沪深300水下回撤曲线" : "策略与沪深300标准化累计净值曲线"}>
    {[0, .25, .5, .75, 1].map(t => <g key={t}>
      <line x1="62" x2="688" y1={y(low + spread * t)} y2={y(low + spread * t)} stroke="#e2e8f0" />
      <text x="5" y={y(low + spread * t) + 4}>{drawdown ? percent(low + spread * t) : (low + spread * t).toFixed(3)}</text>
    </g>)}
    <line x1="62" x2="688" y1={y(baseline)} y2={y(baseline)} stroke="#94a3b8" strokeDasharray="3 4" />
    {traces.map(trace => <path key={trace.id} d={path(trace)} fill="none" stroke={trace.color} strokeWidth={trace.benchmark ? 1.6 : 2.1} strokeDasharray={trace.benchmark ? "5 4" : undefined}><title>{trace.name}</title></path>)}
    <text x="62" y="235">{dates[0]}</text><text x="688" y="235" textAnchor="end">{dates.at(-1)}</text>
  </svg>;
}

export default function RangePortfolioComparison({ reference, runs, basis }: { reference: ReferenceComparison; runs: NamedRun[]; basis: ReferenceBasis }) {
  if (!reference.window_trade_days) return <Empty>{reasonText(reference.reason)}</Empty>;
  const traces: Trace[] = runs.map((run, i) => ({ id: run.range_run_id, name: run.name,
    points: reference.portfolios[run.range_run_id][basis].series, color: color(i) }));
  traces.push({ id: "HS300", name: "沪深300", points: reference.benchmark.series, color: "#475569", benchmark: true });
  const matrix = reference.correlations[basis];
  const names = new Map(runs.map(run => [run.range_run_id, run.name]));
  return <>
    <div className={styles.comparisonMeta}>
      <strong>参考组合净值（非实盘账单）</strong><span>{reference.start_date} 至 {reference.end_date} · {reference.window_trade_days} 个共同交易日</span>
      <span>初始净值 {reference.initial_nav.toFixed(1)} · 年化 {reference.annualization_sessions} 日</span>
      <span>{basis === "LIST_DRIVEN_REFERENCE_NAV" ? "名单驱动连续持仓" : "5 分仓固定 5TD"} · 次日可执行开盘参考价</span>
      <span>额外滑点 {reference.execution.slippage_bps} bps</span>
    </div>
    {reference.small_sample_warning && <div className={styles.notice}>当前窗口不超过 120 个交易日，年化及风险调整指标的统计方差较大。</div>}
    {reference.benchmark.status !== "READY" && <div className={styles.notice}>{reasonText(reference.benchmark.reason)}，基准相关指标暂不可评价。</div>}
    <div className={styles.chartGrid}>
      <section className={styles.chartPanel}><h3>累计参考净值</h3><Curve traces={traces} dates={reference.trading_dates} drawdown={false} /></section>
      <section className={styles.chartPanel}><h3>水下回撤</h3><Curve traces={traces} dates={reference.trading_dates} drawdown /></section>
      <div className={styles.chartWide}><div className={styles.chartLegend}>{traces.map(trace => <span key={trace.id}><i style={{ background: trace.color }} />{trace.name}{trace.benchmark ? "（虚线）" : ""}</span>)}</div></div>
    </div>
    <div className={styles.tableWrap}><table className={styles.comparisonTable} aria-label="参考组合风险收益指标"><thead>
      <tr><th rowSpan={2} scope="col">策略包</th>{columns.map(group => <th key={group.group} colSpan={group.metrics.length} scope="colgroup">{group.group}</th>)}</tr>
      <tr>{columns.flatMap(group => group.metrics.map(metric => <th key={metric.key} scope="col">{metric.label}</th>))}</tr>
    </thead><tbody>{runs.map(run => {
      const view = reference.portfolios[run.range_run_id][basis];
      return <tr key={run.range_run_id}><th scope="row">{run.name}{view.status !== "READY" && <small>{reasonText(view.reason)}</small>}
        {!!view.diagnostics.EXIT_DEFERRED && <small>卖出延迟 {view.diagnostics.EXIT_DEFERRED} 次</small>}</th>
        {columns.flatMap(group => group.metrics.map(metric => <td key={metric.key}>{metric.format(view.metrics[metric.key])}
          {metric.key === "monthly_win_rate" && view.metrics.monthly_win_count != null && <small>{view.metrics.monthly_win_count}/{view.metrics.month_count} 月</small>}</td>))}
      </tr>;
    })}</tbody></table></div>
    <p className={styles.explanation}>参考估值采用复权价格及原成本口径。名单驱动窗口首日由现金建立当前名单，HOLD 期间延续持仓，退出受阻则延迟卖出。5 分仓按前日净值每日最多投入 20%，到期收盘卖出，回款次日可用。现金比例为每日收盘现金 / 净值均值，持仓天数含窗口末仍持有仓位的已观察天数。超额按策略 / 基准相对净值计算，夏普按零无风险利率，周月统计包含窗口内的部分周月。</p>
    <section className={styles.chartWide}><h3>策略日收益率相关性（Pearson）</h3><div className={styles.tableWrap}><table className={styles.heatmap} aria-label="策略日收益率相关性矩阵"><thead><tr><th scope="col">策略</th>{matrix.run_ids.map(id => <th key={id} scope="col">{names.get(id) ?? id}</th>)}</tr></thead>
      <tbody>{matrix.run_ids.map((id, i) => <tr key={id}><th scope="row">{names.get(id) ?? id}</th>{matrix.run_ids.map((other, j) => {
        const v = matrix.values[i][j];
        return <td key={other} style={v == null ? undefined : { background: v >= 0 ? `rgba(37, 99, 235, ${Math.abs(v) * .24})` : `rgba(13, 148, 136, ${Math.abs(v) * .24})` }} title={v == null ? "净值不完整或日收益方差为零" : `${names.get(id)} / ${names.get(other)}：${v.toFixed(3)}`}>{v == null ? "—" : v.toFixed(3)}</td>;
      })}</tr>)}</tbody></table></div><p className={styles.footnote}>共同窗口逐日净值收益率相关性，常数序列或不完整序列不可计算。</p></section>
  </>;
}
