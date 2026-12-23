"use client";
import { useMemo, useState } from "react";
import { path, type ReferenceBasis, type ReferenceComparison, type ReferenceWindow } from "@/lib/api/advisoryWorkbench";
import { Empty, ErrorNotice, useRead } from "./shared";
import RangePortfolioComparison from "./RangePortfolioComparison";
import styles from "./workbench.module.css";

type Run = {
  range_run_id: string; batch_id: string; package_id: string; name: string; status: string;
  group_id: string | null; dataset_sha256: string | null; start_trade_date: string; end_trade_date: string;
  completed_day_count: number; trade_date_count: number; has_archived_summary: boolean;
};
type Metrics = {
  net: { sample_count: number; avg_return_bps: number | null };
  excess: { avg_return_bps: number | null }; status_counts: Record<string, number>;
};
type Report = {
  items: (Run & { own: Metrics; common: Metrics })[]; common_days: number; cutoff: string;
  cost: { buy_cost_bps: number; sell_cost_bps: number };
  reference_portfolio?: ReferenceComparison;
};

const pct = (bps: number | null) => bps == null ? "未知" : (bps / 100).toFixed(2) + "%";

export default function RangeComparison({ refresh }: { refresh: number }) {
  const [retry, setRetry] = useState(0);
  const options = useRead<Run[]>(path("/comparison/historical-ranges"), refresh + retry);
  const groups = useMemo(() => {
    const byId = new Map<string, Run[]>();
    for (const run of options?.data ?? []) {
      if (run.group_id) byId.set(run.group_id, [...(byId.get(run.group_id) ?? []), run]);
    }
    return Array.from(byId).sort(([, a], [, b]) => b[0].end_trade_date.localeCompare(a[0].end_trade_date)
      || new Set(b.map(r => r.package_id)).size - new Set(a.map(r => r.package_id)).size);
  }, [options?.data]);
  const [chosen, setChosen] = useState(""), [excluded, setExcluded] = useState<string[]>([]);
  const [window, setWindow] = useState<ReferenceWindow>("ALL");
  const [basis, setBasis] = useState<ReferenceBasis>("LIST_DRIVEN_REFERENCE_NAV");
  const selected = groups.find(([id]) => id === chosen) ?? groups[0];
  const runs = selected?.[1] ?? [];
  const included = runs.filter(r => !excluded.includes(r.range_run_id));
  const duplicate = new Set(included.map(r => r.package_id)).size !== included.length;
  const query = included.length && !duplicate ? path("/comparison/historical-ranges/returns",
    { run_ids: included.map(r => r.range_run_id).join(","), window_days: window }) : null;
  const report = useRead<Report>(query, refresh + retry);
  const data = report?.data;
  return <section className={styles.panel} aria-label="独立回放收益对比">
    <header className={styles.panelHeader}><h2>独立回放收益对比</h2><button onClick={() => setRetry(v => v + 1)}>重新读取</button></header>
    <ErrorNotice error={options?.error ?? report?.error ?? null} stale={!!(options.error && options.data || report.error && report.data)} />
    {options.loading && !options.data && <Empty>正在读取回放批次…</Empty>}
    {options?.data && !groups.length && <Empty>没有同时具备数据版本、交易日历和名单规则的回放。</Empty>}
    {!!selected && <>
      <div className={styles.comparisonFilters}>
        <div className={styles.periodButtons} aria-label="共同交易日窗口">{([['60', '近 60 交易日'], ['120', '近 120 交易日'], ['ALL', '全区间']] as const).map(([value, label]) =>
          <button key={value} className={window === value ? styles.selected : ""} aria-pressed={window === value} onClick={() => setWindow(value)}>{label}</button>)}</div>
        <div className={styles.filters} aria-label="参考组合口径">{([['LIST_DRIVEN_REFERENCE_NAV', '名单驱动连续持仓'], ['FINITE_CAPITAL_5_TRANCHES_REFERENCE_NOT_ACCOUNT', '5 分仓固定 5TD']] as const).map(([value, label]) =>
          <button key={value} className={basis === value ? styles.selected : ""} aria-pressed={basis === value} onClick={() => setBasis(value)}>{label}</button>)}</div>
      </div>
      <label>回放区间与数据版本 <select value={selected[0]} onChange={e => { setChosen(e.target.value); setExcluded([]); }}>
        {groups.map(([id, group]) => <option key={id} value={id}>{group[0].start_trade_date} 至 {group[0].end_trade_date} · {group[0].dataset_sha256?.slice(0, 12)} · {new Set(group.map(r => r.package_id)).size} 包 · {id.slice(0, 8)}</option>)}
      </select></label>
      <details><summary>选择回放运行及查看批次</summary>{runs.map(r => <label key={r.range_run_id} style={{ display: "block" }}>
        <input type="checkbox" checked={!excluded.includes(r.range_run_id)} onChange={e => setExcluded(prev =>
          e.target.checked ? prev.filter(id => id !== r.range_run_id) : [...prev, r.range_run_id])} />
        {r.name} · {r.batch_id} · {r.range_run_id}
      </label>)}</details>
      {duplicate && <Empty>同一策略包有多次回放，请为每包选择一次。</Empty>}
      {!included.length && <Empty>请选择要比较的回放运行。</Empty>}
      {query && report.loading && !report.data && <Empty>正在核对冻结名单并读取行情…</Empty>}
    </>}
    {data && <>
      {data.reference_portfolio ? <RangePortfolioComparison reference={data.reference_portfolio} runs={data.items} basis={basis} /> : <Empty>当前接口尚未提供参考组合净值，请待功能上线后查看。</Empty>}
      <h3 className={styles.subheading}>固定 5TD 名单切片统计</h3>
      <p>行情截止 {data.cutoff} · 买入 {data.cost.buy_cost_bps} bps / 卖出 {data.cost.sell_cost_bps} bps · 共同可评价 {data.common_days} 日</p>
      <div className={styles.tableWrap}><table className={styles.comparisonTable}><thead><tr>
        {["策略包", "名单进度", "各自可评价日", "各自5日平均净收益", "共同日平均净收益", "共同日平均超额", "原生归档汇总"].map(h => <th key={h} scope="col">{h}</th>)}
      </tr></thead><tbody>{data.items.map(r => <tr key={r.range_run_id}>
        <th scope="row">{r.name}</th><td>{r.completed_day_count}/{r.trade_date_count} · {r.status}</td>
        <td title={Object.entries(r.own.status_counts).map(([k, v]) => k + " " + v).join("，")}>{r.own.net.sample_count}</td>
        <td>{pct(r.own.net.avg_return_bps)}</td><td>{pct(r.common.net.avg_return_bps)}</td><td>{pct(r.common.excess.avg_return_bps)}</td>
        <td>{r.has_archived_summary ? "已归档" : "无记录"}</td>
      </tr>)}</tbody></table></div>
      <p className={styles.footnote}>按冻结名单原始在荐席位，用当前行情从决策后首个交易日开盘评价至第 5 个交易日收盘，基准为同期沪深300。共同日要求所选各包均有完整收益和基准。各自均值仅覆盖表中可评价日，重叠窗口不能连乘为年度收益。</p>
    </>}
  </section>;
}
