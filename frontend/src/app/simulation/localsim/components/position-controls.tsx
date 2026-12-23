"use client";

import { useState } from "react";
import type { SelectionControlsInput, SelectionControlsReadback, ManualBuyBlacklistEntry } from "@/lib/api/advisory";
import { selectionControlsDraft } from "@/components/trading-console/PaperIndustryBlacklistSelector";

export function positionControlsDraft(data: SelectionControlsReadback): SelectionControlsInput {
  return {
    ...selectionControlsDraft(data),
    ...(data.phase2_supported ? {
      manual_buy_blacklist: data.successor_manual_buy_blacklist ?? data.manual_buy_blacklist ?? [],
      st_force_exit: data.successor_st_force_exit ?? data.st_force_exit ?? false,
    } : {}),
  };
}

export function PositionControlsFields({ data, draft, onChange, effectiveDay }: {
  data?: SelectionControlsReadback;
  draft?: SelectionControlsInput;
  onChange: (value: SelectionControlsInput) => void;
  effectiveDay?: string;
}) {
  const [inspectionDay, setInspectionDay] = useState("");
  if (!data?.phase2_supported) return null;
  const value = draft ?? positionControlsDraft(data);
  const entries = value.manual_buy_blacklist ?? [];
  const statusDay = inspectionDay || effectiveDay || "";
  const intervalStatus = (row: ManualBuyBlacklistEntry) => {
    if (!row.effective_from || (row.effective_to && row.effective_to <= row.effective_from)) return "日期待校验";
    if (!statusDay) return "待选择核对交易日";
    if (statusDay < row.effective_from) return "尚未生效";
    if (row.effective_to && statusDay >= row.effective_to) return "已解除";
    return "禁买区间内";
  };
  const update = (index: number, patch: Partial<ManualBuyBlacklistEntry>) => {
    onChange({ ...value, manual_buy_blacklist: entries.map((row, i) => i === index ? { ...row, ...patch } : row) });
  };
  return <fieldset className="grid gap-2" data-testid="phase2-position-controls">
    <legend>个股禁买与持仓风险</legend>
    <p>个股禁买限制新建仓和加仓。已有仓位及策略卖出权限保留。</p>
    <p>当前冻结版本：{data.manual_buy_blacklist?.length ?? 0} 条禁买规则；已配置 ST 强退 {data.st_force_exit ? "开启" : "关闭"}。</p>
    <label>规则状态核对交易日<input type="date" value={statusDay}
      onChange={event => setInspectionDay(event.target.value)} /></label>
    {(data.manual_buy_blacklist ?? []).map(row => <p key={`${row.symbol}-${row.effective_from}`}>
      冻结规则 {row.symbol} · {intervalStatus(row)} · {row.reason}
    </p>)}
    <fieldset disabled={data.status === "ROLE_LOCKED"} className="grid gap-2">
    <legend>待保存配置</legend>
    {entries.map((row, index) => <fieldset key={index} className="grid gap-2">
      <legend>禁买规则 {index + 1} · {intervalStatus(row)}</legend>
      <label>证券 ID<input aria-label={`证券 ID ${index + 1}`} placeholder="000001.SZ" value={row.symbol}
        onChange={event => update(index, { symbol: event.target.value.toUpperCase() })} /></label>
      <label>生效起日<input type="date" value={row.effective_from}
        onChange={event => update(index, { effective_from: event.target.value })}/></label>
      <label>失效日（当天解除）<input type="date" value={row.effective_to ?? ""}
        onChange={event => update(index, { effective_to: event.target.value || null })}/></label>
      <label>禁买原因<input maxLength={500} value={row.reason}
        onChange={event => update(index, { reason: event.target.value })}/></label>
      <button type="button" onClick={() => onChange({
        ...value, manual_buy_blacklist: entries.filter((_, i) => i !== index),
      })}>移除规则 {index + 1}</button>
    </fieldset>)}
    <button type="button" onClick={() => onChange({
      ...value, manual_buy_blacklist: [...entries, {
        symbol: "", effective_from: effectiveDay ?? "", effective_to: null, reason: "",
      }],
    })}>添加个股禁买</button>
    <label><input type="checkbox" checked={Boolean(value.st_force_exit)}
      onChange={event => onChange({ ...value, st_force_exit: event.target.checked })}/> 已有持仓 ST 强退</label>
    </fieldset>
    <p>仅依据可知 ST 证据生成退出意图。成交、冻结与未成交余量由原执行链读回。</p>
    {Boolean(data.hmm.frozen_versions?.length) && <div className="grid gap-1">
      <p>历史 HMM 冻结引用已配置，逐日准入需核对资产及 PIT 证据。</p>
      {data.hmm.frozen_versions?.map(version => <p key={`${version.source}-${version.effective_from}-${version.asset_id}`}>
        {version.source === "DATASET_FILES" ? "历史文件" : "历史数据库"} · {version.snapshot_id} · {version.asset_id} · {version.effective_from} 至 {version.effective_to}
      </p>)}
    </div>}
  </fieldset>;
}
