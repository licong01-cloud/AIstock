"use client";

import { useEffect, useMemo, useState } from "react";
import NoticePanel from "./NoticePanel";
import { selectionCenterApi } from "@/lib/paper-v2/api";
import type { JsonObject } from "@/lib/paper-v2/types";
import { apiFetch } from "@/lib/api/selectionCenter";
import type { SelectionControlsInput, SelectionControlsReadback } from "@/lib/api/advisory";

export type Sw2Entry = {
  l1_code: string;
  l1_name: string;
  l2_code: string;
  l2_name: string;
};

type Sw1Group = {
  l1_code: string;
  l1_name: string;
  children: Array<{ l2_code: string; l2_name: string }>;
};

type Props = {
  selected: Sw2Entry[];
  onChange: (items: Sw2Entry[]) => void;
};

export default function PaperIndustryBlacklistSelector({ selected, onChange }: Props) {
  const [tree, setTree] = useState<Sw1Group[]>([]);
  const [expanded, setExpanded] = useState<Set<string>>(new Set());
  const [error, setError] = useState("");

  useEffect(() => {
    let alive = true;
    selectionCenterApi.industryTree()
      .then((rows) => {
        if (alive) setTree(rows as Sw1Group[]);
      })
      .catch((exc) => {
        if (alive) setError(exc instanceof Error ? exc.message : String(exc));
      });
    return () => { alive = false; };
  }, []);

  const selectedCodes = useMemo(() => new Set(selected.map((item) => item.l2_code)), [selected]);

  function add(group: Sw1Group, child: { l2_code: string; l2_name: string }) {
    if (selectedCodes.has(child.l2_code)) return;
    onChange([
      ...selected,
      {
        l1_code: group.l1_code,
        l1_name: group.l1_name,
        l2_code: child.l2_code,
        l2_name: child.l2_name,
      },
    ]);
  }

  function remove(l2Code: string) {
    onChange(selected.filter((item) => item.l2_code !== l2Code));
  }

  return (
    <div className="pv2-card" data-testid="paper-industry-blacklist-selector">
      <div className="pv2-row-actions" style={{ justifyContent: "space-between", marginBottom: 10 }}>
        <div>
          <strong>行业黑名单</strong>
          <div className="pv2-muted">Paper v2 策略包运行配置；只写入本次 Selection/Paper runtime profile，不读写 QE 全局黑名单。</div>
        </div>
        <span className="pv2-chip">{selected.length} 个行业已忽略</span>
      </div>
      {error ? <NoticePanel title="行业树加载失败" tone="warning">{error}</NoticePanel> : null}
      <div className="pv2-grid pv2-grid-2">
        <div className="pv2-card" style={{ maxHeight: 260, overflowY: "auto" }}>
          {tree.length === 0 && !error ? <span className="pv2-muted">加载申万行业树...</span> : null}
          {tree.map((group) => (
            <div key={group.l1_code}>
              <button
                className="pv2-link-button"
                data-testid={`paper-industry-group-${group.l1_code}`}
                type="button"
                onClick={() => setExpanded((current) => {
                  const next = new Set(current);
                  next.has(group.l1_code) ? next.delete(group.l1_code) : next.add(group.l1_code);
                  return next;
                })}
              >
                {expanded.has(group.l1_code) ? "▼" : "▶"} {group.l1_name}
              </button>
              {expanded.has(group.l1_code) ? group.children.map((child) => (
                <div key={child.l2_code} className="pv2-row-actions" data-testid={`paper-industry-child-${child.l2_code}`} style={{ justifyContent: "space-between", padding: "4px 0 4px 18px" }}>
                  <span>{child.l2_name}</span>
                  <button className="pv2-button-ghost" data-testid={`paper-industry-add-${child.l2_code}`} type="button" disabled={selectedCodes.has(child.l2_code)} onClick={() => add(group, child)}>
                    {selectedCodes.has(child.l2_code) ? "已选择" : "忽略"}
                  </button>
                </div>
              )) : null}
            </div>
          ))}
        </div>
        <div className="pv2-card" style={{ maxHeight: 260, overflowY: "auto" }}>
          {selected.length === 0 ? <span className="pv2-muted">未选择忽略行业。</span> : null}
          {selected.map((item) => (
            <div key={item.l2_code} className="pv2-row-actions" data-testid={`paper-industry-selected-${item.l2_code}`} style={{ justifyContent: "space-between", marginBottom: 8 }}>
              <span><strong>{item.l2_name}</strong><br /><span className="pv2-muted">{item.l1_name} / {item.l2_code}</span></span>
              <button className="pv2-button-ghost" data-testid={`paper-industry-remove-${item.l2_code}`} type="button" onClick={() => remove(item.l2_code)}>移除</button>
            </div>
          ))}
        </div>
      </div>
    </div>
  );
}

export function useSelectionControls(path: string, revision: string | number) {
  const [result, setResult] = useState<{ path: string; revision: string | number; value?: SelectionControlsReadback; error?: string }>();
  useEffect(() => {
    if (!path) return;
    const controller = new AbortController();
    void apiFetch<SelectionControlsReadback>(path, { signal: controller.signal, cache: "no-store" })
      .then(value => {
        if (!value?.hmm?.admission || !Array.isArray(value.industry_blacklist)) throw new Error("选股配置回执不完整");
        if (!controller.signal.aborted) setResult({ path, revision, value });
      })
      .catch(error => {
        if (!controller.signal.aborted) setResult({ path, revision, error: String(error.message || error) });
      });
    return () => controller.abort();
  }, [path, revision]);
  return result?.path === path && result.revision === revision ? result : undefined;
}

export function selectionControlsDraft(value: SelectionControlsReadback): SelectionControlsInput {
  return {
    industry_blacklist: value.successor_industry_blacklist ?? value.industry_blacklist,
    st_block_buy: value.st_enabled,
  };
}

const admissionReasons: Record<string, string> = {
  HMM_DAILY_ADMISSION_NOT_AVAILABLE: "日常路径尚无逐日启用准入",
  HMM_EXACT_SNAPSHOT_OR_PRESET_REQUIRED: "缺少精确快照或 preset",
  FROZEN_DATASET_HMM_INPUT_UNCOVERED: "历史文件适配器未就绪",
  ADVISORY_HR_HMM_FROZEN_EVIDENCE_UNAVAILABLE: "缺少逐日冻结 HMM 凭证",
  SELECTION_ACCOUNT_ROLE_CONTRACT: "受角色合同控制",
};

type Sw2Suggestion = { sw2_code: string; status: string; is_active: boolean; effective_from: string | null; effective_to: string | null };

export function SelectionControlsFields({ data, draft, onChange, error, effectiveDay }: {
  data?: SelectionControlsReadback;
  draft?: SelectionControlsInput;
  onChange: (draft: SelectionControlsInput) => void;
  error?: string;
  effectiveDay?: string;
}) {
  const [mode, setMode] = useState<"off" | "default" | "custom">();
  const [tree, setTree] = useState<Sw1Group[]>([]);
  const [directoryError, setDirectoryError] = useState("");
  const [suggestionsLoading, setSuggestionsLoading] = useState(false);
  const locked = data?.status === "ROLE_LOCKED";
  const value = data && (draft ?? selectionControlsDraft(data));
  const selectedMode = mode ?? (value?.industry_blacklist.length ? "custom" : "off");
  useEffect(() => {
    if (locked || selectedMode !== "custom") return;
    let active = true;
    void selectionCenterApi.industryTree().then(rows => {
      if (active) {
        setTree(rows as Sw1Group[]);
        setDirectoryError("");
      }
    }).catch(error => { if (active) setDirectoryError(String(error.message || error)); });
    return () => { active = false; };
  }, [locked, selectedMode]);

  async function selectMode(next: "off" | "default" | "custom") {
    if (!value) return;
    setDirectoryError("");
    if (next === "off") onChange({ ...value, industry_blacklist: [] });
    if (next !== "default") {
      setMode(next);
      return;
    }
    setSuggestionsLoading(true);
    try {
      const response = await apiFetch<{ items: Sw2Suggestion[] }>("/quantevolver/stock-pool/blacklist");
      const day = effectiveDay || new Intl.DateTimeFormat("sv-SE", { timeZone: "Asia/Shanghai" }).format(new Date());
      const codes = response.items.filter(row => row.is_active && row.status === "blocked"
        && (!row.effective_from || row.effective_from <= day) && (!row.effective_to || day <= row.effective_to))
        .map(row => row.sw2_code);
      onChange({ ...value, industry_blacklist: [...new Set(codes)].sort() });
      setMode(next);
    } catch (error) {
      setDirectoryError(error instanceof Error ? error.message : String(error));
    } finally {
      setSuggestionsLoading(false);
    }
  }

  if (error) return <p role="alert">选股配置读取失败：{error}</p>;
  if (!data || !value) return <p role="status">读取选股配置与准入…</p>;
  const configured = data.hmm.successor_enabled ?? data.hmm.enabled;
  return (
    <fieldset className="grid gap-2" data-testid="selection-runtime-controls">
      <legend>选股规则</legend>
      {locked && <p>受角色合同控制</p>}
      <p>当前行业名单 {data.industry_blacklist.join("、") || "关闭"}。附加 ST {data.st_enabled ? "开启" : "关闭"}。</p>
      <fieldset disabled={locked || suggestionsLoading} className="grid gap-2">
        <legend>SW2 行业黑名单</legend>
        <label>名单模式 <select value={selectedMode} onChange={event => void selectMode(event.target.value as "off" | "default" | "custom")}>
          <option value="off">关闭</option><option value="default">应用默认建议</option><option value="custom">自定义 SW2 多选</option>
        </select></label>
        {selectedMode === "custom" && <>
          <label>申万二级行业
            <select multiple size={6} aria-label="申万二级行业" value={value.industry_blacklist} onChange={event => onChange({
              ...value, industry_blacklist: Array.from(event.currentTarget.selectedOptions, option => option.value),
            })}>
              {value.industry_blacklist.filter(code => !tree.some(group => group.children.some(child => child.l2_code === code)))
                .map(code => <option key={code} value={code}>{code}</option>)}
              {tree.map(group => <optgroup key={group.l1_code} label={group.l1_name}>
                {group.children.map(child => <option key={child.l2_code} value={child.l2_code}>{child.l2_name} · {child.l2_code}</option>)}
              </optgroup>)}
            </select>
          </label>
        </>}
        {value.industry_blacklist.length > 0 && <p>新版本名单 {value.industry_blacklist.join("、")}</p>}
        <p>名单作用于运行期，策略包训练时已裁剪的样本无法补回。</p>
        <label><input type="checkbox" checked={value.st_block_buy} onChange={event => onChange({ ...value, st_block_buy: event.target.checked })} /> 附加 ST 禁买</label>
        <p>全局 canonical PIT 资格始终生效。附加开关控制本版本的禁买规则。</p>
      </fieldset>
      {suggestionsLoading && <p role="status">读取默认建议…</p>}
      {directoryError && <p role="alert">行业目录或建议读取失败：{directoryError}</p>}
      <div>
        <strong>SW2 行业 HMM 重评分</strong>
        <p>当前版本 {data.hmm.enabled ? "已配置开启" : "关闭"} · 快照 {data.hmm.snapshot_id || "—"} · preset {data.hmm.preset || "—"}</p>
        <dl>{Object.entries(data.hmm.admission).map(([source, admission]) => (
          <div key={source}><dt>{source === "DB_HISTORICAL" ? "日常数据库" : "历史冻结文件"} · {admission.status}</dt>
          <dd>{admissionReasons[admission.reason_code] || admission.reason_code}</dd></div>
        ))}</dl>
        {configured && !data.hmm.enabled && <p>旧绑定别名配置了 HMM · 快照 {data.hmm.successor_snapshot_id || "—"} · preset {data.hmm.successor_preset || "—"}</p>}
        {configured && !locked && <label><input type="checkbox" checked={Boolean(value.disable_hmm)} onChange={event => onChange({
          ...value, disable_hmm: event.target.checked,
        })} /> 在后继版本关闭 HMM</label>}
      </div>
    </fieldset>
  );
}

export function selectedIndustryCodes(items: Sw2Entry[]): string[] {
  return items.map((item) => item.l2_code).filter(Boolean);
}

export function selectedIndustryTrace(items: Sw2Entry[]): JsonObject[] {
  return items.map((item) => ({ ...item }));
}
