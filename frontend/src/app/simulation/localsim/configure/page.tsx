"use client";

import Link from "next/link";
import { useEffect, useRef, useState } from "react";
import { localSimApi, readLocalSimAccounts, readLocalSimReplays } from "@/lib/simulation/localsim/api";
import {
  configRequest, createSuccessorRelease, packageLabel, profileLabel, successorBase, useControlCatalog,
} from "@/lib/simulation/localsim/control-catalog";
import {
  SelectionControlsFields, useSelectionControls,
} from "@/components/trading-console/PaperIndustryBlacklistSelector";
import { SELECTION_CONTROLS_VERSION, type SelectionControlsInput } from "@/lib/api/advisory";
import type { LocalSimAccount, LocalSimBinding } from "@/lib/simulation/localsim/types";
import { onlyInFlightBlocker } from "@/lib/simulation/localsim/presentation";
import { human, READ_ERROR, safeDate } from "@/lib/simulation/localsim/workbench";
import { useLocalSimReadback } from "@/lib/simulation/localsim/use-readback";
import { LocalSimReadbackStatus } from "../components/readback-status";
import styles from "../localsim.module.css";
import { PositionControlsFields, positionControlsDraft } from "../components/position-controls";

export default function ConfigurePage(){
  const catalog=useControlCatalog(),readiness=useLocalSimReadback(localSimApi.readiness),scheduler=useLocalSimReadback(localSimApi.schedulerVerification),replays=useLocalSimReadback(readLocalSimReplays);
  const [profileId,setProfileId]=useState(""),[versionId,setVersionId]=useState("");
  const [profileName,setProfileName]=useState("日常模拟配置"),[accountName,setAccountName]=useState("日常模拟账户"),[capital,setCapital]=useState("5000000");
  const [effective,setEffective]=useState(""),[config,setConfig]=useState(configRequest()),[topK,setTopK]=useState(20),[weight,setWeight]=useState("0.1");
  const [selectionDraft, setSelectionDraft] = useState<{ scope: string; value: SelectionControlsInput }>();
  const [accounts, setAccounts] = useState<LocalSimAccount[]>([]);
  const [overviewAccounts, setOverviewAccounts] = useState<LocalSimAccount[]>([]);
  const [overviewAccountsLoaded, setOverviewAccountsLoaded] = useState(false);
  const [overviewAccountsError, setOverviewAccountsError] = useState(false);
  const [overviewAccountsRevision, setOverviewAccountsRevision] = useState(0);
  const lastMissingSignature = useRef("");
  const [accountId, setAccountId] = useState("");
  const [base, setBase] = useState<LocalSimBinding>();
  const [successorDate, setSuccessorDate] = useState("");
  const [accountError, setAccountError] = useState("");
  const [accountRevision, setAccountRevision] = useState(0);
  const controlScope = `${catalog.packageId}:${versionId}`;
  const hasSelectionControls = readiness.data?.selection_controls_version === SELECTION_CONTROLS_VERSION;
  const controls = useSelectionControls(hasSelectionControls && catalog.packageId
    ? `/simulation-runtime/localsim/selection-controls?${new URLSearchParams(
      versionId ? { package_id: catalog.packageId, profile_version_id: versionId } : { package_id: catalog.packageId },
    )}`
    : "", 0);
  const selection = controls?.value;
  const selectionEdit = selectionDraft?.scope === controlScope ? selectionDraft.value : undefined;
  const savedVersion = catalog.versions.find(version => version.profile_version_id === versionId
    && version.validation_status === "VALIDATED");
  const [error,setError]=useState(""),[notice,setNotice]=useState(""),[busy,setBusy]=useState(false);
  useEffect(()=>{let valid=true;localSimApi.tradingCalendarStatus().then(c=>{
    const parts=Object.fromEntries(new Intl.DateTimeFormat("en-CA",{timeZone:"Asia/Shanghai",hour:"2-digit",minute:"2-digit",hourCycle:"h23"}).formatToParts(new Date()).map(p=>[p.type,p.value]));
    if (valid) {
      setEffective(c.is_trading_day&&Number(parts.hour)*60+Number(parts.minute)<550?c.as_of_date:c.next_trading_day||"");
      setSuccessorDate(c.next_trading_day || "");
    }
  }).catch(()=>{if(valid)setError(READ_ERROR);});return()=>{valid=false;};},[]);
  useEffect(()=>{setProfileId(catalog.profiles[0]?.profile_id||"");},[catalog.profiles]);
  useEffect(()=>{setVersionId(catalog.versions.find(v=>v.profile_id===profileId)?.profile_version_id||"");},[catalog.versions,profileId]);
  useEffect(()=>{const c=configRequest(catalog.versions.find(v=>v.profile_version_id===versionId));setConfig(c);let preferred:number|undefined;try{const v=JSON.parse(sessionStorage.getItem("localsim-configure-selection")||"null");if(v?.packageId===catalog.packageId&&Number.isInteger(v.topK)&&v.topK>0&&v.topK<=10000)preferred=v.topK;}catch{}setTopK(preferred||c.daily_strategy.top_k);setWeight(String(c.risk_policy.max_position_weight??""));},[versionId,catalog.versions,catalog.packageId]);
  useEffect(() => {
    const controller = new AbortController();
    setAccounts([]);
    setAccountId("");
    setAccountError("");
    if (hasSelectionControls && catalog.packageId) {
      void localSimApi.listAccounts({ packageId: catalog.packageId, limit: 200, signal: controller.signal })
        .then(page => {
          if (page.next_cursor) throw new Error("当前策略的账户列表未完整读取");
          if (!controller.signal.aborted) setAccounts(page.items.filter(account => ["ACTIVE", "PAUSED"].includes(account.status)));
        }).catch(error => {
          if (!controller.signal.aborted) setAccountError(String(error.message || error));
        });
    }
    return () => controller.abort();
  }, [catalog.packageId, accountRevision, hasSelectionControls]);
  useEffect(() => {
    const controller = new AbortController();
    void readLocalSimAccounts(controller.signal)
      .then((items) => {
        if (!controller.signal.aborted) {
          setOverviewAccounts(items);
          setOverviewAccountsLoaded(true);
          setOverviewAccountsError(false);
        }
      })
      .catch(() => {
        if (!controller.signal.aborted) {
          setOverviewAccountsLoaded(true);
          setOverviewAccountsError(true);
        }
      });
    return () => controller.abort();
  }, [accountRevision, overviewAccountsRevision]);
  useEffect(() => {
    if (!overviewAccountsLoaded || !replays.data?.items.length || overviewAccountsError) return;
    const known = new Set(overviewAccounts.map((item) => item.account_id));
    const missing = Array.from(new Set(
      replays.data.items.map((item) => item.simulation_account_id).filter((id) => !known.has(id)),
    )).sort();
    const signature = missing.join(",");
    if (signature && signature !== lastMissingSignature.current) {
      lastMissingSignature.current = signature;
      setOverviewAccountsRevision((value) => value + 1);
    }
  }, [replays.data, overviewAccounts, overviewAccountsLoaded, overviewAccountsError]);
  useEffect(() => {
    let active = true;
    setBase(undefined);
    if (accountId) {
      setAccountError("");
      void successorBase(accountId).then(binding => {
        if (active) setBase(binding);
      }).catch(error => { if (active) setAccountError(String(error.message || error)); });
    }
    return () => { active = false; };
  }, [accountId]);
  const unknownFeeKeys = Object.keys(config.fee_policy).filter(key => !["open_cost", "close_cost", "min_cost"].includes(key));
  const ready=readiness.data&&(readiness.data.ready||onlyInFlightBlocker(readiness.data))
    &&!readiness.stale&&!readiness.error&&!catalog.loading&&!catalog.error;
  async function perform(action:()=>Promise<void>){
    setBusy(true);setError("");setNotice("");
    try { await action(); }
    catch (error) { setError(error instanceof Error ? error.message : String(error)); }
    finally { setBusy(false); }
  }
  return <main className={styles.shell}>
    <header className={styles.header}><div><h1>模拟账户创建与配置</h1><p>选择业务规则；原生服务验证冻结身份、不可变版本及生效日期。</p></div><nav className={styles.nav}><Link href="/simulation/localsim/workbench">交易工作台</Link><Link href="/simulation/localsim/replays">历史回放</Link></nav></header>
    {(error||catalog.error)&&<p role="alert" className={styles.error}>{error||catalog.error}</p>}{catalog.error&&<button className={styles.button} onClick={catalog.reload}>重新读取配置目录</button>}{notice&&<p role="status" className={styles.ready}>{notice}</p>}
    <LocalSimReadbackStatus
      readiness={readiness}
      scheduler={scheduler}
      replays={replays}
      accounts={overviewAccounts}
      accountsError={overviewAccountsError}
      onRefresh={()=>{
        lastMissingSignature.current = "";
        setOverviewAccountsRevision((value) => value + 1);
        void Promise.all([readiness.refresh(),scheduler.refresh(),replays.refresh()]);
      }}
    />
    <div className={styles.grid}><section className={`${styles.card} ${styles.half}`}><h2>选择策略与配置档案</h2><div className={styles.form}>
      <label className={`${styles.field} ${styles.wide}`}>策略<select value={catalog.packageId} onChange={e=>catalog.setPackageId(e.target.value)}><option value="">请选择策略</option>{catalog.packages.map((p,i)=><option key={p.package_id} value={p.package_id}>{packageLabel(p,i)}</option>)}</select></label>
      <label className={styles.field}>配置档案<select value={profileId} onChange={e=>setProfileId(e.target.value)}><option value="">请选择配置档案</option>{catalog.profiles.map((p,i)=><option key={p.profile_id} value={p.profile_id}>{profileLabel(p,i)}</option>)}</select></label>
      <label className={styles.field}>新档案名称<input value={profileName} onChange={e=>setProfileName(e.target.value)} maxLength={100}/></label>
    </div><div className={styles.actions}><button className={styles.button} disabled={!ready||busy||!catalog.packageId||human(profileName,"")!==profileName.trim()} onClick={()=>void perform(async()=>{await localSimApi.createProfile(catalog.packageId,profileName.trim());catalog.reload();setNotice("配置档案已创建，请选择档案并追加经过验证的规则版本。");})}>创建配置档案</button></div></section>
    <section className={`${styles.card} ${styles.half}`}><h2>追加经过验证的规则版本</h2><p className={styles.muted}>基于选定版本保留冻结策略、行业筛选和其他原生规则；更改业务字段后创建新版本。</p><div className={styles.form}>
      <label className={`${styles.field} ${styles.wide}`}>规则来源<select value={versionId} onChange={e=>setVersionId(e.target.value)}><option value="">标准逐日选股规则</option>{catalog.versions.filter(v=>v.profile_id===profileId).map(v=><option key={v.profile_version_id} value={v.profile_version_id}>{v.label}</option>)}</select></label>
      <label className={styles.field}>目标持仓股票数<input type="number" min={1} max={10000} value={topK} onChange={e=>setTopK(Number(e.target.value))}/></label>
      <label className={styles.field}>单只股票权重上限（比例）<input type="number" min={0} max={1} step="0.01" value={weight} onChange={e=>setWeight(e.target.value)}/></label>
      {([
        ["open_cost", "买入费率（比例）"], ["close_cost", "卖出费率（比例）"], ["min_cost", "最低费用（元）"],
      ] as const).map(([key, label]) => <label className={styles.field} key={key}>{label}
        <input type="number" min={0} step="any" placeholder="执行引擎默认值"
          value={String(config.fee_policy[key] ?? "")}
          onChange={event => {
            const input = event.target.value;
            setConfig(current => {
              const fee_policy = { ...current.fee_policy };
              if (input) fee_policy[key] = Number(input);
              else delete fee_policy[key];
              return { ...current, fee_policy };
            });
          }} />
      </label>)}
    </div>
    {hasSelectionControls && catalog.packageId && <SelectionControlsFields
      key={controlScope} data={selection} error={controls?.error}
      draft={selectionEdit ?? (selection ? positionControlsDraft(selection) : undefined)} effectiveDay={successorDate}
      onChange={value => setSelectionDraft({ scope: controlScope, value })}
    />}
    <PositionControlsFields data={selection} draft={selectionEdit} effectiveDay={successorDate}
      onChange={value => setSelectionDraft({ scope: controlScope, value })} />
    {selection?.profile_sha256 && <p className={styles.muted}>规则版本 {versionId} · {selection.profile_sha256}</p>}
    {unknownFeeKeys.length > 0 && <p role="alert">
      旧规则费用包含执行引擎无法识别的字段 {unknownFeeKeys.join("、")}。
      <button type="button" className={styles.button} onClick={() => setConfig(current => ({
        ...current,
        fee_policy: Object.fromEntries(Object.entries(current.fee_policy).filter(([key]) => !unknownFeeKeys.includes(key))),
      }))}>移除新版本的旧费用字段</button>
    </p>}
    <p className={styles.muted}>留空使用执行引擎默认费率，成交费用以实际账本为准。</p>
    <button className={styles.button} disabled={!ready || busy || !profileId || (hasSelectionControls && !selection)
      || !Number.isInteger(topK) || topK < 1 || topK > 10000
      || (weight !== "" && (!Number.isFinite(Number(weight)) || Number(weight) < 0 || Number(weight) > 1))
      || unknownFeeKeys.length > 0 || Object.values(config.fee_policy).some(value => !Number.isFinite(Number(value)) || Number(value) < 0)
      || (selection?.hmm.enabled && !selectionEdit?.disable_hmm)}
      onClick={() => void perform(async () => {
        const profile = catalog.profiles.find(item => item.profile_id === profileId);
        if (!profile || (hasSelectionControls && !selection)) throw new Error("规则档案或选股配置尚未读回");
        const riskPolicy = { ...config.risk_policy };
        if (weight !== "") riskPolicy.max_position_weight = Number(weight);
        else delete riskPolicy.max_position_weight;
        const created = await localSimApi.createProfileVersion(profileId, profile.version, {
          ...config,
          selection_controls: !selection || selection.status === "ROLE_LOCKED" ? undefined
            : selectionEdit ?? positionControlsDraft(selection),
          daily_strategy: { ...config.daily_strategy, top_k: topK },
          risk_policy: riskPolicy,
        });
        if (!created.version?.profile_version_id) throw new Error("配置保存回执缺少规则版本，请刷新核对");
        catalog.reload();
        setNotice(`规则版本 ${created.version.profile_version_id} 已保存。选择该版本后可为账户发布后继 release。`);
      })}>验证并创建版本</button></section>
    <section className={styles.card}><h2>创建日常模拟账户</h2><div className={styles.form}>
      <label className={styles.field}>账户名称<input value={accountName} onChange={e=>setAccountName(e.target.value)} maxLength={100}/></label><label className={styles.field}>初始资金（元）<input type="number" min="1" step="0.01" value={capital} onChange={e=>setCapital(e.target.value)}/></label>
      <label className={styles.field}>生效交易日<input value={safeDate(effective)} readOnly/></label><label className={styles.field}>绑定规则版本<select value={versionId} onChange={e=>setVersionId(e.target.value)}><option value="">请选择已验证规则</option>{catalog.versions.filter(v=>v.profile_id===profileId&&v.validation_status==="VALIDATED").map(v=><option key={v.profile_version_id} value={v.profile_version_id}>{v.label}</option>)}</select></label>
    </div><p className={styles.muted}>执行规则由模拟盘统一绑定为 TWAP。</p><div className={styles.actions}><button className={styles.button} disabled={!ready||busy||!savedVersion||(hasSelectionControls&&(!selection||selection.hmm.enabled))||!effective||Number(capital)<=0||human(accountName,"")!==accountName.trim()} onClick={()=>void perform(async()=>{await localSimApi.createAccount({account_name:accountName.trim(),package_id:catalog.packageId,initial_capital:capital,runtime_profile_version_id:versionId,effective_from:effective});await readiness.refresh();setAccountRevision(value => value + 1);setNotice("模拟账户已创建。");})}>创建模拟账户</button><Link href="/simulation/localsim/workbench">查看账户与资产</Link></div></section>
    {hasSelectionControls && <section className={styles.card}>
      <h2>发布账户后继 release</h2>
      <div className={styles.form}>
        <label className={styles.field}>账户<select value={accountId} onChange={event => { setBase(undefined); setAccountId(event.target.value); }}>
          <option value="">请选择账户</option>
          {accounts.map(account => <option key={account.account_id} value={account.account_id}>{account.account_name}</option>)}
        </select></label>
        <label className={styles.field}>后继生效交易日<input type="date" value={successorDate} onChange={event => setSuccessorDate(event.target.value)} /></label>
      </div>
      {accountError && <p role="alert">{accountError}</p>}
      {base && <p>承接 release {base.release_id} · 计划于 {safeDate(successorDate)} 应用规则 {savedVersion?.profile_version_id || "未选择"}</p>}
      {selection?.hmm.enabled && <p role="status">当前规则配置启用了 HMM。请保存关闭 HMM 的新规则版本后再发布。</p>}
      <button className={styles.button} disabled={!ready || busy || !base || !accountId || !savedVersion || !selection || selection.hmm.enabled || !successorDate}
        onClick={() => void perform(async () => {
          if (!base || !savedVersion) throw new Error("缺少承接绑定或已验证规则版本");
          const result = await createSuccessorRelease(accountId, base, savedVersion.profile_version_id, successorDate);
          if (!result.release?.release_id || !result.binding?.effective_from) throw new Error("后继 release 回执不完整，请刷新核对");
          setBase(result.binding);
          setNotice(`账户后继 release ${result.release.release_id} 已登记，生效交易日 ${result.binding.effective_from}。`);
        })}>发布后继 release</button>
    </section>}</div>
  </main>;
}
