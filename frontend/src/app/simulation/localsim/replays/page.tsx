"use client";
import Link from "next/link";
import { useRouter } from "next/navigation";
import { useEffect, useRef, useState } from "react";
import { LocalSimApiError, localSimApi, readLocalSimAccounts, readLocalSimReplays } from "@/lib/simulation/localsim/api";
import type { LocalSimAccount } from "@/lib/simulation/localsim/types";
import { packageLabel, useControlCatalog } from "@/lib/simulation/localsim/control-catalog";
import { onlyInFlightBlocker } from "@/lib/simulation/localsim/presentation";
import { human, amount, chinaTime, READ_ERROR, rememberAccount, rememberReplay, safeDate } from "@/lib/simulation/localsim/workbench";
import { useLocalSimReadback } from "@/lib/simulation/localsim/use-readback";
import { LocalSimReadbackStatus } from "../components/readback-status";
import { LocalSimReplayStatus } from "../components/replay-status";
import styles from "../localsim.module.css";

const dateIso=(d:Date)=>d.toLocaleDateString("en-CA",{timeZone:"Asia/Shanghai"});
export default function ReplaysPage(){
  const router=useRouter(),catalog=useControlCatalog({loadConfiguration:false}),readiness=useLocalSimReadback(localSimApi.readiness),scheduler=useLocalSimReadback(localSimApi.schedulerVerification),replays=useLocalSimReadback(readLocalSimReplays);
  const [accounts,setAccounts]=useState<LocalSimAccount[]>([]),[accountsLoaded,setAccountsLoaded]=useState(false),[accountsError,setAccountsError]=useState(false),[accountsRevision,setAccountsRevision]=useState(0),[preparedId,setPreparedId]=useState("");
  const lastMissingAccountSignature=useRef("");
  const [name,setName]=useState("历史回放模拟账户"),[capital,setCapital]=useState("5000000"),[start,setStart]=useState(""),[end,setEnd]=useState("");
  const [error,setError]=useState(""),[notice,setNotice]=useState(""),[busy,setBusy]=useState(false);
  useEffect(()=>{let valid=true;const controller=new AbortController();
    void readLocalSimAccounts(controller.signal).then(a=>{
      if(valid){
        setAccountsLoaded(true);
        setAccountsError(false);
        setAccounts(current=>[...a,...current.filter(row=>!a.some(item=>item.account_id===row.account_id))]);
      }
    }).catch(()=>{if(valid){setAccountsLoaded(true);setAccountsError(true);}});
    return()=>{valid=false;controller.abort();};},[accountsRevision]);
  useEffect(()=>{
    if(!accountsLoaded||!replays.data?.items.length||accountsError)return;
    const known=new Set(accounts.map(item=>item.account_id));
    const missing=Array.from(new Set(replays.data.items.map(item=>item.simulation_account_id).filter(id=>!known.has(id)))).sort();
    const signature=missing.join(",");
    if(signature&&signature!==lastMissingAccountSignature.current){
      lastMissingAccountSignature.current=signature;
      setAccountsRevision(value=>value+1);
    }
  },[replays.data,accounts,accountsLoaded,accountsError]);
  useEffect(()=>{let valid=true;const last=new Date();last.setDate(last.getDate()-1);const first=new Date();first.setMonth(first.getMonth()-6);
    Promise.all([localSimApi.tradingCalendarStatus(dateIso(first)),localSimApi.tradingCalendarStatus(dateIso(last))]).then(([s,e])=>{if(valid){setStart(s.latest_completed_trading_day||"");setEnd(e.latest_completed_trading_day||"");}}).catch(()=>{if(valid)setError(READ_ERROR);});return()=>{valid=false;};},[]);
  const ready=readiness.data&&(readiness.data.ready||onlyInFlightBlocker(readiness.data))
    &&!readiness.stale&&!readiness.error&&!catalog.loading&&!catalog.error;
  async function prepare(){
    if(!ready||busy)return;
    setBusy(true);setError("");setNotice("");setPreparedId("");
    try{
      const result=await localSimApi.prepareReplay({account_name:name.trim(),package_id:catalog.packageId,initial_capital:capital,start_trade_date:start,end_trade_date:end});
      if(!result.replay||!result.account)throw Error(READ_ERROR);
      const account=result.account;
      setAccounts(previous=>[account,...previous.filter(row=>row.account_id!==account.account_id)]);
      setPreparedId(result.replay.replay_job_id);
      setNotice(result.account.status==="PAUSED"&&result.replay.status==="CREATED"?"回放准备完成，等待启动。":"已找到原回放任务。");
      await Promise.all([replays.refresh(),readiness.refresh()]);
    }catch(exc){
      const reason=exc instanceof LocalSimApiError?exc.context?.reason_code:undefined;
      const messages:Record<string,string>={
        LOCALSIM_PACKAGE_ADMISSION_BLOCKED:"策略包的资产或运行入口尚未通过准入。",
        LOCALSIM_REPLAY_DEFAULT_PROFILE_UNRESOLVED:"策略包需要唯一的已验证默认配置。",
        LOCALSIM_ACCOUNT_DECISION_CLEARING_UNAVAILABLE:"公司行动数据或账户清算能力尚未就绪。",
        LOCALSIM_CUTOVER_NOT_READY:"模拟盘账户与账本结构尚未就绪。",
      };
      setError(typeof reason==="string"&&messages[reason]?messages[reason]:"回放准备失败，请核对回放区间、数据覆盖与策略配置。");
    }finally{setBusy(false);}
  }
  return <main className={styles.shell}><header className={styles.header}><div><h1>历史回放</h1><p>独立账户与账本；范围、行情来源和政策按原生合同冻结。</p></div><nav className={styles.nav}><Link href="/simulation/localsim/workbench">交易工作台</Link><Link href="/simulation/localsim/configure">创建与配置</Link></nav></header>
    {Array.from(new Set([error,catalog.error,replays.error?READ_ERROR:""])).filter(Boolean).map(message=><p key={message} role="alert" className={styles.error}>{message}</p>)}{catalog.error&&<button className={styles.button} onClick={catalog.reload}>重新读取策略目录</button>}{notice&&<p role="status" className={styles.ready}>{notice}</p>}
    {preparedId&&<button className={styles.button} onClick={()=>{rememberReplay(preparedId);router.push("/simulation/localsim/replays/details");}}>查看本次回放</button>}
    <LocalSimReadbackStatus
      readiness={readiness}
      scheduler={scheduler}
      replays={replays}
      accounts={accounts}
      accountsError={accountsError}
      onRefresh={()=>{
        lastMissingAccountSignature.current="";
        setAccountsRevision(value=>value+1);
        void Promise.all([readiness.refresh(),scheduler.refresh(),replays.refresh()]);
      }}
    />
    <section className={styles.card}><h2>准备历史回放</h2><p className={styles.muted}>自动绑定策略配置和 TWAP。按冻结数据截止日切换到数据库，准备完成后可在任务详情启动。</p><div className={styles.form}>
      <label className={styles.field}>策略<select value={catalog.packageId} onChange={e=>catalog.setPackageId(e.target.value)}><option value="">请选择策略</option>{catalog.packages.map((p,i)=><option key={p.package_id} value={p.package_id}>{packageLabel(p,i)}</option>)}</select></label>
      <label className={styles.field}>账户名称<input value={name} onChange={e=>setName(e.target.value)} maxLength={100}/></label><label className={styles.field}>初始资金（元）<input type="number" min="1" step="0.01" value={capital} onChange={e=>setCapital(e.target.value)}/></label>
      <label className={styles.field}>回放开始日<input type="date" value={start} onChange={e=>setStart(e.target.value)}/></label><label className={styles.field}>回放截止日<input type="date" value={end} onChange={e=>setEnd(e.target.value)}/></label>
    </div><div className={styles.actions}><button className={styles.button} disabled={!ready||busy||!catalog.packageId||!start||!end||start>end||!capital||Number(capital)<=0||human(name,"")!==name.trim()} onClick={()=>void prepare()}>准备回放</button></div></section>
    <section className={styles.card} style={{marginTop:16}}><h2>已有回放与账户</h2><p className={styles.muted}>最近读取 {chinaTime(replays.updatedAt)}；已有任务保持冻结范围与原来源。{replays.stale?"状态尚待最新核验。":""}</p><div style={{overflowX:"auto"}}><table className={styles.table}><thead><tr><th>账户与初始资金</th><th>状态与处理事项</th><th>计划区间</th><th>完成 / 下一日</th><th>操作</th></tr></thead><tbody>{replays.data?.items.map(r=>{
      const account=accounts.find(a=>a.account_id===r.simulation_account_id);
      const choice=catalog.packages.find(p=>p.package_id===account?.package_id);
      const strategy=choice&&account?.manifest_sha256&&choice.manifest_sha256===account.manifest_sha256
        ?human(choice.display_name,human(choice.package_name,"策略名称待完善"))
        :"冻结策略（模型与因子资料待核验）";
      return <tr key={r.replay_job_id}><td>{human(account?.account_name,"历史模拟账户")}<small>{strategy}</small><p>{amount(account?.initial_capital)} 元</p></td><td><LocalSimReplayStatus replay={r}/></td><td>{safeDate(r.start_trade_date)} 至 {safeDate(r.end_trade_date)}</td><td>{safeDate(r.completed_trade_date)}<p>下一日 {safeDate(r.next_trade_date)}</p></td><td><div className={styles.actions}><button className={styles.button} onClick={()=>{rememberReplay(r.replay_job_id);router.push("/simulation/localsim/replays/details");}}>回放详情</button><button className={styles.button+" "+styles.secondary} onClick={()=>{rememberAccount(r.simulation_account_id);router.push("/simulation/localsim/workbench");}}>账户持仓</button></div></td></tr>;
    })}</tbody></table></div>{!replays.data?.items.length&&<p>{replays.data?"当前完整列表没有回放任务。":"正在读取回放列表…"}</p>}</section>
  </main>;
}
