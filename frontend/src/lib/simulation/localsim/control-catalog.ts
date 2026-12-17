"use client";

import { useEffect, useState } from "react";
import { localSimApi, request } from "./api";
import type { LocalSimBinding, LocalSimControlResponse, LocalSimListResponse } from "./types";
import { human, safeDate, READ_ERROR } from "./workbench";
import type { LocalSimRuntimeProfile, LocalSimRuntimeProfileVersion, RuntimeProfileConfigRequest } from "./types";

export type PackageChoice = Awaited<ReturnType<typeof localSimApi.listPackages>>[number];
export type VersionChoice = LocalSimRuntimeProfileVersion & { label: string };
export const packageLabel = (p: PackageChoice, index: number) => `${human(p.display_name, human(p.package_name, "策略名称待完善"))} · 列表第 ${index+1} 项${p.created_at ? ` · 创建于 ${safeDate(p.created_at.slice(0,10))}` : ""}`;
export const profileLabel = (p: LocalSimRuntimeProfile, index: number) => `${human(p.profile_name,"日常配置")} · 创建于 ${safeDate(p.created_at.slice(0,10))} · 第 ${index+1} 项`;
export function versionLabel(v: LocalSimRuntimeProfileVersion, profileName = "日常配置") {
  const daily = v.config_json.daily_strategy as { top_k?: number } | undefined;
  return `${human(profileName,"日常配置")} · 第 ${v.version_no} 版${Number.isInteger(daily?.top_k)?` · 目标 ${daily!.top_k} 只`:""} · ${safeDate(v.created_at.slice(0,10))}`;
}
export function useControlCatalog({ loadConfiguration = true } = {}) {
  const [packages,setPackages]=useState<PackageChoice[]>([]),[packageId,setPackageId]=useState("");
  const [profiles,setProfiles]=useState<LocalSimRuntimeProfile[]>([]),[versions,setVersions]=useState<VersionChoice[]>([]);
  const [error,setError]=useState(""),[loading,setLoading]=useState(true),[revision,setRevision]=useState(0);
  useEffect(()=>{const clear=()=>{["localsim-configure-selection","localsim-replay-selection","localsim-workbench-selection"].forEach(key=>sessionStorage.removeItem(key));setPackageId("");setPackages([]);setProfiles([]);setVersions([]);};window.addEventListener("logout",clear);return()=>window.removeEventListener("logout",clear);},[]);
  useEffect(()=>{const q=new URLSearchParams(window.location.search);if(q.get("package_id")){sessionStorage.setItem("localsim-configure-selection",JSON.stringify({packageId:q.get("package_id"),topK:Number(q.get("top_k"))}));history.replaceState(history.state,"",window.location.pathname);}},[]);
  useEffect(()=>{let valid=true;setLoading(true);localSimApi.listPackages().then(rows=>{if(valid){setError("");setPackages(rows);let preferred="";try{preferred=JSON.parse(sessionStorage.getItem("localsim-configure-selection")||"null")?.packageId||"";}catch{}setPackageId(id=>rows.some(p=>p.package_id===id)?id:rows.some(p=>p.package_id===preferred)?preferred:rows[0]?.package_id||"");}}).catch(()=>{if(valid)setError("策略目录读取失败，请刷新重试。");}).finally(()=>{if(valid&&!loadConfiguration)setLoading(false);});return()=>{valid=false;};},[loadConfiguration,revision]);
  useEffect(()=>{
    if (!loadConfiguration) return;
    let valid=true;setLoading(true);setProfiles([]);setVersions([]);
    if(!packageId){setLoading(false);return;}
    localSimApi.listProfiles(packageId).then(async(ps)=>{
      if(ps.next_cursor)throw Error();
      const pages=await Promise.all(ps.items.map(p=>localSimApi.listProfileVersions(p.profile_id)));
      if(pages.some(p=>p.next_cursor))throw Error();
      if(valid){setProfiles(ps.items);setVersions(pages.flatMap((p,i)=>p.items.map(v=>({...v,label:versionLabel(v,ps.items[i].profile_name)}))));setError("");}
    }).catch(()=>{if(valid)setError("配置目录未能完整读取，请刷新后再操作。");}).finally(()=>{if(valid)setLoading(false);});
    return()=>{valid=false;};
  },[loadConfiguration,packageId,revision]);
  return {packages,packageId,setPackageId,profiles,versions,error,loading,reload:()=>setRevision(v=>v+1)};
}

export async function successorBase(accountId: string): Promise<LocalSimBinding> {
  const path = `/simulation-runtime/localsim/accounts/${encodeURIComponent(accountId)}/bindings`;
  const page = await request<LocalSimListResponse<LocalSimBinding>>(path);
  const open = page.items.filter(row => !row.effective_to && ["SIM_VALIDATING", "SIM_PASSED"].includes(row.approval_state));
  if (page.next_cursor || open.length !== 1) throw new Error("账户缺少唯一可承接的绑定");
  return open[0];
}

export async function createSuccessorRelease(
  accountId: string, base: LocalSimBinding, versionId: string, effectiveFrom: string,
): Promise<LocalSimControlResponse> {
  return request(`/simulation-runtime/localsim/accounts/${encodeURIComponent(accountId)}/successor-releases`, {
    method: "POST",
    body: JSON.stringify({
      schema_version: "localsim_successor_release_request_v1",
      base_release_id: base.release_id,
      base_binding_id: base.binding_id,
      runtime_profile_version_id: versionId,
      effective_from: effectiveFrom,
    }),
  });
}

export function configRequest(base?: LocalSimRuntimeProfileVersion): RuntimeProfileConfigRequest {
  const c=base?.config_json;
  const daily=c?.daily_strategy as RuntimeProfileConfigRequest["daily_strategy"]|undefined;
  const hmm=c?.hmm as RuntimeProfileConfigRequest["hmm"]|undefined;
  return {schema_version:"localsim_runtime_profile_config_request_v1",
    daily_strategy:daily?structuredClone(daily):{strategy_id:"daily_selection_v1",strategy_version:"v1",top_k:20,industry_filters:[],sector_filters:[],parameters:{}},
    hmm:hmm?structuredClone(hmm):{enabled:false,snapshot_id:null,model_version:null,preset:null,state_mapping:{}},
    risk_policy:structuredClone(c?.risk_policy as Record<string,unknown>||{max_position_weight:0.1}),fee_policy:structuredClone(c?.fee_policy as Record<string,unknown>||{commission_bps:3}),
    runtime_variant_id:c?.runtime_variant_id as string|null||null,runtime_variant_hash:c?.runtime_variant_hash as string|null||null,
    canonical_pit_authority_profile: c?.canonical_pit_authority_profile as RuntimeProfileConfigRequest["canonical_pit_authority_profile"],
    metadata:structuredClone(c?.metadata as Record<string,unknown>||{}),notes:"交易工作台创建并由原生服务验证"};
}
