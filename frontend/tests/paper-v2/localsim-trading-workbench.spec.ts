import { expect, test, type Page, type Route } from "@playwright/test";
import { readFileSync } from "node:fs";

const a="simacct_private_a", b="simacct_private_b", symbol="600000.SH";
const stamp="2026-01-06T15:00:00+08:00";
const manifest="a".repeat(64);
const base="/simulation-runtime/localsim";
type Seen={method:string;path:string;query:string;body:unknown};
type State={many?:boolean;integrity?:boolean;fail?:boolean;wrongIdentity?:boolean;badAccount?:boolean;malicious?:boolean;pointOnly?:boolean;gate?:Promise<void>;paused?:boolean;changedManifest?:boolean;legacyCurve?:boolean;seen:Seen[]};
const accountName=(id:string)=>id===a?"历史模拟账户甲":"日常模拟账户乙";
function summary(id:string,integrity=false){
  return {name:accountName(id),strategy:id===a?"LSTM长短期记忆＋Alpha158价量因子＋26项因子":"TCN时序卷积＋Alpha158价量因子＋24项因子",stage:"历史回放",status:"启用",initial_capital:id===a?"10000":"20000",created_at:"2026-01-01T00:00:00Z",
    economic_as_of:stamp,valuation_kind:"已完成收盘估值",nav:id===a?"10190":"20200",cash:id===a?"10190":"18000",value:id===a?"0":"2200",available_cash:null,frozen_cash:null,
    opening_nav:"10000",closing_nav:"10190",net_flows:"0",pnl:"190",daily_pnl:"95",daily_date:"2026-01-06",return_pct:"1.9",realized:"200",
    unrealized:id===a?"0":"200",unrealized_change:"0",fees:"10",position_count:id===a?0:1,position_ratio:id===a?"0":"10.891089",completed_date:"2026-01-06",next_date:"2026-01-07",
    start_date:"2026-01-05",end_date:"2026-08-31",source:"数据集文件",issue:"等待下一处理步骤",cost_basis:"账本平均成本不含交易费用，费用单列",comparable_live:false,
    cumulative_pnl:id===a?"190":"200",cumulative_return_pct:id===a?"1.9":"1",cumulative_fees:"10",cumulative_note:"正式期初至本账户估值；实际费用已计入",
    valuation_day:"2026-01-06",valuation_day_pnl:"95",valuation_day_note:"前一交易日收盘至本次估值",today_pnl:null,today_note:"今天尚无权威估值；最近资产时点为一月六日",
    valuation_change:"95",previous_valuation_at:"2026-01-05T15:00:00+08:00",change_note:"两次估值净变化，不能代替日盈亏",...(integrity?{valuation_state:"PENDING",valuation_note:"资产显示最近已发布时点，估值发布受阻",runtime_note:"交易与估值需分别核验",missing_close_dates:["2026-01-05"],cumulative_pnl:null,cumulative_return_pct:null,cumulative_note:"累计成交与持仓数量不闭合，需要恢复历史承接",valuation_day_pnl:null,valuation_day_note:"缺少前一交易日的权威收盘估值",today_pnl:null,today_note:"今天尚未发布权威估值"}:{})};
}
const securityRow={key:symbol,security:symbol,name:"测试证券",market:"上海市场",date:"2026-01-05",time:"2026-01-05T15:00:00+08:00",side:"买入",status:"",description:"历史分钟收盘估值",known:true};
const curve=[{key:"2026-01-06",date:"2026-01-06",value:"10190",pnl:"95",fees:"5",opening_value:"10095",cash_delta:"0",known:true},{key:"2026-01-05",date:"2026-01-05",value:"10095",pnl:"95",fees:"5",opening_value:"10000",cash_delta:"0",known:true}];
const profile={profile_id:"profile_private",profile_name:"日常运行规则",package_id:"qe_private_package",version:7,status:"ACTIVE",created_at:stamp};
const version={profile_id:profile.profile_id,profile_version_id:"profile_version_private",version_no:1,created_at:stamp,validation_status:"VALIDATED",config_json:{daily_strategy:{strategy_id:"daily_selection_v1",strategy_version:"v1",top_k:50,industry_filters:[],sector_filters:[],parameters:{}},hmm:{enabled:false,snapshot_id:null,model_version:null,preset:null,state_mapping:{}},risk_policy:{max_position_weight:0.1},fee_policy:{commission_bps:3},metadata:{}}};
const list=(items:unknown[])=>({ok:true,schema_version:"localsim_list_response_v1",items,next_cursor:null,limit:200});
const readiness=()=>({schema_version:"localsim_cutover_readiness_v1",ready:true,checked_at:new Date().toISOString(),blockers:[],retained_legacy_account_ids:[],missing_lineage_account_ids:[],legacy_active_session_count:0,legacy_auto_run_count:0,legacy_sentinel_count:0,in_flight_economic_run_count:0});
const replay={schema_version:"localsim_replay_job_v1",replay_job_id:"lsreplay_private",simulation_account_id:a,start_trade_date:"2026-01-05",end_trade_date:"2026-08-31",completed_trade_date:"2026-01-06",next_trade_date:"2026-01-07",status:"FAILED_TERMINAL",historical_source_id:"dataset_files.frozen_market.v1",failure_code:"PRIVATE_ERROR_CODE",failure_context:{message:"qe_private_package C:/private/model.json"},version:3,created_at:stamp,updated_at:stamp};
async function json(route:Route,payload:unknown,status=200){await route.fulfill({status,contentType:"application/json",body:JSON.stringify(payload)});}
async function mock(page:Page,state:State){
  await page.route("**/api/ingestion/alerts/**",route=>json(route,{count:0,alerts:[]}));
  await page.route("**/api/v1/**",async route=>{
    const req=route.request(),url=new URL(req.url()),path=url.pathname.replace(/^\/api\/v1/,"");
    state.seen.push({method:req.method(),path,query:url.search,body:req.postData()?req.postDataJSON():null});
    if(path.endsWith("/cutover-readiness"))return json(route,{readiness:readiness()});
    if(path.includes("scheduler/verification-status"))return json(route,{scheduler:{running:true,thread_alive:true,scheduler_loop_health:{status:"HEALTHY"},current_trade_date_blockers:{trade_date:"2026-10-19",status:"CLEAR",blocker_count:0},effective_runtime_health:"NO_CURRENT_DAY_BLOCKER"}});
    if(path===base+"/workbench/overview")return json(route,{
      revision:"overview-revision",generated_at:stamp,complete:true,refreshing:false,
      items:url.searchParams.get("known_revision")==="overview-revision"?null:[a,b].map(key=>({key,summary:{...summary(key,state.integrity),name:state.malicious?"精选 qe_20261007_141342_0221":accountName(key)}})),
    });
    if(path===base+"/accounts")return json(route,list([a,b].map(account_id=>({
      account_id,account_name:accountName(account_id),package_id:"qe_private_package",initial_capital:10000,manifest_sha256:manifest,
    }))));
    if(path==="/strategy-packages")return json(route,{packages:[{package_id:"qe_private_package",display_name:"沪深300增强",package_status:"PAPER_READY",created_at:stamp,manifest_sha256:state.changedManifest?"b".repeat(64):manifest}]});
    if(path.endsWith("/execution-policies"))return json(route,{execution_policies:[{policy_id:"policy_private",policy_name:"均匀分时规则",algo_code:"TWAP"}]});
    if(path===base+"/runtime-profiles")return json(route,list([profile]));
    if(path.includes("/runtime-profiles/")&&path.endsWith("/versions"))return json(route,list([version]));
    if(path==="/trading-calendar/status")return json(route,{as_of_date:"2026-10-19",is_trading_day:false,latest_completed_trading_day:"2026-08-31",next_trading_day:"2026-10-20"});
    if(path===base+"/replays")return json(route,list([replay]));
    if(path.includes("/replays/"))return json(route,{ok:true,schema_version:"localsim_control_response_v1",replay});
    if(path.startsWith(base+"/accounts/")){
      const bits=path.slice((base+"/accounts/").length).split("/"),id=decodeURIComponent(bits[0]),view=bits[1];
      if(req.method()==="POST"){
        if(view==="pause")state.paused=true;
        return json(route,{ok:true,schema_version:"localsim_control_response_v1",account:{account_id:id,account_name:accountName(id),status:state.paused?"PAUSED":"ACTIVE",version:8}});
      }
      if(!view)return json(route,{ok:true,schema_version:"localsim_control_response_v1",account:{account_id:state.badAccount?b:id,account_name:accountName(id),status:state.paused?"PAUSED":"ACTIVE",version:7}});
      if(view==="summary"&&id===a&&state.gate)await state.gate;
      if(state.fail)return json(route,{detail:{message:"qe_20261007_141342_0221 C:/private/model.json",code:"RAW_FAILURE"}},500);
      if(view==="curve"&&state.legacyCurve)return json(route,{detail:[{type:"literal_error",loc:["path","view_kind"]}]},422);
      if(view==="curve")return json(route,{account_id:id,revision:"curve-revision",generated_at:stamp,
        items:url.searchParams.get("known_revision")==="curve-revision"?null:state.pointOnly?[]:curve});
      if(view==="export")return route.fulfill({contentType:"text/csv; charset=utf-8",body:"\ufeff证券名称,数量,实际费用\n"+Array.from({length:state.many?121:2},()=>"测试证券,100,5.00").join("\n")});
      let rows:Record<string,unknown>[]=[];
      if(view==="positions"&&url.searchParams.get("as_of")==="2026-01-05")rows=[{...securityRow,name:id===a?"测试证券":"乙方证券",quantity:100,available:0,frozen:null,cost:"10",price:"11",value:"1100",unrealized:"100",return_pct:"10",weight:"10.89",pnl:"95"}];
      if(view==="positions"&&id===b)rows=[{...securityRow,name:"乙方证券",quantity:200,available:200,cost:"10",price:"11",value:"2200",unrealized:"200"}];
      if(view==="trades")rows=Array.from({length:state.many?121:2},(_,i)=>({...securityRow,key:"fill_private_"+i,order_key:"order_private",quantity:100,price:"12",amount:"1200",fees:"5",commission:null,tax:null,description:"费用合计按实际账本；分项未单独记录"}));
      if(view==="orders")rows=[{...securityRow,key:"order_private",order_key:"order_private",quantity:300,filled:200,remaining:100,status:"部分成交",price:"12"}];
      if(view==="events")rows=[{...securityRow,key:"event_private_1",order_key:"order_private",name:"委托状态变化",status:"已受理"},{...securityRow,key:"event_private_2",order_key:"order_private",name:"委托状态变化",status:"部分成交"}];
      if(view==="cash-flows")rows=[{...securityRow,key:"cash_private",order_key:"order_private",amount:"1200",fees:"5",cash_delta:"1195",balance:"10190"}];
      if(view==="pnl")rows=state.pointOnly?[]:url.searchParams.get("group_by")==="security"?[{...securityRow,opening_quantity:0,closing_quantity:0,opening_value:"0",value:"0",buy_quantity:100,sell_quantity:100,buy_amount:"1000",sell_amount:"1200",fees:"10",pnl:"190",realized:"200",unrealized_change:"0"}]:curve;
      const q=url.searchParams.get("search");if(q)rows=rows.filter(r=>String(r.name||"").includes(q));
      const offset=Number((url.searchParams.get("cursor")||"").split("_").at(-1))||0,size=Number(url.searchParams.get("page_size")||50);
      return json(route,{schema_version:"localsim_workbench_v1",account_id:state.wrongIdentity&&view!=="summary"?(id===a?b:a):id,snapshot_set:id+"_private_generation",generated_at:stamp,status:state.pointOnly?"partial":"complete",summary:{...summary(id,state.integrity),...(state.pointOnly?{pnl:null,return_pct:null}:{})},items:rows.slice(offset,offset+size),total_count:rows.length,next_cursor:offset+size<rows.length?"cursor_private_"+(offset+size):null,missing_dates:[],warnings:state.pointOnly?["没有已完成收盘估值"]:[],actual_start:"2026-01-05",actual_end:"2026-01-06"});
    }
    return json(route,{items:[],count:0,alerts:[]});
  });
}
async function seed(page:Page,tab="positions"){
  await page.addInitScript(({id,tab})=>sessionStorage.setItem("localsim-workbench-selection",JSON.stringify({accountId:id,tab,filters:{}})),{id:a,tab});
}
const tabs=(page:Page)=>page.getByRole("navigation",{name:"账户详情标签"});
async function noOpaque(page:Page){
  const main=page.locator(".app-main"),text=await main.innerText(),aria=await main.ariaSnapshot();
  const attrs=await main.locator("[title],[aria-label],[placeholder]").evaluateAll(nodes=>nodes.map(n=>[n.getAttribute("title"),n.getAttribute("aria-label"),n.getAttribute("placeholder")].join(" ")).join("\n"));
  expect(text+"\n"+aria+"\n"+attrs).not.toMatch(/(?:simacct_|qe_2026|lsreplay_|profile_private|order_private|fill_private|private_generation|600000\.SH|C:\/private|\{\s*"schema_version")/);
  expect(page.url()).not.toMatch(/simacct_|lsreplay_|package_id=|600000/);
  expect(await page.title()).not.toMatch(/simacct_|qe_|lsreplay_/);
}

test("DEV-backed published overview meets first-paint latency", async ({ browser, request }) => {
  test.skip(process.env.LOCALSIM_READ_MODEL_DEV_BENCHMARK !== "1", "requires the guarded DEV read-model HTTP fixture");
  const url = "/simulation/localsim/workbench";
  const compiled = await request.get(url);
  expect(compiled.ok()).toBe(true);
  const times: number[] = [];
  for (let index = 0; index < 20; index += 1) {
    const page = await browser.newPage();
    try {
      await page.route("**/api/v1/**", async route => {
        const path = new URL(route.request().url()).pathname;
        if (path.endsWith("/workbench/overview")) return route.continue();
        return json(route, { items: [], count: 0, alerts: [] });
      });
      const start = performance.now();
      await page.goto(url, { waitUntil: "commit" });
      await expect(page.getByRole("region", { name: "逐策略资产与盈亏" }).getByRole("article")).toHaveCount(9);
      times.push(performance.now() - start);
    } finally {
      await page.close();
    }
  }
  const coldMs = times[0];
  const steady = times.slice(1).sort((left, right) => left - right);
  const p95Ms = steady[Math.ceil(steady.length * 0.95) - 1];
  console.info(JSON.stringify({ cold_ms: Math.round(coldMs), p95_ms: Math.round(p95Ms), samples: times.length }));
  expect(coldMs).toBeLessThanOrEqual(2000);
  expect(p95Ms).toBeLessThanOrEqual(1000);
});

test("overview shows separate strategy assets and profit and preserves original navigation",async({page},info)=>{
  const state:State={seen:[]};await mock(page,state);await page.setViewportSize({width:1440,height:1000});await page.goto("/simulation/localsim");
  await expect(page.getByRole("heading",{name:"模拟盘总览",exact:true})).toBeVisible();
  await expect(page.getByRole("button",{name:"详情",exact:true})).toHaveCount(2);
  const cards=page.getByRole("region",{name:"逐策略资产与盈亏"});
  await expect(cards.getByRole("article")).toHaveCount(2);
  expect(state.seen.some(row=>row.path.endsWith("/curve")||row.path.endsWith("/pnl"))).toBe(false);
  await page.getByRole("button",{name:"刷新",exact:true}).click();
  await expect.poll(()=>state.seen.some(row=>row.path===base+"/workbench/overview"&&row.query.includes("known_revision=overview-revision"))).toBe(true);
  await expect(cards.getByRole("article")).toHaveCount(2);
  const first=cards.getByRole("article",{name:accountName(a),exact:true});
  const second=cards.getByRole("article",{name:accountName(b),exact:true});
  await expect(first.getByRole("group",{name:"账户总资产",exact:true})).toContainText("10,190.00");
  await expect(second.getByRole("group",{name:"账户总资产",exact:true})).toContainText("20,200.00");
  await expect(first.getByRole("group",{name:"累计估值盈亏",exact:true})).toContainText("+190.00");
  await expect(second.getByRole("group",{name:"累计估值盈亏",exact:true})).toContainText("+200.00");
  await expect(page.getByText("可比实时账户总资产",{exact:true})).toHaveCount(0);
  await expect(first.getByRole("group",{name:"今日盈亏",exact:true})).toContainText("尚无今日估值");
  await expect(page.locator("aside.sidebar")).toHaveCount(1);
  await expect(page.getByRole("button",{name:"策略包与模拟交易",exact:true})).toHaveAttribute("aria-pressed","true");
  await expect(page.locator(".sidebar a[href='/simulation/localsim']")).toHaveAttribute("aria-current","page");
  await expect(page.locator("aside.sidebar")).toHaveCSS("width","280px");
  await noOpaque(page);await page.screenshot({path:info.outputPath("overview-wide.png"),fullPage:true});
  await page.setViewportSize({width:474,height:1000});
  await expect(page.locator("aside.sidebar")).toHaveCSS("width","60px");
  const contentWidth=await page.locator(".app-main > div").first().evaluate(node=>node.getBoundingClientRect().width);
  expect(contentWidth).toBeCloseTo(390,0);
  expect(await page.evaluate(()=>document.documentElement.scrollWidth)).toBeLessThanOrEqual(474);
  await page.screenshot({path:info.outputPath("overview-content-390.png"),fullPage:true});
  await page.setViewportSize({width:390,height:844});
  await expect(page.locator("aside.sidebar")).toHaveCSS("width","60px");
  expect(await page.evaluate(()=>document.documentElement.scrollWidth)).toBeLessThanOrEqual(391);
  await page.screenshot({path:info.outputPath("overview-narrow.png"),fullPage:true});
  await page.setViewportSize({width:1440,height:1000});
  await page.getByRole("button",{name:"详情",exact:true}).first().click();
  await expect(page.getByLabel("切换策略账户").locator("option")).toHaveCount(2);
  await expect(page.getByRole("img",{name:"权威收盘资产走势"})).toBeVisible();
  expect(state.seen.filter(row=>row.path.endsWith("/curve"))).toHaveLength(1);
  expect(state.seen.some(row=>row.path.endsWith("/pnl"))).toBe(false);
  expect(state.seen.filter(row=>row.path===base+"/accounts")).toHaveLength(0);
  expect(state.seen.filter(r=>r.method!=="GET")).toEqual([]);
});

test("historical holdings, cleared-stock drill-down, dates, focus and fixed address",async({page},info)=>{
  const state:State={seen:[]};await mock(page,state);await seed(page);await page.goto("/simulation/localsim/workbench");
  await expect(page.getByText("已载入 0 / 0 条", {exact:false})).toBeVisible();
  await page.getByLabel("持仓估值日期").fill("2026-01-05");
  const stock=page.getByRole("button",{name:"测试证券 上海市场",exact:false});await expect(stock).toBeVisible();await stock.click();
  const dialog=page.getByRole("dialog",{name:"个股持仓与交易明细"});await expect(dialog).toBeVisible();
  await expect(dialog.getByText("区间增仓", {exact:false})).toContainText("100 股");
  await noOpaque(page);await page.keyboard.press("Escape");await expect(dialog).toHaveCount(0);await expect(stock).toBeFocused();
  await tabs(page).getByRole("button",{name:"区间盈亏",exact:true}).click();await page.getByLabel("盈亏统计维度").selectOption("security");
  await expect(page.getByRole("columnheader",{name:"期末数量"})).toBeVisible();
  await page.getByRole("button",{name:"测试证券 上海市场",exact:false}).click();
  await expect(page.getByRole("dialog")).toContainText("期末持仓数量");
  await page.getByRole("button",{name:"查看完整交易记录"}).click();await expect(tabs(page).getByRole("button",{name:"历史成交"})).toHaveAttribute("aria-current","page");
  await expect(page.getByText("股票：测试证券", {exact:false})).toBeVisible();
  expect(state.seen.some(r=>r.path.endsWith("/trades")&&r.query.includes("security=600000.SH")&&r.query.includes("end=2026-01-05"))).toBeTruthy();
  await noOpaque(page);await page.screenshot({path:info.outputPath("account-holdings.png"),fullPage:true});
});

test("account header keeps lifecycle profit separate from period filters and other accounts",async({page},info)=>{
  const state:State={seen:[],pointOnly:true};await mock(page,state);await seed(page);await page.goto("/simulation/localsim/workbench");
  const header=page.getByLabel("本策略账户资产与盈亏",{exact:true});
  await expect(header.getByRole("group",{name:"累计估值盈亏",exact:true})).toContainText("+190.00");
  await expect(header.getByRole("group",{name:"现金余额",exact:true})).toContainText("10,190.00");
  await expect(header.getByRole("group",{name:"估值日盈亏",exact:true})).toContainText("2026-01-06");
  await expect(header.getByRole("group",{name:"今日盈亏",exact:true})).toContainText("尚无今日估值");
  await tabs(page).getByRole("button",{name:"区间盈亏",exact:true}).click();
  await page.getByText("开始日期",{exact:true}).locator("input").fill("2026-01-06");
  await expect(header.getByRole("group",{name:"累计估值盈亏",exact:true})).toContainText("+190.00");
  await page.getByLabel("切换策略账户").selectOption(b);
  await expect(header.getByRole("group",{name:"累计估值盈亏",exact:true})).toContainText("+200.00");
  await expect(header.getByRole("group",{name:"总资产",exact:true})).toContainText("20,200.00");
  await noOpaque(page);await page.screenshot({path:info.outputPath("account-independent-metrics.png"),fullPage:true});
  expect(state.seen.filter(row=>row.path===base+"/accounts")).toHaveLength(1);
  expect(state.seen.filter(row=>row.path===base+"/workbench/overview")).toHaveLength(0);
  expect(state.seen.filter(r=>r.method!=="GET")).toEqual([]);
});

test("complete stable pagination and full CSV keep duplicate-looking fills",async({page})=>{
  const state:State={seen:[],many:true};await mock(page,state);await seed(page,"trades");await page.goto("/simulation/localsim/workbench");
  await expect(page.getByText("已载入 50 / 121 条",{exact:false})).toBeVisible();
  await page.getByRole("button",{name:"加载更多",exact:true}).click();await expect(page.getByText("已载入 100 / 121 条",{exact:false})).toBeVisible();
  await page.getByRole("button",{name:"加载更多",exact:true}).click();await expect(page.getByText("已载入 121 / 121 条",{exact:false})).toBeVisible();
  await expect(page.getByRole("button",{name:"加载更多",exact:true})).toBeDisabled();
  const [download]=await Promise.all([page.waitForEvent("download"),page.getByRole("button",{name:"导出完整筛选"}).click()]);
  expect(download.suggestedFilename()).toBe("模拟盘历史成交明细.csv");
  const data=readFileSync((await download.path())!,"utf8");expect(data.split("\n").length).toBe(122);expect(data).not.toMatch(/private|600000\.SH/);
  await noOpaque(page);
});

test("order detail shows original order, all partial fills, event timeline and cash",async({page})=>{
  const state:State={seen:[],many:true};await mock(page,state);await seed(page,"orders");await page.goto("/simulation/localsim/workbench");
  await page.getByRole("button",{name:"查看关联委托"}).first().click();
  const dialog=page.getByRole("dialog",{name:"关联委托与部分成交"});await expect(dialog.getByRole("heading",{name:"全部部分成交 · 121 条"})).toBeVisible();
  await expect(dialog.getByRole("heading",{name:"委托状态时间线 · 2 条"})).toBeVisible();
  await expect(dialog.getByRole("heading",{name:"对应资金流水 · 1 条"})).toBeVisible();await noOpaque(page);
  await page.keyboard.press("Escape");await expect(dialog).toHaveCount(0);
  expect(state.seen.filter(r=>r.method!=="GET")).toEqual([]);
});

test("switching account cancels slow reads and rejects another account's response",async({page})=>{
  let release!:()=>void;const gate=new Promise<void>(r=>release=r),state:State={seen:[],gate};
  await mock(page,state);await seed(page);await page.goto("/simulation/localsim/workbench");
  await expect(page.getByLabel("切换策略账户")).toBeVisible();await page.getByLabel("切换策略账户").selectOption(b);
  await expect(page.getByRole("button",{name:"乙方证券 上海市场",exact:false})).toBeVisible();
  release();await expect(page.getByRole("heading",{name:accountName(b),exact:true})).toBeVisible();
  await expect(page.getByRole("button",{name:"测试证券 上海市场",exact:false})).toHaveCount(0);
  state.wrongIdentity=true;await page.getByRole("button",{name:"刷新",exact:true}).click();
  await expect(page.getByRole("alert").filter({hasText:"本次读取失败"})).toBeVisible();
  await noOpaque(page);
});

test("all tabs and safe failures contain no raw objects, IDs or arbitrary backend error text",async({page},info)=>{
  const state:State={seen:[],malicious:true};await mock(page,state);await seed(page);await page.goto("/simulation/localsim/workbench");
  await expect(tabs(page)).toBeVisible();
  for(const tab of ["持仓","历史成交","委托记录","区间盈亏","资金流水","回放与运行","交易监控"]){
    await tabs(page).getByRole("button",{name:tab,exact:true}).click();
    await expect(page.getByRole("button",{name:"刷新",exact:true})).toBeEnabled();await noOpaque(page);
  }
  await page.screenshot({path:info.outputPath("monitor-wide.png"),fullPage:true});
  state.fail=true;await page.getByRole("button",{name:"刷新",exact:true}).click();await expect(page.getByRole("alert").first()).toContainText("本次读取失败");
  await noOpaque(page);expect(state.seen.filter(r=>r.method!=="GET")).toEqual([]);
});

test("legacy account links validate identity and open the same fixed workbench",async({page})=>{
  const state:State={seen:[],legacyCurve:true};await mock(page,state);await page.goto("/simulation/localsim/accounts/"+a+"/performance");
  await expect(page).toHaveURL(/\/simulation\/localsim\/workbench$/);
  await expect(tabs(page).getByRole("button",{name:"区间盈亏",exact:true})).toHaveAttribute("aria-current","page");
  await expect(page.getByRole("img",{name:"权威收盘资产走势"})).toBeVisible();
  await expect(page.getByText("账本读取",{exact:false})).toBeVisible();
  expect(state.seen.some(row=>row.path.endsWith("/pnl")&&row.query.includes("snapshot_set="))).toBe(true);
  await noOpaque(page);
});

test("account tabs reuse the captured history instead of reading the overview and curve again",async({page})=>{
  const state:State={seen:[]};await mock(page,state);await seed(page,"pnl");
  await page.goto("/simulation/localsim/workbench");
  const refresh=page.getByRole("button",{name:"刷新",exact:true});
  const accountRoute=(name:string)=>state.seen.filter(row=>row.path===`${base}/accounts/${a}/${name}`);
  await expect.poll(()=>accountRoute("pnl").length).toBe(1);
  await expect(refresh).toBeEnabled();
  for(const tab of ["持仓","区间盈亏"]){
    await tabs(page).getByRole("button",{name:tab,exact:true}).click();
    await expect(refresh).toBeEnabled();
  }
  expect(accountRoute("summary")).toHaveLength(1);
  expect(accountRoute("pnl")).toHaveLength(1);
  expect(accountRoute("curve")).toHaveLength(1);
  expect(state.seen.some(row=>row.path===base+"/workbench/overview")).toBe(false);
});

test("an invalid legacy account link returns to the fixed overview with a visible identity error",async({page})=>{
  const state:State={seen:[],badAccount:true};await mock(page,state);await page.goto("/simulation/localsim/accounts/"+a+"/ledger");
  await expect(page).toHaveURL(/\/simulation\/localsim\/workbench$/);
  await expect(page.getByText("原账户入口未通过核验，请从总览重新选择。",{exact:false})).toBeVisible();
  await expect(page.getByRole("heading",{name:"模拟盘总览",exact:true})).toBeVisible();await noOpaque(page);
  expect(state.seen.filter(r=>r.method!=="GET")).toEqual([]);
});

test("replay lists preserve the frozen strategy identity when the catalog advances",async({page})=>{
  const state:State={seen:[],changedManifest:true};await mock(page,state);
  await page.goto("/simulation/localsim/replays");
  const row=page.getByRole("row").filter({hasText:"历史模拟账户甲"});
  await expect(row.getByText("冻结策略（模型与因子资料待核验）")).toBeVisible();
  await expect(row.getByText("沪深300增强")).toHaveCount(0);
  expect(state.seen.some(item=>item.path===base+"/workbench/overview")).toBe(false);
});

test("configuration and replay pages preserve native controls without exposing technical strings",async({page})=>{
  const state:State={seen:[]};await mock(page,state);await page.goto("/simulation/localsim?package_id=qe_private_package&top_k=30");
  await expect(page).toHaveURL(/\/configure$/);await expect(page.getByLabel("目标持仓股票数")).toHaveValue("30");await noOpaque(page);
  await page.goto("/simulation/localsim/replays");await expect(page.getByRole("heading",{name:"历史回放",exact:true})).toBeVisible();await noOpaque(page);
  await expect(page.getByRole("row").filter({hasText:"历史模拟账户甲"}).getByText("沪深300增强",{exact:true})).toBeVisible();
  await expect.poll(()=>state.seen.some(row=>row.path===base+"/accounts")).toBe(true);
  expect(state.seen.some(row=>row.path===base+"/workbench/overview")).toBe(false);
  await page.getByRole("button",{name:"回放详情",exact:true}).click();await expect(page).toHaveURL(/\/replays\/details$/);
  await expect(page.getByText("回放已终止，需诊断", {exact:true})).toBeVisible();await noOpaque(page);
  expect(state.seen.filter(r=>r.method!=="GET")).toEqual([]);
});

test("account lifecycle controls submit only after a deliberate confirmation using the native version",async({page})=>{
  const state:State={seen:[]};await mock(page,state);await seed(page,"events");await page.goto("/simulation/localsim/workbench");
  await expect(page.getByRole("button",{name:"暂停账户",exact:true})).toBeEnabled();
  expect(state.seen.filter(r=>r.method!=="GET")).toEqual([]);
  await page.getByRole("button",{name:"暂停账户",exact:true}).click();expect(state.seen.filter(r=>r.method!=="GET")).toEqual([]);
  await page.getByRole("button",{name:"确认暂停账户",exact:true}).click();
  await expect(page.getByRole("button",{name:"恢复账户",exact:true})).toBeVisible();
  expect(state.seen.filter(r=>r.method==="POST")).toEqual([{method:"POST",path:base+"/accounts/"+a+"/pause",query:"",body:{schema_version:"localsim_lifecycle_request_v1",expected_version:7}}]);await noOpaque(page);
});

test("valuation gaps show precise reasons and timestamps without fabricating profit",async({page},info)=>{
  const state:State={seen:[],integrity:true};
  await mock(page,state);await page.goto("/simulation/localsim/workbench");
  await expect(page.getByText("2 个账户需要处理",{exact:true})).toBeVisible();
  await expect(page.getByText("估值发布受阻",{exact:true}).first()).toBeVisible();
  await expect(page.getByText("累计成交与持仓数量不闭合，需要恢复历史承接",{exact:true}).first()).toBeVisible();
  await expect(page.getByText("缺少前一交易日的权威收盘估值",{exact:false}).first()).toBeVisible();
  await expect(page.getByText("历史收盘估值未覆盖 1 日（含仅有盘中估值）",{exact:true}).first()).toBeVisible();
  await expect(page.getByText("今天尚未发布权威估值",{exact:false}).first()).toBeVisible();
  await noOpaque(page);
  await page.screenshot({path:info.outputPath("valuation-gap-overview.png"),fullPage:true});
  expect(state.seen.filter(r=>r.method!=="GET")).toEqual([]);
});
