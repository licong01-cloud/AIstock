import {
  Activity, Archive, Binary, Bot, BotMessageSquare, Boxes, BrainCircuit,
  BriefcaseBusiness, Calculator, CalendarClock, ChartCandlestick, ChartColumn,
  ChartNoAxesCombined, ChartPie, ChartSpline, CircuitBoard, ClipboardCheck,
  ClipboardList, Cloud, Combine, Compass, Cpu, Database, DatabaseZap, FileOutput,
  FlaskConical, FolderSync, GitBranch, Globe2, HardDrive, History, House, Layers3,
  LayoutDashboard, Link2, ListChecks, ListFilter, MessagesSquare, MonitorCheck,
  MonitorDot, Network, Newspaper, NotebookPen, Orbit, Package, PackageCheck,
  PackageOpen, PanelsTopLeft, Puzzle, Radar, Radio, RefreshCw, Rocket, ScanEye,
  ScanSearch, Settings, SlidersHorizontal, Star, Target, TestTube2, Timer,
  TrendingUp, Wallet, Workflow, Zap, type LucideIcon,
} from "lucide-react";
import { NAV_GROUPS } from "./nav-groups";

const groups: Record<string, [string, LucideIcon]> = {
  QuantEvolver: ["QE", ChartNoAxesCombined],
  "HMM 研究工作台": ["HMM", BrainCircuit],
  "RD-Agent管理": ["RD", Bot],
  自动化流水线: ["流水", Workflow],
  系统与数据: ["系统", Database],
  功能导航: ["导航", Compass],
  选股板块: ["选股", ScanSearch],
  策略分析: ["策略", ChartCandlestick],
  投资管理: ["投资", BriefcaseBusiness],
  QMT模拟盘交易: ["QMT", MonitorDot],
  策略包与模拟交易: ["模拟", FlaskConical],
};

const icons: Record<string, LucideIcon> = {
  "/quantevolver": LayoutDashboard,
  "/quantevolver/factors": ChartColumn,
  "/quantevolver/factor-correlation": Link2,
  "/quantevolver/models": Boxes,
  "/quantevolver/strategies": Target,
  "/quantevolver/execution-algorithms": Zap,
  "/quantevolver/compose": SlidersHorizontal,
  "/quantevolver/experiments": History,
  "/quantevolver/templates": ClipboardList,
  "/qe-archive": Archive,
  "/qe-archive/prediction-store": Package,
  "/quantevolver/evolution": RefreshCw,
  "/quantevolver/multi-alpha/orthogonality": Orbit,
  "/quantevolver/multi-alpha/combine-backtest": Combine,
  "/quantevolver/evolution/sota": PackageCheck,
  "/quantevolver/model-training": Cpu,
  "/quantevolver/prompts": NotebookPen,
  "/hmm-evolution": Radar,
  "/hmm-risk": Puzzle,
  "/rdagent/dispatch": Network,
  "/qlib": FileOutput,
  "/scheduler": CalendarClock,
  "/rdagent/tasks-sync": FolderSync,
  "/rdagent/tasks": ListChecks,
  "/rdagent/task-selection": Rocket,
  "/config/rdagent-llm": BotMessageSquare,
  "/validation-center": TestTube2,
  "/research-pipeline": GitBranch,
  "/research-assistant": MessagesSquare,
  "/config": Settings,
  "/local-data": HardDrive,
  "/rdagent/dispatch/system-monitor": Activity,
  "/rdagent/dispatch/db-monitor": DatabaseZap,
  "/analysis": House,
  "/analysis-trend": TrendingUp,
  "/watchlist": Star,
  "/tdx-blocks": Radio,
  "/cloud-screening": Cloud,
  "/market-news": Newspaper,
  "/sector-strategy": ChartSpline,
  "/portfolio": ChartPie,
  "/position-timing": Timer,
  "/smart-monitor": ScanEye,
  "/monitor": MonitorCheck,
  "/qmt/positions": Wallet,
  "/qmt/strategies": Layers3,
  "/qmt/virtual-strategies": Calculator,
  "/simulation/localsim": PanelsTopLeft,
  "/paper-v2/advisory": ClipboardCheck,
  "/paper-v2/packages": PackageOpen,
  "/market-regime": Globe2,
  "/rl-execution": CircuitBoard,
  "/paper-v2/selection": ListFilter,
  "/paper-v2/model-hmm": Binary,
};

function displayName(value: string) {
  return value.replace(/^\p{Extended_Pictographic}\uFE0F?\s*/u, "");
}

export const sidebarGroups = NAV_GROUPS.map(group => {
  const title = displayName(group.title);
  const [shortLabel, Icon] = groups[title];
  const items = group.items.map(({ href, label }) => ({
    href, label: displayName(label), Icon: icons[href], title, shortLabel,
  }));
  return { title, shortLabel, Icon, items };
});

const routes = sidebarGroups.flatMap(group => group.items);
const longestFirst = [...routes].sort((a, b) => b.href.length - a.href.length);

export function matchRoute(pathname: string) {
  return longestFirst.find(({ href }) => pathname === href || pathname.startsWith(href + "/"));
}

export function searchRoutes(query: string) {
  const keyword = query.trim().toLowerCase();
  return routes.filter(({ label, title, shortLabel, href }) =>
    [label, title, shortLabel, href].some(value => value.toLowerCase().includes(keyword))
  );
}
