"use client";

import { PanelLeftClose, PanelLeftOpen, Search, X } from "lucide-react";
import Link from "next/link";
import { usePathname } from "next/navigation";
import { useCallback, useEffect, useRef, useState } from "react";
import { matchRoute, searchRoutes, sidebarGroups } from "@/lib/navigation/sidebar";
import styles from "./Sidebar.module.css";

const API_BASE = (
  process.env.NEXT_PUBLIC_TDX_BACKEND_BASE ||
  process.env.NEXT_PUBLIC_API_BASE ||
  "http://127.0.0.1:8001"
).replace(/\/api\/v1\/?$/, "");

const COLLAPSED_KEY = "aistock.sidebar.collapsed";

function useDataAlerts() {
  const [alerts, setAlerts] = useState({ count: 0, unavailable: false });
  useEffect(() => {
    let request: AbortController | undefined;
    async function poll() {
      request?.abort();
      request = new AbortController();
      const { signal } = request;
      try {
        const response = await fetch(`${API_BASE}/api/ingestion/alerts/unack-count`, { signal });
        if (!response.ok) throw new Error(`HTTP ${response.status}`);
        const { count } = await response.json();
        if (!Number.isSafeInteger(count) || count < 0) throw new Error("无效告警数量");
        if (!signal.aborted) setAlerts({ count, unavailable: false });
      } catch (error) {
        if (signal.aborted) return;
        console.warn("未确认告警数量读取失败", error);
        setAlerts(previous => ({ ...previous, unavailable: true }));
      }
    }
    void poll();
    const timer = window.setInterval(poll, 60_000);
    return () => {
      window.clearInterval(timer);
      request?.abort();
    };
  }, []);
  return alerts;
}

export default function Sidebar() {
  const pathname = usePathname();
  const active = matchRoute(pathname);
  const [selected, setSelected] = useState(active?.title);
  const lastPath = useRef(pathname);
  const [query, setQuery] = useState("");
  const searching = query.trim().length > 0;
  const group = sidebarGroups.find(g => g.title === selected) ?? sidebarGroups[0];
  const items = searching ? searchRoutes(query) : group.items;
  const [collapsed, setCollapsed] = useState(false);
  const [mobile, setMobile] = useState(false);
  const [drawerOpen, setDrawerOpen] = useState(false);
  const expanded = mobile ? drawerOpen : !collapsed;
  const input = useRef<HTMLInputElement>(null);
  const railButton = useRef<HTMLButtonElement>(null);
  const toggle = useRef<HTMLButtonElement>(null);
  const list = useRef<HTMLElement>(null);
  const { count, unavailable } = useDataAlerts();
  const alertLabel = unavailable
    ? (count ? `上次未确认告警 ${count} 条，更新失败` : "未确认告警数量暂不可用")
    : `未确认告警 ${count} 条`;

  // The server and first client render share the same state.
  useEffect(() => {
    try {
      setCollapsed(localStorage.getItem(COLLAPSED_KEY) === "true");
    } catch (error) {
      console.warn("无法读取侧栏偏好", error);
    }
    const media = window.matchMedia("(max-width: 767px)");
    const resize = () => {
      setMobile(media.matches);
      setDrawerOpen(false);
    };
    resize();
    media.addEventListener("change", resize);
    return () => media.removeEventListener("change", resize);
  }, []);

  const showPanel = useCallback((open: boolean) => {
    if (mobile) {
      setDrawerOpen(open);
    } else if (collapsed === open) {
      setCollapsed(!open);
      try {
        localStorage.setItem(COLLAPSED_KEY, String(!open));
      } catch (error) {
        console.warn("无法保存侧栏偏好", error);
      }
    }
    if (!open) {
      setQuery("");
      toggle.current?.focus();
    }
  }, [mobile, collapsed]);

  useEffect(() => {
    if (searching || lastPath.current === pathname) return;
    lastPath.current = pathname;
    if (active) setSelected(active.title);
  }, [pathname, active, searching]);

  useEffect(() => {
    setDrawerOpen(false);
  }, [pathname]);

  useEffect(() => {
    railButton.current?.scrollIntoView({ block: "nearest" });
    if (!list.current) return;
    const current = list.current.querySelector('[aria-current="page"]');
    if (!searching && current && expanded) current.scrollIntoView({ block: "nearest", inline: "nearest" });
    else list.current.scrollTop = 0;
  }, [active, group, expanded, searching]);

  useEffect(() => {
    function shortcut(event: KeyboardEvent) {
      if (event.isComposing || event.defaultPrevented) return;
      if ((event.ctrlKey || event.metaKey) && event.key.toLowerCase() === "k") {
        event.preventDefault();
        showPanel(true);
        requestAnimationFrame(() => input.current?.select());
      } else if (event.key === "Escape" && expanded) {
        if (query) setQuery("");
        else if (mobile) showPanel(false);
      }
    }
    window.addEventListener("keydown", shortcut);
    return () => window.removeEventListener("keydown", shortcut);
  }, [expanded, mobile, query, showPanel]);

  const toggleLabel = expanded ? "收起菜单" : "展开菜单";
  const ToggleIcon = expanded ? PanelLeftClose : PanelLeftOpen;
  return (
    <aside className="sidebar">
      <div className={styles.root} data-expanded={expanded} data-drawer={drawerOpen}
        onBlur={event => {
          if (drawerOpen && event.relatedTarget && !event.currentTarget.contains(event.relatedTarget)) {
            setDrawerOpen(false);
          }
        }}>
        <div className={styles.rail}>
          <div className={styles.brand}>
            <svg aria-hidden="true" width="28" height="28" viewBox="0 0 28 28" fill="none">
              <rect width="28" height="28" rx="8" fill="#2563eb" />
              <path d="M5 21 13 6h3l7 15h-4L14.5 11 9 21Z" fill="white" />
              <path d="m12 21 3-6 2.5 6Z" fill="#93c5fd" />
            </svg>
            AIstock
          </div>
          <nav aria-label="工作区" className={styles.groups}>
            {sidebarGroups.map(({ title, shortLabel, Icon, items }) => {
              const selectedGroup = group.title === title;
              const showAlert = items.some(item => item.href === "/local-data") && (count > 0 || unavailable);
              return (
                <button type="button" key={title} ref={selectedGroup ? railButton : null}
                  title={title} aria-label={title} aria-pressed={selectedGroup}
                  aria-describedby={showAlert ? "sidebar-alert-status" : undefined}
                  aria-controls="sidebar-panel" aria-expanded={expanded && selectedGroup}
                  onClick={() => {
                    setSelected(title);
                    setQuery("");
                    showPanel(true);
                  }}>
                  <Icon size={20} aria-hidden="true" />
                  {shortLabel}
                  {showAlert && (
                    <span className={styles.dot} data-stale={unavailable} title={alertLabel}>
                      <span id="sidebar-alert-status" hidden>{alertLabel}</span>
                    </span>
                  )}
                </button>
              );
            })}
          </nav>
          <button type="button" ref={toggle} className={styles.toggle}
            aria-controls="sidebar-panel" aria-label={toggleLabel} title={toggleLabel}
            aria-expanded={expanded} onClick={() => showPanel(!expanded)}>
            <ToggleIcon size={19} aria-hidden="true" />
          </button>
        </div>

        {mobile && expanded && (
          <button type="button" tabIndex={-1} aria-label="关闭抽屉"
            className={styles.scrim} onClick={() => showPanel(false)} />
        )}
        <div id="sidebar-panel" className={styles.panel} aria-hidden={!expanded}>
          <div className={styles.content}>
            <div className={styles.header}>
              <strong>{group.title}</strong>
              <button type="button" aria-label="收起子菜单" title="收起子菜单" onClick={() => showPanel(false)}>
                <PanelLeftClose size={17} aria-hidden="true" />
              </button>
            </div>
            <div className={styles.search}>
              <Search size={15} aria-hidden="true" />
              <input ref={input} aria-label="搜索全部菜单" aria-keyshortcuts="Control+K Meta+K"
                placeholder="搜索全部菜单" value={query} onChange={event => {
                  setQuery(event.target.value);
                  if (list.current) list.current.scrollTop = 0;
                }}
                onKeyDown={event => {
                  if (event.key === "Enter" && searching && !event.nativeEvent.isComposing) {
                    list.current?.querySelector("a")?.click();
                  }
                }} />
              {query ? (
                <button type="button" aria-label="清空搜索" onClick={() => {
                  setQuery("");
                  input.current?.focus();
                }}><X size={14} aria-hidden="true" /></button>
              ) : <kbd>Ctrl K</kbd>}
            </div>
            <nav ref={list} className={styles.links} aria-label={searching ? "搜索结果" : group.title}>
              {items.map(({ href, label, Icon, title }) => (
                <Link key={href} href={href} prefetch={false} aria-current={active?.href === href ? "page" : undefined}
                  onClick={event => {
                    if (event.metaKey || event.ctrlKey || event.shiftKey || event.altKey) return;
                    setQuery("");
                    setSelected(title);
                    if (mobile) showPanel(false);
                  }}>
                  <Icon size={16} aria-hidden="true" />
                  <span className={styles.label}>
                    {label}
                    {searching && <small>{title}</small>}
                  </span>
                  {href === "/local-data" && (count > 0 || unavailable) && (
                    <span className={styles.badge} data-stale={unavailable} title={alertLabel} aria-label={alertLabel}>
                      {count || "!"}
                    </span>
                  )}
                </Link>
              ))}
              {!items.length && <p role="status">未找到匹配的菜单</p>}
            </nav>
          </div>
        </div>
      </div>
    </aside>
  );
}
