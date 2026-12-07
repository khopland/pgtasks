import { useEffect, useRef, useState, type FormEvent, type ReactNode } from "react";
import { ApiError } from "../api/client";
import { REFRESH_MS, useExtension, useOverview } from "../api/queries";
import { Icon, type IconName } from "../components/Icon";
import { Badge, cx, Loading, Notice } from "../components/ui";
import { FeedsPage } from "../pages/Feeds";
import { DetailPage } from "../pages/Detail";
import { NodesPage } from "../pages/Nodes";
import { OverviewPage } from "../pages/Overview";
import { RunPage } from "../pages/Run";
import { SearchPage } from "../pages/Search";
import { SettingsPage } from "../pages/Settings";
import { TaskPage } from "../pages/Task";
import { TopicPage } from "../pages/Topic";
import { TopicsPage } from "../pages/Topics";
import { ViewPage } from "../pages/View";
import { WorkflowsPage } from "../pages/Workflows";
import { useLive } from "./live";
import { go, href, useRoute } from "./router";
import { hasView, isInternal, otherViews } from "./views";

export function App() {
  const route = useRoute();
  const overview = useOverview();
  const [navOpen, setNavOpen] = useState(false);
  const mainRef = useRef<HTMLElement>(null);
  const path = route.join("/");

  useEffect(() => {
    setNavOpen(false);
    window.scrollTo(0, 0);
    mainRef.current?.focus({ preventScroll: true });
  }, [path]);

  useEffect(() => {
    const rest = route.slice(2).join("/");
    const name = route[0] === "topics" && route[1] ? route[1]
      : route[0] === "tasks" && route[1] ? `Task #${route[1]}`
      : route[0] === "workflows" && route[1] === "runs" && rest ? `Run ${rest}`
      : route[0] === "views" && rest ? rest
      : null;
    document.title = name ? `${name} · pgtasks` : "pgtasks";
  }, [route]);

  const error = overview.error;
  return (
    <div className={cx("shell", navOpen && "nav-open")}>
      <Sidebar section={route[0] ?? ""} sub={route[1]} onNavigate={() => setNavOpen(false)} />
      <div className="nav-scrim" onClick={() => setNavOpen(false)} aria-hidden="true" />
      <div className="workspace">
        <TopBar onMenu={() => setNavOpen(open => !open)} />
        <main id="main" ref={mainRef} tabIndex={-1} className="main">
          {error && !overview.data ? <Problem error={error} /> : <Page route={route} />}
        </main>
      </div>
    </div>
  );
}

function Page({ route }: { route: string[] }): ReactNode {
  const [section, name, tab] = route;
  switch (section) {
    case undefined:
      return <OverviewPage />;
    case "topics":
      return name ? <TopicPage name={name} tab={tab ?? "recent"} /> : <TopicsPage />;
    case "tasks":
      return name ? <TaskPage id={name} /> : <OverviewPage />;
    case "feeds":
      return <FeedsPage feed={name ?? null} />;
    case "workflows":
      return name === "runs" && tab ? <RunPage runKey={route.slice(2).join("/")} /> : <WorkflowsPage />;
    case "views":
      return name && tab ? <DetailPage view={name} rowKey={route.slice(2).join("/")} /> : name ? <ViewPage name={name} /> : <OverviewPage />;
    case "nodes":
      return <NodesPage />;
    case "settings":
      return <SettingsPage />;
    case "search":
      return <SearchPage text={route.slice(1).join("/")} />;
    default:
      return <Notice tone="warn">There is no page here. <a href="#/">Go to the overview</a>.</Notice>;
  }
}

function Problem({ error }: { error: Error }) {
  const status = error instanceof ApiError ? error.status : 0;
  return (
    <div className="problem">
      <Icon name={status === 401 || status === 403 ? "lock" : "alert"} size={28} />
      <h1>{status === 401 ? "Sign in first" : status === 403 ? "Not allowed" : "The dashboard can't reach the tasks endpoint"}</h1>
      <p>{error.message}</p>
      {status === 0 && error.message.includes("isn't exposed") ? (
        <p className="muted">
          Expose it with <code className="mono">management.endpoints.web.exposure.include=health,tasks</code>.
        </p>
      ) : null}
      <button type="button" className="btn" onClick={() => location.reload()}>
        <Icon name="refresh" /> Try again
      </button>
    </div>
  );
}

function NavLink({ to, icon, label, active, badge, onNavigate }: {
  to: string;
  icon: IconName;
  label: string;
  active: boolean;
  badge?: ReactNode;
  onNavigate: () => void;
}) {
  return (
    <a href={to} className={cx("nav-link", active && "on")} aria-current={active ? "page" : undefined} onClick={onNavigate}>
      <Icon name={icon} />
      <span className="nav-label">{label}</span>
      {badge}
    </a>
  );
}

function Sidebar({ section, sub, onNavigate }: { section: string; sub: string | undefined; onNavigate: () => void }) {
  const { data } = useOverview();
  const feeds = useExtension("feeds", hasView(data, "feeds"));
  const topics = (data?.topics ?? []).filter(topic => !isInternal(topic));
  const dead = topics.reduce((sum, topic) => sum + (topic.queue?.deadLetters ?? 0), 0);
  const failingFeeds = new Set((feeds.data?.rows ?? []).filter(row => row.values.failing).map(row => String(row.values.feed))).size;
  const lateNodes = (data?.nodes ?? []).filter(node => {
    const term = (data?.node?.leaseTermSeconds ?? 60) * 1000;
    return node.heartbeatAt && Date.now() - Date.parse(node.heartbeatAt) > term;
  }).length;
  const others = otherViews(data);
  return (
    <aside className="sidebar" aria-label="Sections">
      <a className="brand" href="#/" onClick={onNavigate}>
        <img src="favicon.svg" alt="" width="24" height="24" />
        <span>pgtasks</span>
      </a>
      <nav className="nav">
        <NavLink to="#/" icon="overview" label="Overview" active={section === ""} onNavigate={onNavigate} />
        <NavLink
          to={href("topics")}
          icon="topics"
          label="Topics"
          active={section === "topics" || section === "tasks"}
          badge={dead ? <span className="nav-badge tone-bad" title={`${dead} dead letters`}>{dead.toLocaleString()}</span>
            : <span className="nav-count">{topics.length}</span>}
          onNavigate={onNavigate}
        />
        {hasView(data, "feeds") ? (
          <NavLink
            to={href("feeds")}
            icon="feed"
            label="Feeds"
            active={section === "feeds"}
            badge={failingFeeds ? <span className="nav-badge tone-bad" title={`${failingFeeds} failing`}>{failingFeeds}</span> : null}
            onNavigate={onNavigate}
          />
        ) : null}
        {hasView(data, "flows") ? (
          <NavLink to={href("workflows")} icon="workflow" label="Workflows" active={section === "workflows"} onNavigate={onNavigate} />
        ) : null}
        {others.length ? <div className="nav-heading">Extensions</div> : null}
        {others.map(view => (
          <NavLink
            key={view.name}
            to={href("views", view.name)}
            icon={view.name === "schedules" ? "clock" : view.name === "outcome-history" ? "history" : view.name === "breaker" ? "bolt" : "puzzle"}
            label={view.title}
            active={section === "views" && sub === view.name}
            badge={view.error ? <span className="nav-badge tone-warn" title="This view failed">!</span> : null}
            onNavigate={onNavigate}
          />
        ))}
        <div className="nav-heading">Cluster</div>
        <NavLink
          to={href("nodes")}
          icon="server"
          label="Nodes"
          active={section === "nodes"}
          badge={lateNodes ? <span className="nav-badge tone-warn" title={`${lateNodes} late`}>{lateNodes}</span>
            : <span className="nav-count">{data?.nodes.length ?? ""}</span>}
          onNavigate={onNavigate}
        />
        {data?.settings ? <NavLink to={href("settings")} icon="sliders" label="Settings" active={section === "settings"} onNavigate={onNavigate} /> : null}
      </nav>
    </aside>
  );
}

function TopBar({ onMenu }: { onMenu: () => void }) {
  const { data, dataUpdatedAt, isFetching } = useOverview();
  const { live, setLive, theme, cycleTheme, now } = useLive();
  const [text, setText] = useState("");
  const input = useRef<HTMLInputElement>(null);

  useEffect(() => {
    const keys = (event: KeyboardEvent) => {
      const target = event.target as HTMLElement;
      if (event.key === "/" && !target.closest("input, textarea, select, [contenteditable]") && !document.querySelector("dialog[open]")) {
        event.preventDefault();
        input.current?.focus();
      }
    };
    document.addEventListener("keydown", keys);
    return () => document.removeEventListener("keydown", keys);
  }, []);

  const submit = (event: FormEvent) => {
    event.preventDefault();
    const value = text.trim();
    if (!value) {
      return;
    }
    const id = value.replace(/^#/, "");
    if (/^\d+$/.test(id)) {
      go("tasks", id);
    } else {
      go("search", value);
    }
    setText("");
    input.current?.blur();
  };

  const node = data?.node;
  const ago = dataUpdatedAt ? Math.max(0, Math.round((now - dataUpdatedAt) / 1000)) : null;
  return (
    <header className="topbar">
      <button type="button" className="btn ghost icon-only menu-button" aria-label="Sections" onClick={onMenu}>
        <Icon name="menu" />
      </button>
      <form className="search" role="search" onSubmit={submit}>
        <Icon name="search" />
        <label className="sr-only" htmlFor="global-search">Find a task by id, reference or identifier</label>
        <input
          id="global-search"
          ref={input}
          value={text}
          onChange={event => setText(event.target.value)}
          placeholder="Task id, reference or identifier"
          autoComplete="off"
          spellCheck={false}
        />
        <kbd className="search-key" aria-hidden="true">/</kbd>
      </form>
      <div className="topbar-tools">
        <button
          type="button"
          className={cx("live", live && "on")}
          aria-pressed={live}
          onClick={() => setLive(!live)}
          title={live ? `Reading again every ${REFRESH_MS / 1000} s. Click to stop.` : "Click to read again every few seconds."}
        >
          <span className={cx("live-dot", live && isFetching && "busy")} aria-hidden="true" />
          {live ? "Live" : "Paused"}
          {ago !== null ? <span className="live-ago">{ago < 2 ? "just now" : `${ago}s ago`}</span> : null}
        </button>
        <button type="button" className="btn ghost icon-only" onClick={cycleTheme} title={`Theme: ${theme}`} aria-label={`Theme: ${theme}`}>
          <Icon name={theme === "light" ? "sun" : theme === "dark" ? "moon" : "auto"} />
        </button>
        {node ? (
          <a className="node-pill" href={href("nodes")} title={`This node: ${node.name} #${node.id}${node.leader ? ", housekeeping leader" : ""}`}>
            <span className={cx("dot", node.running ? "tone-ok" : "tone-bad")} aria-hidden="true" />
            <span className="node-name">{node.name}</span>
            {node.leader ? <Badge tone="info" dot={false}>leader</Badge> : null}
            {data && data.canMutate === false ? <Badge tone="neutral" dot={false}>read-only</Badge> : null}
          </a>
        ) : null}
      </div>
    </header>
  );
}

export function PageLoading() {
  return <Loading />;
}
