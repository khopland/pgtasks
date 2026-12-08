import { useState, type FormEvent, type ReactNode } from "react";
import { useOperations } from "../app/operations";
import { href, taskHref, topicHref } from "../app/router";
import { feedOfTopic, hasView, workflowOfTopic } from "../app/views";
import type { Query } from "../api/client";
import { useDeadLetters, useExtension, useFinished, useOverview, useTopic, useUnfinished } from "../api/queries";
import type { Setting, Task, Topic } from "../api/types";
import { Icon } from "../components/Icon";
import { Menu, type MenuItem } from "../components/Menu";
import { ProgressBar } from "../components/Progress";
import { Count, Table, type Column } from "../components/Table";
import { Tabs } from "../components/Tabs";
import { Since, When } from "../components/Time";
import { Today, TopicBadges, todayOf, topicHealth } from "../components/TopicTable";
import { Badge, Card, Dot, Empty, Loading, Notice, PageHeader, Segmented, Spinner, Stat, StateBadge, Value } from "../components/ui";
import { compact, duration, failingNotDead, fromLocalInput, OUTCOMES, parseError, shortType, STATES, stateLabel, stateTone, took } from "../lib/format";
import { groupFeeds } from "./Feeds";

export function TopicPage({ name, tab }: { name: string; tab: string }) {
  const topic = useTopic(name);
  const overview = useOverview();
  const operations = useOperations();
  if (topic.error && !topic.data) {
    return (
      <>
        <PageHeader crumbs={[{ label: "Topics", href: href("topics") }]} title={name} />
        <Notice tone={"status" in topic.error && topic.error.status === 404 ? "info" : "bad"}>
          {"status" in topic.error && topic.error.status === 404 ? "No such topic in the store." : topic.error.message}
        </Notice>
      </>
    );
  }
  if (!topic.data) {
    return <Loading />;
  }
  const data = topic.data;
  const queue = data.queue;
  const canMutate = overview.data?.canMutate !== false;
  const health = topicHealth(data);
  const extensionActions = Object.entries(data.extensions ?? {}).flatMap(([view, state]) => state.actions.map(action => ({ view, action })));
  const more: MenuItem[] = [
    ...extensionActions.map(({ view, action }) => ({
      label: action.label + (action.confirm || action.parameters?.length ? "…" : ""),
      onSelect: () => void operations.extensionAction(view, action, { topic: name }, name),
    })),
    ...(queue?.suspended ? [{ label: "Release every suspended task…", icon: "play" as const, onSelect: () => void operations.releaseAll(name) }] : []),
    { label: "Purge finished tasks…", danger: true, separated: true, onSelect: () => void operations.purge(name) },
    { label: "Delete topic…", danger: true, onSelect: () => void operations.deleteTopic(name) },
  ];
  const tabs = [
    { id: "recent", label: "Recent", href: topicHref(name, "recent") },
    { id: "queue", label: "Queue", href: topicHref(name, "queue"), count: queue ? queue.ready + queue.active + queue.scheduled + queue.retrying + queue.suspended : null },
    { id: "dead-letters", label: "Dead letters", href: topicHref(name, "dead-letters"), count: queue?.deadLetters, tone: "bad" as const },
    { id: "settings", label: "Settings", href: topicHref(name, "settings") },
  ];
  const today = todayOf(data);
  return (
    <>
      <PageHeader
        crumbs={[{ label: "Topics", href: href("topics") }, ...(data.module ? [{ label: data.owner ? `registered by ${data.owner}` : data.module }] : [])]}
        title={<span className="title-with-dot"><Dot tone={health.tone} title={health.label} />{data.name}</span>}
        badges={<TopicBadges topic={data} />}
        actions={canMutate ? (
          <>
            {data.pausedAt ? (
              <button type="button" className="btn" onClick={() => void operations.resume(name)}><Icon name="play" /> Resume</button>
            ) : (
              <button type="button" className="btn" onClick={() => void operations.pause(name)}><Icon name="pause" /> Pause…</button>
            )}
            <Menu items={more} label={`More on ${name}`} small={false} />
          </>
        ) : null}
      />
      <Origin topic={data} />
      {Object.entries(data.extensionErrors ?? {}).map(([view, error]) => (
        <Notice key={view} tone="warn">The <strong>{view}</strong> view failed: <code className="mono">{error}</code></Notice>
      ))}
      {queue ? (
        <div className="stats">
          <Stat label="Ready" value={compact(queue.ready)} hint={queue.oldestReadyAt ? <>oldest waits <Since at={queue.oldestReadyAt} /></> : "nothing waiting"} />
          <Stat label="Active" value={compact(queue.active)} hint="running now" />
          <Stat label="Scheduled" value={compact(queue.scheduled)} hint={queue.due ? `${compact(queue.due)} due now` : "delayed to a time"} />
          <Stat label="Retrying" value={compact(queue.retrying)} tone={queue.retrying ? "warn" : undefined} hint="backing off" />
          <Stat label="Suspended" value={compact(queue.suspended)} tone={queue.suspended ? "warn" : undefined} hint="until released" />
          <Stat label="Failing" value={compact(failingNotDead(queue))} tone={failingNotDead(queue) ? "warn" : undefined}
            hint={failingNotDead(queue) && !queue.deadLetters && queue.oldestFailingAt ? <>for <Since at={queue.oldestFailingAt} /></> : "last run failed, will retry"} />
          <Stat label="Dead letters" value={compact(queue.deadLetters)} tone={queue.deadLetters ? "bad" : undefined} href={topicHref(name, "dead-letters")} hint={queue.deadLetters ? "need an operator" : "none"} />
        </div>
      ) : <Notice tone="info">No counts yet: the housekeeping leader takes them every minute.</Notice>}
      {today ? (
        <div className="today" title="From the outcome rollup">
          <span>Today</span>
          <Today text={today} />
        </div>
      ) : null}
      <Tabs tabs={tabs} active={tab} label="Topic sections" />
      <div className="tab-panel">
        {tab === "queue" ? <QueueTab topic={data} canMutate={canMutate} />
          : tab === "dead-letters" ? <DeadLettersTab topic={name} canMutate={canMutate} />
          : tab === "settings" ? <SettingsTab settings={data.settings} />
          : <RecentTab topic={name} />}
      </div>
      {queue?.countedAt ? <p className="footnote">Counts as of <When at={queue.countedAt} />, from the housekeeping leader's snapshot; the lists below are read live.</p> : null}
    </>
  );
}

/** Where a topic's tasks come from: an extension's own topic, or a feed that pushes into it. */
function Origin({ topic }: { topic: Topic }) {
  const overview = useOverview();
  const feeds = useExtension("feeds", hasView(overview.data, "feeds"));
  const feedName = topic.owner === "feeds" ? feedOfTopic(topic.name) : null;
  const workflow = topic.owner === "flows" ? workflowOfTopic(topic.name) : null;
  if (feedName) {
    const feed = groupFeeds(feeds.data?.rows ?? []).find(each => each.name === feedName);
    return (
      <Notice tone="info" icon="feed" action={<a className="btn small" href={href("feeds", feedName)}>Open feed <Icon name="arrowRight" size={13} /></a>}>
        This is how feed <strong>{feedName}</strong> reads: one task per partition reads its next page. These tasks aren't your work items;
        {feed && feed.into.length ? <> what the feed reads goes into {feed.into.map((each, index) => <span key={each}>{index ? ", " : " "}<a href={topicHref(each)}>{each}</a></span>)}.</> : " what it reads goes into the feed's topics."}
      </Notice>
    );
  }
  if (workflow) {
    return (
      <Notice tone="info" icon="workflow" action={<a className="btn small" href={href("workflows")}>Open workflows <Icon name="arrowRight" size={13} /></a>}>
        This topic drives workflow <strong>{workflow}</strong>: one task per run, replaying its journal. Look at runs on the workflows page.
      </Notice>
    );
  }
  if (topic.owner) {
    return <Notice tone="info" icon="puzzle">The <strong>{topic.owner}</strong> extension registered this topic: its tasks are that extension's own work.</Notice>;
  }
  const feeding = groupFeeds(feeds.data?.rows ?? []).filter(feed => feed.into.includes(topic.name));
  if (feeding.length) {
    return (
      <div className="origin">
        <Icon name="feed" size={14} /> Fed by {feeding.map((feed, index) => <span key={feed.name}>{index ? ", " : ""}feed <a href={href("feeds", feed.name)}>{feed.name}</a></span>)}
      </div>
    );
  }
  return null;
}

// --- Recent: finished tasks, newest first ---------------------------------------------------

const SEARCH_FIELDS = [
  { value: "identifier", label: "Identifier" },
  { value: "reference", label: "Reference" },
  { value: "group", label: "Group" },
  { value: "header", label: "Header" },
  { value: "error", label: "Error" },
] as const;

/** A search box with a field to search by, and more filters folded away. */
function SearchBar({ fields, value, onSearch, extra, children }: {
  fields: readonly { value: string; label: string }[];
  value: { field: string; text: string };
  onSearch: (value: { field: string; text: string }) => void;
  extra?: ReactNode;
  children?: ReactNode;
}) {
  const [field, setField] = useState(value.field);
  const [text, setText] = useState(value.text);
  const submit = (event: FormEvent) => {
    event.preventDefault();
    onSearch({ field, text: text.trim() });
  };
  return (
    <form className="searchbar" onSubmit={submit} role="search">
      <select value={field} onChange={event => setField(event.target.value)} aria-label="Search by">
        {fields.map(each => <option key={each.value} value={each.value}>{each.label}</option>)}
      </select>
      <input
        type="search"
        value={text}
        onChange={event => {
          setText(event.target.value);
          if (!event.target.value && value.text) {
            onSearch({ field, text: "" });
          }
        }}
        placeholder={field === "header" ? "name=value" : field === "error" ? "exception type or message" : "exact " + field}
        aria-label="Search text"
        spellCheck={false}
        autoComplete="off"
      />
      <button type="submit" className="btn small">Search</button>
      {extra}
      {children}
    </form>
  );
}

function RecentTab({ topic }: { topic: string }) {
  const [outcome, setOutcome] = useState<string>("all");
  const [search, setSearch] = useState<{ field: string; text: string }>({ field: "identifier", text: "" });
  const [order, setOrder] = useState<"newest" | "oldest">("newest");
  const [range, setRange] = useState({ completedFrom: "", completedUntil: "" });
  const [cursors, setCursors] = useState<(string | null)[]>([null]);
  const query: Query = {
    outcome: outcome === "all" ? null : outcome,
    [search.field]: search.text || null,
    order: order === "oldest" ? "oldest" : null,
    completedFrom: fromLocalInput(range.completedFrom),
    completedUntil: fromLocalInput(range.completedUntil),
  };
  const cursor = cursors[cursors.length - 1] ?? null;
  const page = useFinished(topic, query, cursor);
  const reset = () => setCursors([null]);
  const tasks = page.data?.tasks ?? [];
  const counts = new Map<string, number>();
  tasks.forEach(task => counts.set(task.state, (counts.get(task.state) ?? 0) + 1));
  const filtered = outcome !== "all" || search.text || range.completedFrom || range.completedUntil;

  const columns: Column<Task>[] = [
    { key: "id", header: "Task", cell: task => <a href={taskHref(task.id)} className="mono">#{task.id}</a> },
    { key: "identifier", header: "Identifier", className: "wrap", cell: task => <code className="mono">{task.identifier}</code> },
    { key: "outcome", header: "Outcome", cell: task => <StateBadge state={task.state} /> },
    { key: "attempts", header: "Attempts", align: "right", optional: true, cell: task => <Count value={task.attempt} warn={task.attempt > 1} /> },
    { key: "took", header: "Took", align: "right", optional: true, cell: task => { const ms = took(task); return ms === null ? <span className="muted">—</span> : duration(ms); } },
    { key: "completed", header: "Finished", cell: task => <When at={task.completedAt} /> },
    { key: "detail", header: "Error or reference", className: "wrap", optional: true, cell: task => <TaskDetail task={task} /> },
  ];
  return (
    <Card flush>
      <div className="toolbar">
        <Segmented
          label="Outcome"
          value={outcome}
          onChange={value => { setOutcome(value); reset(); }}
          options={[{ value: "all", label: "All" }, ...OUTCOMES.map(each => ({ value: each, label: each, tone: stateTone(each) }))]}
        />
        <SearchBar
          fields={SEARCH_FIELDS}
          value={search}
          onSearch={value => { setSearch(value); reset(); }}
          extra={
            <button
              type="button"
              className="btn small ghost"
              onClick={() => { setOrder(order === "newest" ? "oldest" : "newest"); reset(); }}
              title="Order by when they finished"
            >
              {order === "newest" ? "Newest first" : "Oldest first"}
            </button>
          }
        >
          <details className="more-filters">
            <summary className="btn small ghost"><Icon name="filter" size={13} /> When</summary>
            <div className="popover-panel">
              <label className="field"><span>Finished from (your time)</span>
                <input type="datetime-local" value={range.completedFrom} onChange={event => { setRange({ ...range, completedFrom: event.target.value }); reset(); }} />
              </label>
              <label className="field"><span>Finished before (your time)</span>
                <input type="datetime-local" value={range.completedUntil} onChange={event => { setRange({ ...range, completedUntil: event.target.value }); reset(); }} />
              </label>
            </div>
          </details>
        </SearchBar>
      </div>
      {tasks.length ? (
        <div className="summary-line">
          {cursors.length === 1 && order === "newest" ? `The ${tasks.length === 50 ? "50 latest" : tasks.length} finished` : `${tasks.length} finished`}
          {filtered ? " that match" : ""}:{" "}
          {[...counts.entries()].map(([state, count], index) => (
            <span key={state}>{index ? " · " : " "}<span className={"tone-text-" + stateTone(state)}>{count} {stateLabel(state)}</span></span>
          ))}
          {page.isFetching ? <Spinner /> : null}
        </div>
      ) : null}
      {page.error ? <Notice tone="bad">{page.error.message}</Notice> : null}
      {page.isLoading ? <Loading /> : (
        <Table
          columns={columns}
          rows={tasks}
          rowKey={task => task.id}
          rowHref={task => taskHref(task.id)}
          empty={<Empty icon="checkCircle" title={filtered ? "No finished task matches." : cursors.length > 1 ? "No older tasks." : "No task has finished yet."}>{filtered ? null : "Finished tasks show here as they complete, kept for the topic's retention."}</Empty>}
        />
      )}
      <Pager
        page={cursors.length}
        hasPrevious={cursors.length > 1}
        hasNext={Boolean(page.data?.next)}
        onFirst={reset}
        onPrevious={() => setCursors(cursors.slice(0, -1))}
        onNext={() => page.data?.next && setCursors([...cursors, page.data.next])}
        label={order === "newest" ? "newest first" : "oldest first"}
        previous="Newer"
        next="Older"
      />
    </Card>
  );
}

function TaskDetail({ task }: { task: Task }) {
  const error = parseError(task.error);
  if (error && (task.state === "failed" || task.state === "dead_letter" || task.failures)) {
    return (
      <span className="error-line" title={error.message}>
        <span className="tone-text-bad">{shortType(error.type)}</span>
        {error.message ? <span className="muted">: <Value text={error.message} /></span> : null}
      </span>
    );
  }
  return task.reference ? <code className="mono muted">{task.reference}</code> : <span className="muted">—</span>;
}

function Pager({ page, hasPrevious, hasNext, onFirst, onPrevious, onNext, label, previous = "Previous", next = "Next" }: {
  page: number;
  hasPrevious: boolean;
  hasNext: boolean;
  onFirst: () => void;
  onPrevious: () => void;
  onNext: () => void;
  label: string;
  previous?: string;
  next?: string;
}) {
  if (!hasPrevious && !hasNext) {
    return null;
  }
  return (
    <div className="pager">
      <button type="button" className="btn small ghost" disabled={!hasPrevious} onClick={onFirst}>First</button>
      <button type="button" className="btn small" disabled={!hasPrevious} onClick={onPrevious}>{previous}</button>
      <button type="button" className="btn small" disabled={!hasNext} onClick={onNext}>{next}</button>
      <span className="muted small">Page {page}, {label}</span>
    </div>
  );
}

// --- Queue: unfinished tasks ------------------------------------------------------------------

const QUEUE_FIELDS = SEARCH_FIELDS.filter(each => each.value !== "error");

function QueueTab({ topic, canMutate }: { topic: Topic; canMutate: boolean }) {
  const operations = useOperations();
  const [state, setState] = useState<string>("all");
  const [search, setSearch] = useState<{ field: string; text: string }>({ field: "identifier", text: "" });
  const [cursors, setCursors] = useState<number[]>([0]);
  const query: Query = { state: state === "all" ? null : state, [search.field]: search.text || null };
  const after = cursors[cursors.length - 1] ?? 0;
  const page = useUnfinished(topic.name, query, after, true);
  const tasks = page.data?.tasks ?? [];
  const queue = topic.queue;
  const countOf = (each: string) => (queue ? { ready: queue.ready, active: queue.active, scheduled: queue.scheduled, retrying: queue.retrying, suspended: queue.suspended, dead_letter: queue.deadLetters }[each] ?? null : null);

  const columns: Column<Task>[] = [
    { key: "id", header: "Task", cell: task => <a href={taskHref(task.id)} className="mono">#{task.id}</a> },
    { key: "identifier", header: "Identifier", className: "wrap", cell: task => <code className="mono">{task.identifier}</code> },
    { key: "state", header: "State", cell: task => <StateBadge state={task.state} /> },
    { key: "attempt", header: "Attempt", align: "right", optional: true, cell: task => <Count value={task.attempt} warn={task.failures > 0} /> },
    { key: "runAt", header: "Runs", cell: task => task.state === "active" ? (task.progress ? <ProgressBar progress={task.progress} compact /> : <span className="tone-text-accent">now</span>) : task.state === "suspended" ? <span className="muted">when released</span> : <When at={task.runAt} /> },
    { key: "created", header: "Pushed", optional: true, cell: task => <When at={task.createdAt} /> },
    { key: "detail", header: "Last error or reference", className: "wrap", optional: true, cell: task => <TaskDetail task={task} /> },
  ];
  if (canMutate) {
    columns.push({
      key: "actions",
      header: <span className="sr-only">Actions</span>,
      className: "actions-cell",
      cell: task => {
        const items: MenuItem[] = [];
        if (task.state === "suspended") items.push({ label: "Release", icon: "play", onSelect: () => void operations.release(topic.name, [task.id]) });
        if (task.state === "scheduled" || task.state === "retrying") items.push({ label: "Run now", icon: "bolt", onSelect: () => void operations.runNow(topic.name, [task.id]) });
        if (task.state === "dead_letter") {
          items.push({ label: "Revive", icon: "refresh", onSelect: () => void operations.revive(topic.name, [task.id]) });
          items.push({ label: "Discard…", danger: true, onSelect: () => void operations.discard(topic.name, [task.id]) });
        }
        if (task.state !== "active") items.push({ label: "Cancel…", danger: true, separated: items.length > 0, onSelect: () => void operations.cancel(topic.name, [task.id]) });
        else if (!task.cancelRequestedAt) items.push({ label: "Stop and cancel…", danger: true, onSelect: () => void operations.cancel(topic.name, [task.id], true) });
        return <Menu items={items} label={`Actions on task ${task.id}`} />;
      },
    });
  }
  return (
    <Card flush>
      <div className="toolbar">
        <Segmented
          label="State"
          value={state}
          onChange={value => { setState(value); setCursors([0]); }}
          options={[{ value: "all", label: "All" }, ...STATES.map(each => ({ value: each, label: stateLabel(each), count: countOf(each) || null, tone: stateTone(each) }))]}
        />
        <SearchBar fields={QUEUE_FIELDS} value={search} onSearch={value => { setSearch(value); setCursors([0]); }}
          extra={
            <button type="button" className="btn small ghost" onClick={() => void page.refetch()} title="Read the list again">
              <Icon name="refresh" size={13} /> Refresh
            </button>
          }
        />
      </div>
      <div className="summary-line muted">
        Read when you open it, by task id; refresh to read it again. A search by state alone reads the topic's backlog.
        {page.isFetching ? <Spinner /> : null}
      </div>
      {page.error ? <Notice tone="bad">{page.error.message}</Notice> : null}
      {page.isLoading ? <Loading /> : (
        <Table
          columns={columns}
          rows={tasks}
          rowKey={task => task.id}
          rowHref={task => taskHref(task.id)}
          empty={<Empty icon="inbox" title={cursors.length > 1 ? "No more tasks." : state !== "all" || search.text ? "No unfinished task matches." : "The queue is empty."} />}
        />
      )}
      <Pager
        page={cursors.length}
        hasPrevious={cursors.length > 1}
        hasNext={page.data?.next !== null && page.data?.next !== undefined}
        onFirst={() => setCursors([0])}
        onPrevious={() => setCursors(cursors.slice(0, -1))}
        onNext={() => page.data?.next && setCursors([...cursors, page.data.next])}
        label="lowest id first"
      />
    </Card>
  );
}

// --- Dead letters ------------------------------------------------------------------------------

function DeadLettersTab({ topic, canMutate }: { topic: string; canMutate: boolean }) {
  const operations = useOperations();
  const [search, setSearch] = useState<{ field: string; text: string }>({ field: "error", text: "" });
  const [cursors, setCursors] = useState<number[]>([0]);
  const [selected, setSelected] = useState<Set<number>>(new Set());
  const filter = search.text ? { [search.field]: search.text } : null;
  const after = cursors[cursors.length - 1] ?? 0;
  const page = useDeadLetters(topic, filter ?? {}, after);
  const letters = page.data?.deadLetters ?? [];
  const visible = letters.filter(letter => selected.has(letter.id)).map(letter => letter.id);
  const all = letters.length > 0 && visible.length === letters.length;
  const toggle = (id: number) => setSelected(current => {
    const next = new Set(current);
    if (next.has(id)) next.delete(id);
    else next.add(id);
    return next;
  });
  const done = () => setSelected(new Set());

  const columns: Column<Task>[] = [];
  if (canMutate) {
    columns.push({
      key: "select",
      header: <input type="checkbox" aria-label="Select every dead letter on this page" checked={all} disabled={!letters.length}
        onChange={() => setSelected(all ? new Set() : new Set(letters.map(letter => letter.id)))} />,
      className: "check-cell",
      cell: task => <input type="checkbox" aria-label={`Select task ${task.id}`} checked={selected.has(task.id)} onChange={() => toggle(task.id)} />,
    });
  }
  columns.push(
    { key: "id", header: "Task", cell: task => <a href={taskHref(task.id)} className="mono">#{task.id}</a> },
    { key: "identifier", header: "Identifier", className: "wrap", cell: task => <code className="mono">{task.identifier}</code> },
    { key: "attempts", header: "Attempts", align: "right", cell: task => <Count value={task.attempt} /> },
    { key: "failed", header: "First failed", optional: true, cell: task => <When at={task.firstFailedAt} /> },
    { key: "error", header: "Error", className: "wrap", cell: task => <TaskDetail task={task} /> },
  );
  if (canMutate) {
    columns.push({
      key: "actions",
      header: <span className="sr-only">Actions</span>,
      className: "actions-cell",
      cell: task => (
        <span className="row-actions">
          <button type="button" className="btn small" onClick={() => void operations.revive(topic, [task.id])}>Revive</button>
          <Menu label={`More on task ${task.id}`} items={[
            { label: "Discard…", danger: true, onSelect: () => void operations.discard(topic, [task.id]) },
          ]} />
        </span>
      ),
    });
  }
  return (
    <Card flush>
      <div className="toolbar">
        <SearchBar
          fields={[{ value: "error", label: "Error" }, { value: "identifier", label: "Identifier" }]}
          value={search}
          onSearch={value => { setSearch(value); setCursors([0]); done(); }}
        />
        {canMutate ? (
          <div className="toolbar-actions">
            {visible.length ? (
              <>
                <span className="muted small">{visible.length} selected</span>
                <button type="button" className="btn small primary" onClick={() => void operations.revive(topic, visible).then(done)}>Revive selected</button>
                <button type="button" className="btn small danger" onClick={() => void operations.discard(topic, visible).then(done)}>Discard selected…</button>
              </>
            ) : letters.length ? (
              <>
                <button type="button" className="btn small" onClick={() => void operations.reviveMatching(topic, filter)}>{filter ? "Revive matching…" : "Revive all…"}</button>
                <button type="button" className="btn small danger" onClick={() => void operations.discardMatching(topic, filter)}>{filter ? "Discard matching…" : "Discard all…"}</button>
              </>
            ) : null}
          </div>
        ) : null}
      </div>
      {page.error ? <Notice tone="bad">{page.error.message}</Notice> : null}
      {page.isLoading ? <Loading /> : (
        <Table
          columns={columns}
          rows={letters}
          rowKey={task => task.id}
          rowHref={task => taskHref(task.id)}
          rowClass={task => (selected.has(task.id) ? "selected" : null)}
          empty={<Empty icon="checkCircle" title={filter ? "No dead letter matches." : cursors.length > 1 ? "No more dead letters." : "No dead letters."}>{filter ? null : "A task that runs out of attempts waits here for an operator."}</Empty>}
        />
      )}
      <Pager
        page={cursors.length}
        hasPrevious={cursors.length > 1}
        hasNext={page.data?.next !== null && page.data?.next !== undefined}
        onFirst={() => { setCursors([0]); done(); }}
        onPrevious={() => { setCursors(cursors.slice(0, -1)); done(); }}
        onNext={() => { if (page.data?.next) { setCursors([...cursors, page.data.next]); done(); } }}
        label="lowest id first"
      />
    </Card>
  );
}

// --- Settings ----------------------------------------------------------------------------------

export const SOURCES: Record<string, { label: string; tone: "neutral" | "info" | "ok" | "warn"; hint: string }> = {
  "default": { label: "default", tone: "neutral", hint: "the library's default" },
  "global-defaults": { label: "global", tone: "info", hint: "TaskGlobals" },
  "module-defaults": { label: "module", tone: "info", hint: "the module's defaults" },
  "topic": { label: "topic", tone: "ok", hint: "the topic's code" },
  "code": { label: "code", tone: "ok", hint: "the builder" },
  "override": { label: "override", tone: "warn", hint: "a pgtasks.* property" },
};

export function SettingsTable({ settings, empty }: { settings: Record<string, Setting> | undefined; empty: string }) {
  const rows = Object.entries(settings ?? {}).map(([key, setting]) => ({ key, ...setting }));
  return (
    <Table
      columns={[
        { key: "key", header: "Setting", cell: row => <code className="mono">{row.key}</code> },
        { key: "value", header: "Value", className: "wrap", cell: row => <code className="mono strong">{row.value}</code> },
        {
          key: "source",
          header: "From",
          cell: row => {
            const source = SOURCES[row.source] ?? { label: row.source, tone: "neutral" as const, hint: row.source };
            return <Badge tone={source.tone} dot={false} title={source.hint}>{source.label}</Badge>;
          },
        },
      ]}
      rows={rows}
      rowKey={row => row.key}
      rowClass={row => (row.source === "default" ? "row-quiet" : null)}
      empty={<Empty icon="sliders" title={empty} />}
    />
  );
}

function SettingsTab({ settings }: { settings: Record<string, Setting> | undefined }) {
  return (
    <Card flush footer={<span className="muted small">Where each came from: the library's default, TaskGlobals, the module's defaults, the topic's code, or a <code className="mono">pgtasks.topics.*</code> override.</span>}>
      <SettingsTable settings={settings} empty="This node doesn't run the topic, so it doesn't know its settings." />
    </Card>
  );
}

