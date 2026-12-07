import { useLive } from "../app/live";
import { useOperations } from "../app/operations";
import { href, topicHref } from "../app/router";
import { hasView } from "../app/views";
import { useExtension, useOverview } from "../api/queries";
import type { CellValue, ExtensionView, ViewAction, ViewRow } from "../api/types";
import { Icon } from "../components/Icon";
import { Menu, type MenuItem } from "../components/Menu";
import { Table, type Column } from "../components/Table";
import { When } from "../components/Time";
import { ViewTable } from "../components/ViewTable";
import { Badge, Card, CopyButton, Dot, Empty, Loading, Notice, PageHeader } from "../components/ui";
import { ageMs, compact, plural, type Tone } from "../lib/format";

/** A feed, from the rows of its partitions in the feeds view. */
export interface FeedGroup {
  name: string;
  topic: string;
  source: string | null;
  into: string[];
  partitions: ViewRow[];
  failing: ViewRow[];
  failingSince: string | null;
  paused: number;
  lag: number | null;
  moved: string | null;
  feedPaused: boolean;
}

const text = (value: CellValue | undefined): string | null => (value === null || value === undefined ? null : String(value));

export function groupFeeds(rows: ViewRow[]): FeedGroup[] {
  const groups = new Map<string, FeedGroup>();
  for (const row of rows) {
    const name = String(row.values.feed);
    let group = groups.get(name);
    if (!group) {
      const into = row.values.into;
      group = {
        name,
        topic: text(row.values.topic) ?? "feed." + name,
        source: text(row.values.source),
        into: Array.isArray(into) ? into.map(String) : into ? [String(into)] : [],
        partitions: [],
        failing: [],
        failingSince: null,
        paused: 0,
        lag: null,
        moved: null,
        feedPaused: false,
      };
      groups.set(name, group);
    }
    group.partitions.push(row);
    const failing = text(row.values.failing);
    if (failing) {
      group.failing.push(row);
      group.failingSince = !group.failingSince || failing < group.failingSince ? failing : group.failingSince;
    }
    if (row.values.paused === true) {
      group.paused++;
    }
    if (typeof row.values.lag === "number") {
      group.lag = (group.lag ?? 0) + row.values.lag;
    }
    const moved = text(row.values.moved);
    if (moved && (!group.moved || moved > group.moved)) {
      group.moved = moved;
    }
    if (row.actions.includes("resume-feed")) {
      group.feedPaused = true;
    }
  }
  return [...groups.values()].sort((a, b) => a.name.localeCompare(b.name));
}

export function feedStatus(feed: FeedGroup): { tone: Tone; label: string } {
  if (feed.failing.length) {
    return { tone: "bad", label: "failing" };
  }
  if (feed.feedPaused || feed.paused === feed.partitions.length) {
    return { tone: "warn", label: "paused" };
  }
  if (feed.paused) {
    return { tone: "warn", label: `${feed.paused} paused` };
  }
  if (feed.lag) {
    return { tone: "info", label: `${compact(feed.lag)} behind` };
  }
  return { tone: "ok", label: "caught up" };
}

function partitionStatus(row: ViewRow): { tone: Tone; label: string } {
  if (row.values.failing) {
    return { tone: "bad", label: "failing" };
  }
  if (row.values.paused === true) {
    return { tone: "warn", label: "paused" };
  }
  switch (row.values.poll) {
    case "active":
      return { tone: "accent", label: "reading" };
    case "ready":
      return { tone: "info", label: "due" };
    case "scheduled":
      return { tone: "ok", label: "waiting" };
    case "retrying":
      return { tone: "warn", label: "retrying" };
    case "suspended":
      return { tone: "warn", label: "paused" };
    case "dead_letter":
      return { tone: "bad", label: "dead letter" };
    default:
      return { tone: "neutral", label: "not seeded" };
  }
}

/** When a partition is read next; a time gone by means it is due. */
function NextRead({ at }: { at: string | null }) {
  const { now } = useLive();
  const ms = ageMs(at, now);
  if (ms !== null && ms > 0) {
    return <span className="tone-text-info">due</span>;
  }
  return <When at={at} />;
}

/** Source → read topic → the topics the feed pushes into: where a feed is and where its entries go. */
function Pipeline({ feed }: { feed: FeedGroup }) {
  return (
    <div className="pipeline" aria-label="Where the feed reads and pushes">
      <div className="pipe-step">
        <span className="pipe-label">Reads</span>
        <code className="mono">{feed.source ?? "a source"}</code>
        <span className="pipe-sub">{plural(feed.partitions.length, "partition")}</span>
      </div>
      <Icon name="arrowRight" className="pipe-arrow" />
      <div className="pipe-step">
        <span className="pipe-label">Through</span>
        <a href={topicHref(feed.topic)} className="mono">{feed.topic}</a>
        <span className="pipe-sub">one read task per partition</span>
      </div>
      <Icon name="arrowRight" className="pipe-arrow" />
      <div className="pipe-step">
        <span className="pipe-label">Pushes into</span>
        {feed.into.length ? (
          <span className="pipe-targets">
            {feed.into.map(topic => <a key={topic} href={topicHref(topic)} className="mono">{topic}</a>)}
          </span>
        ) : <span className="muted">topics chosen per entry</span>}
        <span className="pipe-sub">as tasks, in the commit that moves the cursor</span>
      </div>
    </div>
  );
}

function FeedCard({ feed, view, replays, history, canMutate }: {
  feed: FeedGroup;
  view: ExtensionView;
  replays: ViewRow[];
  history: ViewRow[];
  canMutate: boolean;
}) {
  const operations = useOperations();
  const actions = new Map((view.actions ?? []).map(action => [action.name, action]));
  const status = feedStatus(feed);
  const first = feed.partitions[0];
  const feedAction = (name: string) => (first && first.actions.includes(name) ? actions.get(name) : undefined);
  const run = (action: ViewAction | undefined, row: ViewRow | undefined, what: string) => {
    if (action && row) {
      void operations.extensionAction(view.name, action, { key: row.key }, what);
    }
  };
  const feedLevel = new Set(["pause-feed", "resume-feed", "read-now", "seek-feed-time"]);
  const partitionItems = (row: ViewRow): MenuItem[] => row.actions
    .filter(name => !feedLevel.has(name))
    .map(name => actions.get(name))
    .filter((action): action is ViewAction => Boolean(action))
    .map(action => ({
      label: action.label + (action.parameters?.length || action.confirm ? "…" : ""),
      icon: action.name === "pause" ? "pause" : action.name === "resume" ? "play" : undefined,
      danger: action.name === "beginning" || action.name === "latest",
      onSelect: () => run(action, row, `${feed.name}/${String(row.values.partition)}`),
    }));

  const columns: Column<ViewRow>[] = [
    {
      key: "partition",
      header: "Partition",
      cell: row => {
        const state = partitionStatus(row);
        return (
          <span className="topic-cell">
            <Dot tone={state.tone} title={state.label} />
            <code className="mono">{String(row.values.partition)}</code>
          </span>
        );
      },
    },
    { key: "state", header: "State", cell: row => <Badge tone={partitionStatus(row).tone}>{partitionStatus(row).label}</Badge> },
    {
      key: "cursor",
      header: "Cursor",
      cell: row => row.values.cursor === undefined || row.values.cursor === null ? <span className="muted">from the beginning</span> : (
        <span className="cursor">
          <code className="mono" title={String(row.values.cursor)}>{String(row.values.cursor)}</code>
          <CopyButton text={String(row.values.cursor)} label="Copy cursor" />
        </span>
      ),
    },
    {
      key: "lag",
      header: "Behind",
      align: "right",
      cell: row => typeof row.values.lag === "number" ? <span className={row.values.lag ? "" : "muted"}>{row.values.lag.toLocaleString()}</span> : <span className="muted">—</span>,
    },
    { key: "moved", header: "Cursor moved", cell: row => <When at={text(row.values.moved)} empty="never" /> },
    {
      key: "next",
      header: "Next read",
      optional: true,
      cell: row => row.values.poll === "active" ? <span className="tone-text-accent">reading now</span>
        : row.values.paused === true ? <span className="muted">when resumed</span>
        : <NextRead at={text(row.values.next)} />,
    },
    {
      key: "failing",
      header: "Failing",
      cell: row => row.values.failing ? (
        <span className="tone-text-bad">
          {plural(Number(row.values.failures ?? 0), "failure")}, since <When at={text(row.values.failing)} />
        </span>
      ) : <span className="muted">—</span>,
    },
  ];
  if (canMutate) {
    columns.push({ key: "actions", header: <span className="sr-only">Actions</span>, className: "actions-cell", cell: row => <Menu items={partitionItems(row)} label={`Actions on partition ${String(row.values.partition)}`} /> });
  }

  const pause = feedAction("pause-feed");
  const resume = feedAction("resume-feed");
  const readNow = feedAction("read-now");
  const seekTime = feedAction("seek-feed-time");
  return (
    <section className="card feed-card" id={"feed-" + feed.name}>
      <header className="card-head">
        <h2 className="card-title">
          <Dot tone={status.tone} title={status.label} pulse={status.tone === "bad"} />
          <a href={href("feeds", feed.name)}>{feed.name}</a>
        </h2>
        <div className="card-meta">
          <Badge tone={status.tone}>{status.label}</Badge>
        </div>
        {canMutate ? (
          <div className="card-actions">
            {readNow ? (
              <button type="button" className="btn small" onClick={() => run(readNow, first, feed.name)}>
                <Icon name="refresh" size={14} /> Read now
              </button>
            ) : null}
            {resume ? (
              <button type="button" className="btn small" onClick={() => run(resume, first, feed.name)}>
                <Icon name="play" size={14} /> Resume feed
              </button>
            ) : pause ? (
              <button type="button" className="btn small" onClick={() => run(pause, first, feed.name)}>
                <Icon name="pause" size={14} /> Pause feed…
              </button>
            ) : null}
            {seekTime ? <Menu items={[{ label: "Seek every partition to a time…", onSelect: () => run(seekTime, first, feed.name) }]} label={`More on ${feed.name}`} /> : null}
          </div>
        ) : null}
      </header>
      <div className="card-body">
        <Pipeline feed={feed} />
        <div className="feed-facts">
          <span><span className="muted">Behind</span> <strong>{feed.lag === null ? "—" : compact(feed.lag)}</strong></span>
          <span><span className="muted">Cursor moved</span> <strong><When at={feed.moved} empty="never" /></strong></span>
          <span><span className="muted">Partitions</span> <strong>{feed.partitions.length}</strong>{feed.paused ? <span className="muted"> ({feed.paused} paused)</span> : null}</span>
          {feed.failing.length ? <span className="tone-text-bad"><strong>{plural(feed.failing.length, "partition")} failing</strong></span> : null}
        </div>
      </div>
      <div className="card-flush">
        <Table columns={columns} rows={feed.partitions} rowKey={row => row.key} rowClass={row => (row.values.failing ? "row-bad" : null)} dense />
      </div>
      {replays.length ? (
        <div className="card-section">
          <h3 className="section-title"><Icon name="history" size={14} /> Replays running</h3>
          <ReplayList rows={replays} />
        </div>
      ) : null}
      {history.length ? (
        <details className="card-section history">
          <summary>
            <Icon name="chevronRight" size={14} /> What operators did <span className="muted">({history.length}, last 30 days)</span>
          </summary>
          <ul className="history-list">
            {history.slice(0, 20).map(row => (
              <li key={row.key}>
                <When at={text(row.values.at)} />
                <strong>{String(row.values.action)}</strong>
                {row.values.partition ? <code className="mono">{String(row.values.partition)}</code> : null}
                {row.values.detail ? <span className="muted mono">{String(row.values.detail)}</span> : null}
              </li>
            ))}
          </ul>
        </details>
      ) : null}
    </section>
  );
}

function ReplayList({ rows }: { rows: ViewRow[] }) {
  const replays = useExtension("feed-replays");
  if (!replays.data) {
    return null;
  }
  return <ViewTable view={{ ...replays.data, rows }} hide={["feed"]} />;
}

export function FeedsPage({ feed: only }: { feed: string | null }) {
  const overview = useOverview();
  const view = useExtension("feeds", hasView(overview.data, "feeds"));
  const replays = useExtension("feed-replays", hasView(overview.data, "feed-replays"));
  const history = useExtension("feed-history", hasView(overview.data, "feed-history"));
  if (overview.data && !hasView(overview.data, "feeds")) {
    return <Notice tone="info">No feeds here: this node has no <code className="mono">pgtasks-feed</code> extension installed.</Notice>;
  }
  if (view.isLoading || !view.data) {
    return view.error ? <Notice tone="bad">{view.error.message}</Notice> : <Loading />;
  }
  if (view.data.error) {
    return <Notice tone="warn">The feeds view failed: <code className="mono">{view.data.error}</code></Notice>;
  }
  const feeds = groupFeeds(view.data.rows ?? []).filter(feed => !only || feed.name === only);
  const canMutate = overview.data?.canMutate !== false;
  return (
    <>
      <PageHeader
        crumbs={only ? [{ label: "Feeds", href: href("feeds") }] : undefined}
        title={only ?? "Feeds"}
        subtitle={only ? null : <>A feed reads a source and pushes each entry as a task into its topics. Each partition is read by one node at a time, and its cursor moves in the same commit as the tasks it pushes. {view.data.note ? null : null}</>}
      />
      {!feeds.length ? (
        <Card>
          <Empty icon="feed" title={only ? `No feed ${only} on this node.` : "No feed has a partition yet."}>
            {only ? <a href={href("feeds")}>All feeds</a> : "The keeper seeds each feed's partitions within a minute of start."}
          </Empty>
        </Card>
      ) : null}
      {feeds.map(feed => (
        <FeedCard
          key={feed.name}
          feed={feed}
          view={view.data!}
          canMutate={canMutate}
          replays={(replays.data?.rows ?? []).filter(row => row.values.feed === feed.name)}
          history={(history.data?.rows ?? []).filter(row => row.values.feed === feed.name)}
        />
      ))}
    </>
  );
}

/** The feeds in brief, for the overview. */
export function FeedSummary({ rows }: { rows: ViewRow[] }) {
  const feeds = groupFeeds(rows);
  return (
    <Card title="Feeds" icon="feed" meta={<span className="muted">{plural(feeds.length, "feed")}</span>} actions={<a className="btn small ghost" href={href("feeds")}>All feeds <Icon name="arrowRight" size={13} /></a>}>
      {feeds.length ? (
        <ul className="mini-list">
          {feeds.map(feed => {
            const status = feedStatus(feed);
            return (
              <li key={feed.name}>
                <Dot tone={status.tone} title={status.label} />
                <a className="mini-name" href={href("feeds", feed.name)}>{feed.name}</a>
                <span className="mini-flow">
                  <Icon name="arrowRight" size={12} />
                  {feed.into.length ? feed.into.map(topic => <a key={topic} href={topicHref(topic)} className="mono">{topic}</a>) : <span className="muted">per entry</span>}
                </span>
                <span className="mini-meta">{status.label}</span>
              </li>
            );
          })}
        </ul>
      ) : <Empty icon="feed" title="No partitions yet." />}
    </Card>
  );
}
