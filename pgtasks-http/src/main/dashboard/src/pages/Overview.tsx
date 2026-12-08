import type { ReactNode } from "react";
import { useLive } from "../app/live";
import { href, topicHref } from "../app/router";
import { hasView, isInternal } from "../app/views";
import { useExtension, useOverview } from "../api/queries";
import type { Overview, ViewRow } from "../api/types";
import { Icon, type IconName } from "../components/Icon";
import { Since, When } from "../components/Time";
import { TopicTable } from "../components/TopicTable";
import { Card, cx, Dot, Loading, PageHeader, Stat } from "../components/ui";
import { ageMs, compact, failingNotDead, plural, type Tone } from "../lib/format";
import { FeedSummary, groupFeeds } from "./Feeds";

interface Attention {
  tone: Tone;
  icon: IconName;
  text: ReactNode;
  href?: string;
}

/** What an operator should look at, worst first. */
function attention(data: Overview, feeds: ViewRow[], now: number): Attention[] {
  const items: Attention[] = [];
  const topics = data.topics;
  for (const topic of topics.filter(each => each.queue?.deadLetters)) {
    items.push({
      tone: "bad",
      icon: "skull",
      text: <><strong>{topic.name}</strong> has {plural(topic.queue!.deadLetters, "dead letter")}</>,
      href: topicHref(topic.name, "dead-letters"),
    });
  }
  for (const feed of groupFeeds(feeds).filter(each => each.failing.length)) {
    items.push({
      tone: "bad",
      icon: "feed",
      text: <>Feed <strong>{feed.name}</strong> can't read {feed.failing.length === feed.partitions.length ? "any partition" : plural(feed.failing.length, "partition")}{feed.failingSince ? <>, failing for <Since at={feed.failingSince} /></> : null}</>,
      href: href("feeds", feed.name),
    });
  }
  for (const topic of topics.filter(each => failingNotDead(each.queue))) {
    const queue = topic.queue!;
    items.push({
      tone: "warn",
      icon: "alert",
      text: <><strong>{topic.name}</strong>: {plural(failingNotDead(queue), "task")} failing{!queue.deadLetters && queue.oldestFailingAt ? <> for <Since at={queue.oldestFailingAt} /></> : null}, and will retry</>,
      href: topicHref(topic.name, "queue"),
    });
  }
  for (const topic of topics) {
    for (const [view, state] of Object.entries(topic.extensions ?? {})) {
      if (state.status && view !== "outcome-history") {
        items.push({ tone: "warn", icon: "bolt", text: <><strong>{topic.name}</strong>: {state.status}</>, href: topicHref(topic.name) });
      }
    }
  }
  for (const topic of topics.filter(each => each.pausedAt)) {
    items.push({ tone: "warn", icon: "pause", text: <><strong>{topic.name}</strong> is paused, since <When at={topic.pausedAt} /></>, href: topicHref(topic.name) });
  }
  for (const feed of groupFeeds(feeds).filter(each => each.paused === each.partitions.length && !each.failing.length)) {
    items.push({ tone: "warn", icon: "pause", text: <>Feed <strong>{feed.name}</strong> is paused</>, href: href("feeds", feed.name) });
  }
  for (const held of data.node?.held ?? []) {
    items.push({
      tone: "info",
      icon: "pause",
      text: <><strong>{held.topic}</strong> is held back on this node by {held.gate}{held.reason ? ` (${held.reason})` : ""} for <Since at={held.since} />; its tasks wait</>,
      href: topicHref(held.topic),
    });
  }
  for (const job of data.node?.failingJobs ?? []) {
    items.push({
      tone: "warn",
      icon: "alert",
      text: <>The <strong>{job.name}</strong> job failed {job.failuresInARow === 1 ? "its last run" : `its last ${job.failuresInARow} runs`}{job.lastError ? <>: <code className="mono">{job.lastError}</code></> : null}</>,
      href: href("nodes"),
    });
  }
  const term = (data.node?.leaseTermSeconds ?? 60) * 1000;
  for (const node of data.nodes.filter(each => (ageMs(each.heartbeatAt, now) ?? 0) > term)) {
    items.push({ tone: "warn", icon: "server", text: <>Node <strong>{node.name}</strong> hasn't beaten for <Since at={node.heartbeatAt} /></>, href: href("nodes") });
  }
  for (const view of data.extensions.filter(each => each.error)) {
    items.push({ tone: "warn", icon: "puzzle", text: <>The <strong>{view.title}</strong> view failed: <code className="mono">{view.error}</code></>, href: href("views", view.name) });
  }
  const counted = topics.map(topic => topic.queue?.countedAt).filter((at): at is string => Boolean(at)).sort()[0];
  if (counted && (ageMs(counted, now) ?? 0) > 3 * 60_000) {
    items.push({ tone: "warn", icon: "clock", text: <>The counts are <Since at={counted} /> old: is any node running housekeeping?</>, href: href("nodes") });
  }
  return items;
}

export function OverviewPage() {
  const { data, isLoading } = useOverview();
  const { now, showInternal, setShowInternal } = useLive();
  const feeds = useExtension("feeds", hasView(data, "feeds"));
  if (isLoading || !data) {
    return <Loading />;
  }
  const all = data.topics;
  const internal = all.filter(isInternal);
  const topics = showInternal ? all : all.filter(topic => !isInternal(topic));
  const sum = (key: "ready" | "active" | "scheduled" | "retrying" | "suspended" | "failing" | "deadLetters") =>
    topics.reduce((total, topic) => total + (topic.queue?.[key] ?? 0), 0);
  const oldest = topics.map(topic => topic.queue?.oldestReadyAt).filter((at): at is string => Boolean(at)).sort()[0];
  const counted = all.map(topic => topic.queue?.countedAt).filter((at): at is string => Boolean(at)).sort()[0];
  const items = attention(data, feeds.data?.rows ?? [], now);
  const dead = sum("deadLetters");
  const failing = topics.reduce((total, topic) => total + failingNotDead(topic.queue), 0);
  return (
    <>
      <PageHeader
        title="Overview"
        subtitle={counted ? <>Queue counts from the housekeeping leader's snapshot, taken <When at={counted} />.</> : "No counts yet: the housekeeping leader takes them every minute."}
      />
      <Health items={items} />
      <div className="stats">
        <Stat label="Ready" value={compact(sum("ready"))} hint={oldest ? <>oldest waits <Since at={oldest} /></> : "nothing waiting"} />
        <Stat label="Active" value={compact(sum("active"))} hint="running now" />
        <Stat label="Scheduled" value={compact(sum("scheduled") + sum("suspended"))} hint={sum("suspended") ? `${compact(sum("suspended"))} suspended` : "delayed to a time"} />
        <Stat label="Retrying" value={compact(sum("retrying"))} tone={sum("retrying") ? "warn" : undefined} hint="backing off" />
        <Stat label="Failing" value={compact(failing)} tone={failing ? "warn" : undefined} hint="last run failed, will retry" />
        <Stat label="Dead letters" value={compact(dead)} tone={dead ? "bad" : undefined} hint={dead ? "need an operator" : "none"} />
      </div>
      <Card
        title="Topics"
        icon="topics"
        meta={<span className="muted">{plural(topics.length, "topic")}</span>}
        actions={internal.length ? (
          <label className="switch" title="Topics an extension registered, such as a feed's reads or a workflow's runs">
            <input type="checkbox" checked={showInternal} onChange={event => setShowInternal(event.target.checked)} />
            <span>Show {internal.length} internal</span>
          </label>
        ) : null}
        flush
      >
        <TopicTable topics={topics} />
      </Card>
      <div className="grid-2">
        {hasView(data, "feeds") ? <FeedSummary rows={feeds.data?.rows ?? []} /> : null}
        <NodesSummary data={data} />
      </div>
    </>
  );
}

function Health({ items }: { items: Attention[] }) {
  if (!items.length) {
    return (
      <div className="health ok">
        <Icon name="checkCircle" size={20} />
        <div>
          <strong>All clear.</strong> No dead letters, nothing failing, every feed reading.
        </div>
      </div>
    );
  }
  const worst: Tone = items.some(item => item.tone === "bad") ? "bad" : items.some(item => item.tone === "warn") ? "warn" : "info";
  return (
    <section className={cx("attention", "tone-" + worst)} aria-label="Needs attention">
      <h2 className="attention-title">
        <Icon name={worst === "bad" ? "xCircle" : "alert"} /> Needs attention
        <span className="attention-count">{items.length}</span>
      </h2>
      <ul>
        {items.map((item, index) => (
          <li key={index} className={"tone-" + item.tone}>
            <Icon name={item.icon} size={15} />
            <span className="attention-text">{item.text}</span>
            {item.href ? (
              <a className="attention-go" href={item.href}>
                Look <Icon name="arrowRight" size={13} />
              </a>
            ) : null}
          </li>
        ))}
      </ul>
    </section>
  );
}

function NodesSummary({ data }: { data: Overview }) {
  const { now } = useLive();
  const term = (data.node?.leaseTermSeconds ?? 60) * 1000;
  return (
    <Card title="Nodes" icon="server" meta={<span className="muted">{plural(data.nodes.length, "node")}</span>} actions={<a className="btn small ghost" href={href("nodes")}>All nodes <Icon name="arrowRight" size={13} /></a>}>
      <ul className="mini-list">
        {data.nodes.slice(0, 6).map(node => {
          const late = (ageMs(node.heartbeatAt, now) ?? 0) > term;
          return (
            <li key={node.id}>
              <Dot tone={late ? "warn" : "ok"} title={late ? "heartbeat late" : "beating"} />
              <span className="mini-name">{node.name} <span className="muted">#{node.id}</span></span>
              {data.node && node.id === data.node.id ? <span className="muted small">this node</span> : null}
              <span className="mini-meta">{node.leases.includes("housekeeping") ? "leader · " : ""}beat <When at={node.heartbeatAt} /></span>
            </li>
          );
        })}
      </ul>
    </Card>
  );
}
