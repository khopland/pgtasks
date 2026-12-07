import { useMemo, useState } from "react";
import { topicHref } from "../app/router";
import type { Topic } from "../api/types";
import { compact, failingNotDead, todayParts, type Tone } from "../lib/format";
import { Icon } from "./Icon";
import { Count, Table, type Column } from "./Table";
import { Since } from "./Time";
import { Badge, Dot, Empty } from "./ui";

/** How a topic is doing, worst first: dead letters, then failing, then paused. */
export function topicHealth(topic: Topic): { tone: Tone; label: string } {
  const queue = topic.queue;
  if (queue?.deadLetters) {
    return { tone: "bad", label: "has dead letters" };
  }
  if (failingNotDead(queue)) {
    return { tone: "warn", label: "tasks failing" };
  }
  if (topic.pausedAt) {
    return { tone: "warn", label: "paused" };
  }
  if (!topic.processing) {
    return { tone: "neutral", label: "not processed on this node" };
  }
  return { tone: "ok", label: "healthy" };
}

/** What the extensions say about a topic, but the outcome counts, which have a column of their own. */
export function TopicBadges({ topic }: { topic: Topic }) {
  const said = extensionStatuses(topic);
  return (
    <span className="badges">
      {topic.pausedAt ? <Badge tone="warn" title={"Paused on every node since " + new Date(topic.pausedAt).toLocaleString()}>paused</Badge> : null}
      {!topic.processing ? <Badge tone="neutral" title="This node doesn't process it; another may">not here</Badge> : null}
      {said.map(([view, state]) => <Badge key={view} tone="warn" title={`From the ${view} extension`}>{state.status}</Badge>)}
    </span>
  );
}

function extensionStatuses(topic: Topic) {
  return Object.entries(topic.extensions ?? {}).filter(([view, state]) => state.status && view !== "outcome-history");
}

/** Whether {@link TopicBadges} has anything to show. */
function hasBadges(topic: Topic): boolean {
  return Boolean(topic.pausedAt) || !topic.processing || extensionStatuses(topic).length > 0;
}

export function todayOf(topic: Topic): string | null {
  const status = topic.extensions?.["outcome-history"]?.status;
  return status ? status.replace(/ today$/, "") : null;
}

type SortKey = "name" | "ready" | "active" | "waiting" | "failing" | "dead";

/** Topics with their queue counts; a row leads to its topic. */
export function TopicTable({ topics, showModule = true, sortable = false }: { topics: Topic[]; showModule?: boolean; sortable?: boolean }) {
  const [sort, setSort] = useState<{ key: SortKey; down: boolean }>({ key: "name", down: false });
  const today = topics.some(topic => todayOf(topic) !== null);
  const badges = topics.some(hasBadges);
  const sorted = useMemo(() => {
    const value = (topic: Topic): number | string => {
      const queue = topic.queue;
      switch (sort.key) {
        case "name":
          return topic.name;
        case "ready":
          return queue?.ready ?? -1;
        case "active":
          return queue?.active ?? -1;
        case "waiting":
          return (queue?.scheduled ?? 0) + (queue?.retrying ?? 0);
        case "failing":
          return queue ? failingNotDead(queue) : -1;
        case "dead":
          return queue?.deadLetters ?? -1;
      }
    };
    return [...topics].sort((a, b) => {
      const left = value(a);
      const right = value(b);
      const order = typeof left === "string" ? left.localeCompare(String(right)) : left - (right as number);
      return sort.down ? -order : order;
    });
  }, [topics, sort]);

  const header = (key: SortKey, label: string) => sortable ? (
    <button
      type="button"
      className={"sort" + (sort.key === key ? " on" : "")}
      onClick={() => setSort(current => ({ key, down: current.key === key ? !current.down : key !== "name" }))}
      aria-sort={sort.key === key ? (sort.down ? "descending" : "ascending") : undefined}
    >
      {label}
      {sort.key === key ? <Icon name="chevronDown" size={12} className={sort.down ? "" : "flip"} /> : null}
    </button>
  ) : label;

  const columns: Column<Topic>[] = [
    {
      key: "name",
      header: header("name", "Topic"),
      cell: topic => {
        const health = topicHealth(topic);
        return (
          <div className="topic-cell">
            <Dot tone={health.tone} title={health.label} />
            <div>
              <a href={topicHref(topic.name)} className="topic-name">{topic.name}</a>
              {showModule && topic.module ? <div className="sub">{topic.owner ? `registered by ${topic.owner}` : topic.module}</div> : null}
            </div>
          </div>
        );
      },
    },
    { key: "status", header: "Status", cell: topic => <TopicBadges topic={topic} />, optional: true },
    {
      key: "ready",
      header: header("ready", "Ready"),
      align: "right",
      cell: topic => (
        <span className="stacked">
          <Count value={topic.queue?.ready} />
          {topic.queue?.oldestReadyAt ? <span className="sub">waits <Since at={topic.queue.oldestReadyAt} /></span> : null}
        </span>
      ),
    },
    { key: "active", header: header("active", "Active"), align: "right", cell: topic => <Count value={topic.queue?.active} /> },
    {
      key: "waiting",
      header: header("waiting", "Waiting"),
      align: "right",
      optional: true,
      cell: topic => topic.queue ? (
        <span className="stacked" title={`${topic.queue.scheduled} scheduled, ${topic.queue.retrying} retrying, ${topic.queue.suspended} suspended`}>
          <Count value={topic.queue.scheduled + topic.queue.retrying + topic.queue.suspended} />
          {topic.queue.retrying ? <span className="sub tone-text-warn">{compact(topic.queue.retrying)} retrying</span> : null}
        </span>
      ) : <span className="muted">—</span>,
    },
    {
      key: "failing",
      header: header("failing", "Failing"),
      align: "right",
      cell: topic => (
        <span className="stacked">
          <Count value={topic.queue ? failingNotDead(topic.queue) : null} warn />
          {topic.queue && failingNotDead(topic.queue) && !topic.queue.deadLetters && topic.queue.oldestFailingAt
            ? <span className="sub">for <Since at={topic.queue.oldestFailingAt} /></span> : null}
        </span>
      ),
    },
    { key: "dead", header: header("dead", "Dead letters"), align: "right", cell: topic => <Count value={topic.queue?.deadLetters} bad /> },
  ];
  if (today) {
    columns.push({ key: "today", header: "Today", optional: true, cell: topic => <Today text={todayOf(topic)} /> });
  }
  return (
    <Table
      columns={badges ? columns : columns.filter(column => column.key !== "status")}
      rows={sorted}
      rowKey={topic => topic.name}
      rowHref={topic => topicHref(topic.name)}
      empty={<Empty title="No topics here yet." />}
      caption="Topics"
    />
  );
}

/** Today's outcomes from the outcome rollup, as coloured parts. */
export function Today({ text, inline = true }: { text: string | null; inline?: boolean }) {
  if (!text) {
    return <span className="muted">—</span>;
  }
  return (
    <span className={inline ? "today-inline" : "today-parts"}>
      {todayParts(text).map((part, index) => <span key={index} className={"today-part tone-" + part.tone}>{part.text}</span>)}
    </span>
  );
}
