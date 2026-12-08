import type { ExtensionView, Overview } from "../api/types";
import { href } from "./router";

/** The first-party views with a page of their own; the rest show as generic tables. */
export const FEED_VIEWS = ["feeds", "feed-replays", "feed-history"];
export const FLOW_VIEWS = ["flows", "flow-runs"];
const OWN_PAGES = new Set([...FEED_VIEWS, ...FLOW_VIEWS]);

export function hasView(overview: Overview | undefined, name: string): boolean {
  return Boolean(overview?.extensions.some(view => view.name === name));
}

export function otherViews(overview: Overview | undefined): ExtensionView[] {
  return (overview?.extensions ?? []).filter(view => !OWN_PAGES.has(view.name));
}

/** Topics an extension registered (a feed's reads, a workflow's runs), which the topic lists leave out unless asked. */
export function isInternal(topic: { owner: string | null }): boolean {
  return topic.owner !== null;
}

export function feedOfTopic(topic: string): string | null {
  return topic.startsWith("feed.") ? topic.slice("feed.".length) : null;
}

export function workflowOfTopic(topic: string): string | null {
  return topic.startsWith("flow.") ? topic.slice("flow.".length) : null;
}

/** Where a view's row opens: a workflow run on its own page, any other row on the generic one. */
export function detailHref(view: string, key: string): string {
  return view === "flow-runs" ? runHref(key) : href("views", view, key);
}

/** A workflow run's page, by its id or as {@code <workflow>/<key>}. */
export function runHref(run: string | number): string {
  return href("workflows", "runs", run);
}
