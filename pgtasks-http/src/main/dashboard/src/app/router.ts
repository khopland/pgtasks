import { useSyncExternalStore } from "react";

/** The page's place, from the hash: #/topics/orders/recent → ["topics", "orders", "recent"]. */
export function useRoute(): string[] {
  const hash = useSyncExternalStore(
    listener => {
      window.addEventListener("hashchange", listener);
      return () => window.removeEventListener("hashchange", listener);
    },
    () => location.hash,
  );
  return hash.replace(/^#\/?/, "").split("/").filter(Boolean).map(part => {
    try {
      return decodeURIComponent(part);
    } catch {
      return part;
    }
  });
}

/** A link target inside the page. */
export function href(...parts: (string | number)[]): string {
  return "#/" + parts.map(part => encodeURIComponent(String(part))).join("/");
}

export function go(...parts: (string | number)[]): void {
  location.hash = href(...parts);
}

export const topicHref = (topic: string, tab?: string) => (tab ? href("topics", topic, tab) : href("topics", topic));
export const taskHref = (id: number | string) => href("tasks", id);
