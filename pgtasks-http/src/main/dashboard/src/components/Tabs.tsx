import type { ReactNode } from "react";
import { cx } from "./ui";

export interface TabItem {
  id: string;
  label: ReactNode;
  href: string;
  count?: number | null;
  tone?: "bad" | "warn";
}

/** Tabs that are links, so each tab has its own address. */
export function Tabs({ tabs, active, label }: { tabs: TabItem[]; active: string; label: string }) {
  return (
    <nav className="tabs" aria-label={label}>
      {tabs.map(tab => (
        <a key={tab.id} href={tab.href} className={cx("tab", tab.id === active && "on")} aria-current={tab.id === active ? "page" : undefined}>
          {tab.label}
          {tab.count ? <span className={cx("tab-count", tab.tone && "tone-" + tab.tone)}>{tab.count.toLocaleString()}</span> : null}
        </a>
      ))}
    </nav>
  );
}
