import { useState, type ReactNode } from "react";
import { HIDDEN, stateLabel, stateTone, type Tone } from "../lib/format";
import { Icon, type IconName } from "./Icon";

export function cx(...names: (string | false | null | undefined)[]): string {
  return names.filter(Boolean).join(" ");
}

export function Badge({ tone = "neutral", children, title, dot = true }: { tone?: Tone; children: ReactNode; title?: string; dot?: boolean }) {
  return (
    <span className={cx("badge", "tone-" + tone)} title={title}>
      {dot ? <span className="badge-dot" aria-hidden="true" /> : null}
      {children}
    </span>
  );
}

/** A task's state or outcome as a badge. */
export function StateBadge({ state }: { state: string }) {
  return <Badge tone={stateTone(state)}>{stateLabel(state)}</Badge>;
}

export function Dot({ tone, pulse, title }: { tone: Tone; pulse?: boolean; title?: string }) {
  return <span className={cx("dot", "tone-" + tone, pulse && "pulse")} title={title} role={title ? "img" : undefined} aria-label={title} />;
}

export function Card({ title, icon, meta, actions, children, footer, className, flush }: {
  title?: ReactNode;
  icon?: IconName;
  meta?: ReactNode;
  actions?: ReactNode;
  children?: ReactNode;
  footer?: ReactNode;
  className?: string;
  /** No padding around the body: for a table. */
  flush?: boolean;
}) {
  return (
    <section className={cx("card", className)}>
      {title || actions ? (
        <header className="card-head">
          {title ? (
            <h2 className="card-title">
              {icon ? <Icon name={icon} /> : null}
              {title}
            </h2>
          ) : null}
          {meta ? <div className="card-meta">{meta}</div> : null}
          {actions ? <div className="card-actions">{actions}</div> : null}
        </header>
      ) : null}
      <div className={flush ? "card-flush" : "card-body"}>{children}</div>
      {footer ? <footer className="card-foot">{footer}</footer> : null}
    </section>
  );
}

export function Stat({ label, value, tone, hint, href }: { label: string; value: ReactNode; tone?: Tone; hint?: ReactNode; href?: string }) {
  const body = (
    <>
      <div className="stat-label">{label}</div>
      <div className="stat-value">{value}</div>
      {hint ? <div className="stat-hint">{hint}</div> : null}
    </>
  );
  return href ? (
    <a className={cx("stat", tone && "tone-" + tone)} href={href}>
      {body}
    </a>
  ) : (
    <div className={cx("stat", tone && "tone-" + tone)}>{body}</div>
  );
}

export function Empty({ icon = "inbox", title, children }: { icon?: IconName; title: ReactNode; children?: ReactNode }) {
  return (
    <div className="empty">
      <Icon name={icon} size={22} />
      <div className="empty-title">{title}</div>
      {children ? <div className="empty-text">{children}</div> : null}
    </div>
  );
}

export function Notice({ tone = "info", icon, children, action }: { tone?: Tone; icon?: IconName; children: ReactNode; action?: ReactNode }) {
  const glyph: IconName = icon ?? (tone === "bad" ? "xCircle" : tone === "warn" ? "alert" : tone === "ok" ? "checkCircle" : "eye");
  return (
    <div className={cx("notice", "tone-" + tone)} role={tone === "bad" ? "alert" : undefined}>
      <Icon name={glyph} />
      <div className="notice-text">{children}</div>
      {action ? <div className="notice-action">{action}</div> : null}
    </div>
  );
}

export function Spinner({ label = "Loading" }: { label?: string }) {
  return <span className="spinner" role="status" aria-label={label} />;
}

export function Loading({ label = "Loading…" }: { label?: string }) {
  return (
    <div className="loading">
      <Spinner />
      <span>{label}</span>
    </div>
  );
}

/** A value the endpoint may hide (show-values): a marker, never the asterisks. */
export function Value({ text, mono }: { text: string | null | undefined; mono?: boolean }) {
  if (text === HIDDEN) {
    return (
      <span className="hidden-value" title="Hidden by management.endpoint.tasks.show-values">
        <Icon name="lock" size={12} /> hidden
      </span>
    );
  }
  if (text === null || text === undefined || text === "") {
    return <span className="muted">—</span>;
  }
  return mono ? <code className="mono">{text}</code> : <>{text}</>;
}

export function CopyButton({ text, label = "Copy" }: { text: string; label?: string }) {
  const [copied, setCopied] = useState(false);
  return (
    <button
      type="button"
      className="btn ghost icon-only small"
      title={copied ? "Copied" : label}
      aria-label={label}
      onClick={event => {
        event.stopPropagation();
        navigator.clipboard?.writeText(text).then(() => {
          setCopied(true);
          setTimeout(() => setCopied(false), 1200);
        }, () => undefined);
      }}
    >
      <Icon name={copied ? "check" : "copy"} size={14} />
    </button>
  );
}

export function Kv({ items }: { items: [ReactNode, ReactNode][] }) {
  return (
    <dl className="kv">
      {items.map(([key, value], index) => (
        <div className="kv-row" key={index}>
          <dt>{key}</dt>
          <dd>{value}</dd>
        </div>
      ))}
    </dl>
  );
}

export function Segmented<T extends string>({ value, options, onChange, label, plain }: {
  value: T;
  options: { value: T; label: ReactNode; count?: number | null; tone?: Tone }[];
  onChange: (value: T) => void;
  label: string;
  /** Labels as written, not capitalized like state names. */
  plain?: boolean;
}) {
  return (
    <div className={cx("segmented", plain && "plain")} role="radiogroup" aria-label={label}>
      {options.map(option => (
        <button
          type="button"
          role="radio"
          aria-checked={option.value === value}
          key={option.value}
          className={cx("segment", option.value === value && "on", option.tone && "tone-" + option.tone)}
          onClick={() => onChange(option.value)}
        >
          {option.label}
          {option.count !== undefined && option.count !== null ? <span className="segment-count">{option.count.toLocaleString()}</span> : null}
        </button>
      ))}
    </div>
  );
}

export function PageHeader({ crumbs, title, badges, actions, subtitle }: {
  crumbs?: { label: ReactNode; href?: string }[];
  title: ReactNode;
  badges?: ReactNode;
  actions?: ReactNode;
  subtitle?: ReactNode;
}) {
  return (
    <div className="page-header">
      {crumbs && crumbs.length ? (
        <nav className="crumbs" aria-label="Breadcrumb">
          {crumbs.map((crumb, index) => (
            <span key={index} className="crumb">
              {crumb.href ? <a href={crumb.href}>{crumb.label}</a> : crumb.label}
              <Icon name="chevronRight" size={12} />
            </span>
          ))}
        </nav>
      ) : null}
      <div className="page-title-row">
        <h1 className="page-title">{title}</h1>
        {badges ? <div className="page-badges">{badges}</div> : null}
        {actions ? <div className="page-actions">{actions}</div> : null}
      </div>
      {subtitle ? <div className="page-subtitle">{subtitle}</div> : null}
    </div>
  );
}
