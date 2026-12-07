import { useEffect, useLayoutEffect, useRef, useState, type ReactNode } from "react";
import { createPortal } from "react-dom";
import { Icon, type IconName } from "./Icon";
import { cx } from "./ui";

export interface MenuItem {
  label: ReactNode;
  onSelect: () => void;
  icon?: IconName;
  danger?: boolean;
  disabled?: boolean;
  /** A line above this item. */
  separated?: boolean;
}

/** A button that opens a list of actions, drawn above everything so tables don't clip it. */
export function Menu({ items, label = "More actions", trigger, small = true }: { items: MenuItem[]; label?: string; trigger?: ReactNode; small?: boolean }) {
  const [open, setOpen] = useState(false);
  const [position, setPosition] = useState({ top: 0, left: 0 });
  const button = useRef<HTMLButtonElement>(null);
  const menu = useRef<HTMLDivElement>(null);

  const place = () => {
    const rect = button.current?.getBoundingClientRect();
    if (!rect) {
      return;
    }
    const width = menu.current?.offsetWidth ?? 200;
    const height = menu.current?.offsetHeight ?? 0;
    const left = Math.max(8, Math.min(rect.right - width, window.innerWidth - width - 8));
    const below = rect.bottom + 4;
    const top = below + height > window.innerHeight - 8 && rect.top - height - 4 > 8 ? rect.top - height - 4 : below;
    setPosition({ top, left });
  };

  useLayoutEffect(() => {
    if (open) {
      place();
      menu.current?.querySelector<HTMLButtonElement>("button:not(:disabled)")?.focus();
    }
  }, [open]);

  useEffect(() => {
    if (!open) {
      return;
    }
    const close = (event: Event) => {
      if (event.type === "mousedown" && (menu.current?.contains(event.target as Node) || button.current?.contains(event.target as Node))) {
        return;
      }
      setOpen(false);
    };
    const keys = (event: KeyboardEvent) => {
      if (event.key === "Escape") {
        setOpen(false);
        button.current?.focus();
      } else if (event.key === "ArrowDown" || event.key === "ArrowUp") {
        event.preventDefault();
        const buttons = [...(menu.current?.querySelectorAll<HTMLButtonElement>("button:not(:disabled)") ?? [])];
        const index = buttons.indexOf(document.activeElement as HTMLButtonElement);
        const next = buttons[(index + (event.key === "ArrowDown" ? 1 : -1) + buttons.length) % buttons.length];
        next?.focus();
      }
    };
    document.addEventListener("mousedown", close);
    window.addEventListener("resize", close);
    window.addEventListener("scroll", close, true);
    document.addEventListener("keydown", keys);
    return () => {
      document.removeEventListener("mousedown", close);
      window.removeEventListener("resize", close);
      window.removeEventListener("scroll", close, true);
      document.removeEventListener("keydown", keys);
    };
  }, [open]);

  if (!items.length) {
    return null;
  }
  return (
    <>
      <button
        ref={button}
        type="button"
        className={cx("btn", trigger ? null : "ghost icon-only", small && "small")}
        aria-haspopup="menu"
        aria-expanded={open}
        aria-label={trigger ? undefined : label}
        title={trigger ? undefined : label}
        onClick={event => {
          event.stopPropagation();
          setOpen(value => !value);
        }}
      >
        {trigger ?? <Icon name="more" />}
      </button>
      {open
        ? createPortal(
          <div ref={menu} className="menu" role="menu" style={{ top: position.top, left: position.left }}>
            {items.map((item, index) => (
              <div key={index}>
                {item.separated ? <div className="menu-sep" role="separator" /> : null}
                <button
                  type="button"
                  role="menuitem"
                  className={cx("menu-item", item.danger && "danger")}
                  disabled={item.disabled}
                  onClick={() => {
                    setOpen(false);
                    item.onSelect();
                  }}
                >
                  {item.icon ? <Icon name={item.icon} size={14} /> : <span className="menu-icon-space" />}
                  {item.label}
                </button>
              </div>
            ))}
          </div>,
          document.body,
        )
        : null}
    </>
  );
}
