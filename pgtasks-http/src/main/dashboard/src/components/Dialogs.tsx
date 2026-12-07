import { createContext, useCallback, useContext, useEffect, useRef, useState, type FormEvent, type ReactNode } from "react";
import { Icon } from "./Icon";
import { cx, Spinner } from "./ui";

type Render = (close: (result: unknown) => void) => ReactNode;

const Context = createContext<<T>(render: (close: (result: T | null) => void) => ReactNode) => Promise<T | null>>(() => Promise.resolve(null));

/** One modal at a time: open() shows what render draws, and resolves with what it closes with (null when cancelled). */
export function DialogProvider({ children }: { children: ReactNode }) {
  const [content, setContent] = useState<{ render: Render; resolve: (value: unknown) => void } | null>(null);
  const element = useRef<HTMLDialogElement>(null);

  const open = useCallback(<T,>(render: (close: (result: T | null) => void) => ReactNode) => new Promise<T | null>(resolve => {
    setContent({ render: render as Render, resolve: resolve as (value: unknown) => void });
  }), []);

  const close = useCallback((result: unknown) => {
    setContent(current => {
      current?.resolve(result);
      return null;
    });
  }, []);

  useEffect(() => {
    const dialog = element.current;
    if (!dialog) {
      return;
    }
    if (content && !dialog.open) {
      dialog.showModal();
    } else if (!content && dialog.open) {
      dialog.close();
    }
  }, [content]);

  return (
    <Context.Provider value={open}>
      {children}
      <dialog
        ref={element}
        className="dialog"
        onCancel={event => {
          event.preventDefault();
          close(null);
        }}
      >
        {content ? content.render(close) : null}
      </dialog>
    </Context.Provider>
  );
}

export function useDialog() {
  return useContext(Context);
}

/**
 * A dialog's form: a title, fields, an error from the last try, and Cancel beside the action. The
 * action runs submit; what it returns closes the dialog, and what it throws shows in it.
 */
export function DialogForm<T>({ title, children, action, danger, wide, disabled, onSubmit, close }: {
  title: ReactNode;
  children?: ReactNode;
  action: string;
  danger?: boolean;
  wide?: boolean;
  disabled?: boolean;
  onSubmit: () => Promise<T> | T;
  close: (result: T | null) => void;
}) {
  const [error, setError] = useState<string | null>(null);
  const [busy, setBusy] = useState(false);
  const form = useRef<HTMLFormElement>(null);

  useEffect(() => {
    const first = form.current?.querySelector<HTMLElement>("input, select, textarea");
    (first ?? form.current?.querySelector<HTMLElement>("button[type=submit]"))?.focus();
  }, []);

  const submit = async (event: FormEvent) => {
    event.preventDefault();
    setBusy(true);
    setError(null);
    try {
      const result = await onSubmit();
      close(result);
    } catch (e) {
      setError(e instanceof Error ? e.message : String(e));
    } finally {
      setBusy(false);
    }
  };

  return (
    <form ref={form} className={cx("dialog-form", wide && "wide")} onSubmit={submit} noValidate>
      <header className="dialog-head">
        <h2>{title}</h2>
        <button type="button" className="btn ghost icon-only small" aria-label="Close" onClick={() => close(null)}>
          <Icon name="close" />
        </button>
      </header>
      <div className="dialog-body">
        {children}
        {error ? (
          <div className="dialog-error" role="alert">
            <Icon name="xCircle" /> {error}
          </div>
        ) : null}
      </div>
      <footer className="dialog-foot">
        <button type="button" className="btn ghost" onClick={() => close(null)}>
          Cancel
        </button>
        <button type="submit" className={cx("btn", danger ? "danger solid" : "primary")} disabled={busy || disabled}>
          {busy ? <Spinner label="Working" /> : null}
          {action}
        </button>
      </footer>
    </form>
  );
}

/** Text that must be typed before an action that can't be undone. */
export function TypedConfirm({ text, value, onChange }: { text: string; value: string; onChange: (value: string) => void }) {
  return (
    <label className="field">
      <span>
        Type <code className="mono">{text}</code> to confirm
      </span>
      <input autoComplete="off" spellCheck={false} value={value} onChange={event => onChange(event.target.value)} />
    </label>
  );
}

export interface ConfirmOptions<T> {
  title: ReactNode;
  message: ReactNode;
  action: string;
  danger?: boolean;
  /** Text to type before the action is allowed: for what can't be undone. */
  typed?: string;
  run: () => Promise<T>;
}

function ConfirmBody<T>({ options, close }: { options: ConfirmOptions<T>; close: (result: T | null) => void }) {
  const [typed, setTyped] = useState("");
  return (
    <DialogForm
      title={options.title}
      action={options.action}
      danger={options.danger}
      disabled={Boolean(options.typed) && typed !== options.typed}
      onSubmit={options.run}
      close={close}
    >
      <div className="dialog-message">{options.message}</div>
      {options.typed ? <TypedConfirm text={options.typed} value={typed} onChange={setTyped} /> : null}
    </DialogForm>
  );
}

/** Asks before an action, and runs it: resolves with its result, or null when cancelled. */
export function useConfirm() {
  const open = useDialog();
  return useCallback(<T,>(options: ConfirmOptions<T>) => open<T>(close => <ConfirmBody options={options} close={close} />), [open]);
}
