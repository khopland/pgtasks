import { createContext, useCallback, useContext, useMemo, useState, type ReactNode } from "react";
import { Icon } from "./Icon";
import { cx } from "./ui";

interface Toast {
  id: number;
  message: ReactNode;
  tone: "ok" | "bad" | "info";
}

const Context = createContext<(message: ReactNode, tone?: Toast["tone"]) => void>(() => undefined);

let sequence = 0;

export function ToastProvider({ children }: { children: ReactNode }) {
  const [toasts, setToasts] = useState<Toast[]>([]);
  const dismiss = useCallback((id: number) => setToasts(list => list.filter(toast => toast.id !== id)), []);
  const push = useCallback((message: ReactNode, tone: Toast["tone"] = "ok") => {
    const id = ++sequence;
    setToasts(list => [...list.slice(-3), { id, message, tone }]);
    setTimeout(() => dismiss(id), tone === "bad" ? 9000 : 4500);
  }, [dismiss]);
  const value = useMemo(() => push, [push]);
  return (
    <Context.Provider value={value}>
      {children}
      <div className="toasts" role="status" aria-live="polite">
        {toasts.map(toast => (
          <div key={toast.id} className={cx("toast", "tone-" + toast.tone)}>
            <Icon name={toast.tone === "bad" ? "xCircle" : toast.tone === "ok" ? "checkCircle" : "eye"} />
            <span className="toast-text">{toast.message}</span>
            <button type="button" className="btn ghost icon-only small" aria-label="Dismiss" onClick={() => dismiss(toast.id)}>
              <Icon name="close" size={14} />
            </button>
          </div>
        ))}
      </div>
    </Context.Provider>
  );
}

export function useToast() {
  return useContext(Context);
}
