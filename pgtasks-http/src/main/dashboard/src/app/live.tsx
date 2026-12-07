import { createContext, useCallback, useContext, useEffect, useMemo, useState, type ReactNode } from "react";

function stored(key: string): string | null {
  try {
    return localStorage.getItem("pgtasks." + key);
  } catch {
    return null;
  }
}

function store(key: string, value: string): void {
  try {
    localStorage.setItem("pgtasks." + key, value);
  } catch {
    // Private windows and blocked storage: the page works without it.
  }
}

export type Theme = "auto" | "light" | "dark";

interface Preferences {
  live: boolean;
  setLive: (live: boolean) => void;
  theme: Theme;
  cycleTheme: () => void;
  showInternal: boolean;
  setShowInternal: (show: boolean) => void;
  /** A clock for relative times, ticking every few seconds. */
  now: number;
}

const Context = createContext<Preferences | null>(null);

export function PreferencesProvider({ children }: { children: ReactNode }) {
  const [live, setLiveState] = useState(() => stored("live") !== "off");
  const [theme, setTheme] = useState<Theme>(() => {
    const value = stored("theme");
    return value === "light" || value === "dark" ? value : "auto";
  });
  const [showInternal, setShowInternalState] = useState(() => stored("internal") === "on");
  const [now, setNow] = useState(() => Date.now());

  useEffect(() => {
    const timer = setInterval(() => setNow(Date.now()), 5000);
    return () => clearInterval(timer);
  }, []);

  useEffect(() => {
    if (theme === "auto") {
      document.documentElement.removeAttribute("data-theme");
    } else {
      document.documentElement.setAttribute("data-theme", theme);
    }
  }, [theme]);

  const setLive = useCallback((value: boolean) => {
    store("live", value ? "on" : "off");
    setLiveState(value);
  }, []);
  const cycleTheme = useCallback(() => {
    setTheme(current => {
      const next: Theme = current === "auto" ? "light" : current === "light" ? "dark" : "auto";
      store("theme", next);
      return next;
    });
  }, []);
  const setShowInternal = useCallback((value: boolean) => {
    store("internal", value ? "on" : "off");
    setShowInternalState(value);
  }, []);

  const value = useMemo(() => ({ live, setLive, theme, cycleTheme, showInternal, setShowInternal, now }),
    [live, setLive, theme, cycleTheme, showInternal, setShowInternal, now]);
  return <Context.Provider value={value}>{children}</Context.Provider>;
}

export function useLive(): Preferences {
  const value = useContext(Context);
  if (!value) {
    throw new Error("useLive outside PreferencesProvider");
  }
  return value;
}
