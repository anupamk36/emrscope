import { useCallback, useState } from "react";

function read(key: string): string | null {
  try {
    return localStorage.getItem(key);
  } catch {
    return null;
  }
}

/** A choice remembered in localStorage: null until the user has made one. */
export function useStoredChoice(key: string): [string | null, (v: string) => void] {
  const [value, setValue] = useState<string | null>(() => read(key));
  const set = useCallback((v: string) => {
    setValue(v);
    try {
      localStorage.setItem(key, v);
    } catch {
      // storage unavailable (private mode): the choice just isn't remembered
    }
  }, [key]);
  return [value, set];
}
