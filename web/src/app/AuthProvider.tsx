// Console-token state. The token lives in localStorage and is attached by the
// API client. A 401 from any request opens the token dialog automatically.

import {
  createContext,
  useCallback,
  useContext,
  useEffect,
  useMemo,
  useState,
  type ReactNode,
} from 'react';
import { useQueryClient } from '@tanstack/react-query';
import { onUnauthorized, setAuthToken } from '../api/client';

const STORAGE_KEY = 'golog.token';

export interface AuthContextValue {
  token: string | null;
  hasToken: boolean;
  setToken: (token: string) => void;
  clearToken: () => void;
  dialogOpen: boolean;
  openTokenDialog: () => void;
  closeTokenDialog: () => void;
}

const defaultAuth: AuthContextValue = {
  token: null,
  hasToken: false,
  setToken: () => undefined,
  clearToken: () => undefined,
  dialogOpen: false,
  openTokenDialog: () => undefined,
  closeTokenDialog: () => undefined,
};

const AuthContext = createContext<AuthContextValue>(defaultAuth);

function readToken(): string | null {
  try {
    const saved = localStorage.getItem(STORAGE_KEY);
    return saved && saved.trim() ? saved.trim() : null;
  } catch {
    return null;
  }
}

function writeToken(token: string | null): void {
  try {
    if (token) localStorage.setItem(STORAGE_KEY, token);
    else localStorage.removeItem(STORAGE_KEY);
  } catch {
    /* ignore */
  }
}

export function AuthProvider({ children }: { children: ReactNode }): JSX.Element {
  const queryClient = useQueryClient();
  const [token, setTokenState] = useState<string | null>(() => {
    // Attach the saved token before the first child render: child effects run
    // before this provider's effects, so an effect here would let the initial
    // requests go out without Authorization and trigger a spurious 401 dialog.
    const saved = readToken();
    setAuthToken(saved);
    return saved;
  });
  const [dialogOpen, setDialogOpen] = useState(false);

  useEffect(() => {
    // Keep the API client in sync if the token is changed by another tab or a
    // test mutates localStorage; the setter below already updates it eagerly.
    setAuthToken(token);
  }, [token]);

  useEffect(() => {
    onUnauthorized(() => setDialogOpen(true));
    return () => onUnauthorized(null);
  }, []);

  const applyToken = useCallback(
    (next: string | null) => {
      setTokenState(next);
      writeToken(next);
      setAuthToken(next);
      // Everything may now be authorized: refetch.
      void queryClient.invalidateQueries();
    },
    [queryClient],
  );

  const value = useMemo<AuthContextValue>(
    () => ({
      token,
      hasToken: Boolean(token),
      setToken: (next) => {
        const trimmed = next.trim();
        applyToken(trimmed ? trimmed : null);
      },
      clearToken: () => applyToken(null),
      dialogOpen,
      openTokenDialog: () => setDialogOpen(true),
      closeTokenDialog: () => setDialogOpen(false),
    }),
    [token, dialogOpen, applyToken],
  );

  return <AuthContext.Provider value={value}>{children}</AuthContext.Provider>;
}

export function useAuth(): AuthContextValue {
  return useContext(AuthContext);
}
