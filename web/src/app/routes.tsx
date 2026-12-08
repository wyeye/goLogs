import { Navigate, type RouteObject } from 'react-router-dom';
import { AppShell } from './AppShell';
import { LogsPage } from '../pages/LogsPage';
import { LiveTailPage } from '../pages/LiveTailPage';
import { TracesPage } from '../pages/TracesPage';
import { TraceDetailPage } from '../pages/TraceDetailPage';
import { ServicesPage } from '../pages/ServicesPage';
import { StoragePage } from '../pages/StoragePage';
import { AdminPage } from '../pages/AdminPage';
import { LogContextDrawer } from '../pages/LogContextDrawer';
import { NotFoundPage } from '../pages/NotFoundPage';

/** Opt into the React Router v7 behaviours (silences the console warnings). */
export const ROUTER_FUTURE = {
  v7_startTransition: true,
  v7_relativeSplatPath: true,
};

/** Route table shared by the app (BrowserRouter) and tests (MemoryRouter). */
export const appRoutes: RouteObject[] = [
  {
    path: '/',
    element: <AppShell />,
    children: [
      { index: true, element: <Navigate to="/logs" replace /> },
      {
        path: 'logs',
        element: <LogsPage />,
        children: [{ path: ':id/context', element: <LogContextDrawer /> }],
      },
      { path: 'logs/live', element: <LiveTailPage /> },
      { path: 'traces', element: <TracesPage /> },
      { path: 'traces/:traceId', element: <TraceDetailPage /> },
      { path: 'services', element: <ServicesPage /> },
      { path: 'storage', element: <StoragePage /> },
      { path: 'admin', element: <AdminPage /> },
      { path: '*', element: <NotFoundPage /> },
    ],
  },
];
