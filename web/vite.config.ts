import { defineConfig } from 'vitest/config';
import type { ProxyOptions } from 'vite';
import react from '@vitejs/plugin-react';

// The production build output directory is configurable so the Go server can
// embed it: `GOLOG_WEB_OUTDIR=../server/web/dist npm run build`.
const outDir = process.env.GOLOG_WEB_OUTDIR || 'dist';

// The URL prefix the UI is served from. It must match the Go server's
// http.base_path (and the reverse-proxy path), because the built index.html
// references its assets and the API with absolute URLs. "/" (default) serves
// the UI from the root.
const base = (() => {
  const trimmed = (process.env.GOLOG_WEB_BASE || '/').trim().replace(/^\/+|\/+$/g, '');
  return trimmed ? `/${trimmed}/` : '/';
})();

// Dev server proxies /api to the Go backend; `npm run dev:mock` points it at
// the mock API instead.
const apiProxy = process.env.GOLOG_API_PROXY || 'http://127.0.0.1:8080';

// Under a base path the UI asks for <base>api/...: strip the prefix again so
// the development backend (which usually keeps http.base_path empty) sees
// /api/....
const apiProxyPrefix = base === '/' ? '/api' : `${base.replace(/\/+$/, '')}/api`;
// Number of leading characters to drop ("/gologs/" -> 7, i.e. "/gologs").
const apiProxyStrip = base === '/' ? 0 : base.length - 1;
const apiProxyRewrite = (path: string) => (apiProxyStrip === 0 ? path : path.slice(apiProxyStrip));

const apiProxyConfig = (): ProxyOptions => ({
  target: apiProxy,
  changeOrigin: true,
  rewrite: apiProxyRewrite,
  // SSE must not be buffered by the proxy.
  configure: (proxy) => {
    proxy.on('proxyRes', (proxyRes) => {
      if (proxyRes.headers['content-type']?.includes('text/event-stream')) {
        proxyRes.headers['cache-control'] = 'no-cache';
      }
    });
  },
});

export default defineConfig({
  plugins: [react()],
  // Served under this prefix by the Go server with SPA fallback (see
  // http.base_path); every emitted asset URL and import.meta.env.BASE_URL uses
  // it, and the router/API client derive their own base from it.
  base,
  server: {
    port: 5173,
    proxy: { [apiProxyPrefix]: apiProxyConfig() },
  },
  preview: {
    port: 4173,
    // `vite preview` can talk to the same backend as `dev` (useful for smoke tests).
    proxy: { [apiProxyPrefix]: apiProxyConfig() },
  },
  build: {
    outDir,
    emptyOutDir: true,
    sourcemap: false,
    chunkSizeWarningLimit: 900,
    rollupOptions: {
      output: {
        manualChunks: {
          vendor: ['react', 'react-dom', 'react-router-dom'],
          query: ['@tanstack/react-query', '@tanstack/react-virtual'],
        },
      },
    },
  },
  test: {
    environment: 'jsdom',
    globals: true,
    setupFiles: ['./src/test/setup.ts'],
    css: true,
    include: ['src/**/*.test.{ts,tsx}'],
    restoreMocks: true,
    clearMocks: true,
  },
});
