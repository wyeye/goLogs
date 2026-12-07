import { defineConfig } from 'vitest/config';
import react from '@vitejs/plugin-react';

// The production build output directory is configurable so the Go server can
// embed it: `GOLOG_WEB_OUTDIR=../server/web/dist npm run build`.
const outDir = process.env.GOLOG_WEB_OUTDIR || 'dist';

// Dev server proxies /api to the Go backend; `npm run dev:mock` points it at
// the mock API instead.
const apiProxy = process.env.GOLOG_API_PROXY || 'http://127.0.0.1:8080';

export default defineConfig({
  plugins: [react()],
  // Served from "/" by the Go http.FileServer with SPA fallback.
  base: '/',
  server: {
    port: 5173,
    proxy: {
      '/api': {
        target: apiProxy,
        changeOrigin: true,
        // SSE must not be buffered by the proxy.
        configure: (proxy) => {
          proxy.on('proxyRes', (proxyRes) => {
            if (proxyRes.headers['content-type']?.includes('text/event-stream')) {
              proxyRes.headers['cache-control'] = 'no-cache';
            }
          });
        },
      },
    },
  },
  preview: {
    port: 4173,
    // `vite preview` can talk to the same backend as `dev` (useful for smoke tests).
    proxy: {
      '/api': { target: apiProxy, changeOrigin: true },
    },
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
