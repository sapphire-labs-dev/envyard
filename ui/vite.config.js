import { defineConfig } from 'vite';
import { svelte } from '@sveltejs/vite-plugin-svelte';

// The build goes into the Go package that embeds it (internal/ui/dist).
// `npm run dev` serves on :5173 and forwards /api to `envyard ui --no-open` on :7070.
export default defineConfig({
  base: './', // a server has the app of each team under /t/<team>/
  plugins: [svelte()],
  build: { outDir: '../internal/ui/dist', emptyOutDir: true, chunkSizeWarningLimit: 800 },
  server: { proxy: { '/api': { target: 'http://localhost:7070', changeOrigin: true } } },
});
