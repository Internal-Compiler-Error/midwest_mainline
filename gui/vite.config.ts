import { svelte } from '@sveltejs/vite-plugin-svelte'
import tailwindcss from '@tailwindcss/vite'
import { fileURLToPath, URL } from 'node:url'
import { defineConfig } from 'vite'
import { themes } from './themes.vite.ts'

// the Tauri shell expects the dev server exactly here (see src-tauri/tauri.conf.json)
export default defineConfig({
  plugins: [tailwindcss(), svelte(), themes()],
  resolve: {
    // the SvelteKit-style alias that shadcn-svelte components import through
    alias: { $lib: fileURLToPath(new URL('./src/lib', import.meta.url)) },
  },
  // Insights is imported from App's markup, where the dev server's scan for dependencies
  // doesn't look: left to be found when the pane first opens, echarts is bundled then and
  // every open page reloaded, which in the page tests is other specs' pages, mid-test
  optimizeDeps: { include: ['echarts'] },
  clearScreen: false,
  server: { port: 5173, strictPort: true },
})
