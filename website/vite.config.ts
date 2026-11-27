import path from 'node:path';
import adapter from '@sveltejs/adapter-netlify';
import { sveltekit } from '@sveltejs/kit/vite';
import { vitePreprocess } from '@sveltejs/vite-plugin-svelte';
import tailwindcss from '@tailwindcss/vite';
import { defineConfig } from 'vite';

export default defineConfig({
  resolve: {
    alias: {
      $lib: path.resolve('src/lib'),
    },
  },
  plugins: [
    tailwindcss(),
    sveltekit({
      adapter: adapter(),
      preprocess: vitePreprocess(),
      prerender: {
        handleHttpError: 'fail',
        handleMissingId: 'warn',
      },
    }),
  ],
});
