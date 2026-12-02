import js from '@eslint/js'
import { plugin as shadcn } from '@shadcn/lint'
import { defineConfig, globalIgnores } from 'eslint/config'
import svelte from 'eslint-plugin-svelte'
import globals from 'globals'
import ts from 'typescript-eslint'

import svelteConfig from './svelte.config.js'

export default defineConfig([
  globalIgnores(['dist/', 'logs/', 'src-tauri/']),

  js.configs.recommended,
  ts.configs.recommended,
  svelte.configs.recommended,

  {
    files: ['src/**'],
    languageOptions: { globals: globals.browser },
  },
  {
    files: ['*.{js,ts}', 'e2e/**', 'ui-tests/**'],
    languageOptions: { globals: globals.node },
  },
  {
    files: ['**/*.svelte', '**/*.svelte.ts'],
    languageOptions: {
      parserOptions: { parser: ts.parser, extraFileExtensions: ['.svelte'], svelteConfig },
    },
  },

  {
    rules: {
      // storage and the like may refuse; there is nothing to do about it
      'no-empty': ['error', { allowEmptyCatch: true }],
      '@typescript-eslint/no-unused-vars': [
        'error',
        { argsIgnorePattern: '^_', varsIgnorePattern: '^_', caughtErrorsIgnorePattern: '^_', destructuredArrayIgnorePattern: '^_' },
      ],
      // {' '} is how a space is kept at the edge of a block, where Svelte trims it
      'svelte/no-useless-mustaches': 'off',
      // It reports every Map and Set made in a Svelte file. Most here are caches and tallies
      // that nothing renders from, kept plain on purpose.
      'svelte/prefer-svelte-reactivity': 'off',
    },
  },

  {
    // the tests reach into the page and the fake backend, which have no types there
    files: ['e2e/**', 'ui-tests/**'],
    rules: { '@typescript-eslint/no-explicit-any': 'off' },
  },

  // The design system: what a class or a style may say outside the components in
  // src/lib/components/ui, which components.json names.
  {
    files: ['src/**/*.{svelte,ts}'],
    plugins: { shadcn },
    rules: {
      // A component's caller places it, and knows whether what it holds is a number, code or
      // too long to fit. Colour, spacing, size and shape are the component's.
      'shadcn/no-restyle': [
        'error',
        {
          allow: ['layout', 'truncate', 'tabular-nums', 'font-mono'],
          contracts: [
            // bits-ui's own trigger, passed on as it comes: it has no look until its caller gives it one
            { pattern: '^Trigger$', allow: ['layout', 'color', 'typography', 'spacing', 'shape', 'effects', 'motion'] },
          ],
        },
      ],
      'shadcn/no-raw-colors': 'error',
      'shadcn/no-arbitrary-values': ['error', { allow: ['layout', 'transition-*'] }],
      // Sizes and positions worked out from data are set directly; a look is not.
      'shadcn/no-inline-styles': [
        'error',
        { allow: ['width', 'height', 'left', 'padding-left', 'flex-grow', 'translate', 'transform', 'transition'] },
      ],
      'shadcn/require-static-classes': 'error',
      // cn-* are the hooks shadcn-svelte's styles hang on, not utilities
      'shadcn/no-unknown-classes': ['error', { allow: ['cn-*'] }],
    },
  },
  {
    files: ['src/lib/components/ui/**'],
    rules: {
      'shadcn/no-restyle': 'off',
      'shadcn/no-arbitrary-values': 'off',
      'shadcn/require-static-classes': 'off',
    },
  },
])
