import js from '@eslint/js';
import globals from 'globals';

export default [
  js.configs.recommended,
  {
    languageOptions: { globals: globals.node },
    rules: {
      // Optional files and best-effort cleanup are ignored on purpose.
      'no-empty': ['error', { allowEmptyCatch: true }],
    },
  },
  // Already formatted: keep it reviewable.
  { files: ['src.js'], rules: { 'max-len': ['error', { code: 120, ignoreRegExpLiterals: true }] } },
];
