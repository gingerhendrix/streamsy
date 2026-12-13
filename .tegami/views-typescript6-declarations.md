---
packages:
  "@streamsy/views": patch
---

## The declarations type-check under TypeScript 6 with `skipLibCheck: false`

A TypeScript 6 project that imported `@streamsy/views` with `skipLibCheck: false` got TS2456 and TS2315 on the internal `RelationExpression` type in `dist/index.d.ts`. The type now refers to itself through interfaces, which TypeScript 6 accepts. Row types such as `View.Row` are unchanged. TypeScript 7 and `skipLibCheck: true` were already clean. No code changes are needed.
