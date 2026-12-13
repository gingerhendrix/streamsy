---
packages:
  "@streamsy/projection": patch
---

## The remote trigger follower reads from the offset it last read to

After each commit, the follower for a trigger on another owner read once more from the offset it had just read past, because a pass that ran while its long poll was open had already released the wait it then took. On the WebSocket transport that dropped the open socket and opened another for every commit. The follower now takes its wait after the page arrives, under the same lock as the pass, so it reads each commit from the offset the previous answer gave.
