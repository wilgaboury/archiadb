## Pre-Alpha

consider making page type unified across all kinds so that format for a page can be known without context. It's only one byte, makes future extensions and page format versioning easier.

Add num entries/btree len field to the btree root so that len operations are constant time.

Write a snapshot utility function, takes a txn, key_path and new db

Add galloc tmp arena in reachability analysis

bio: default to fdatasync when alloc has not been called.

for improved remaining locked mem use procedure:
1. Read the soft limit with getrlimit(RLIMIT_MEMLOCK, ...) or prlimit().
2. Read your current locked amount from /proc/self/status, field VmLck.
3. Subtract, ideally on page boundaries.

Create a simple fuse filesystem using fuser rust lib for easy inspection, debugging, and scripting

## Pre-Beta

Implement user exposed linked list data structure

Support other platforms - Windows, OSX, BSD, Posix

Add synchronous C API (pollster)

## Post-1.0

R-tree for spatial data
