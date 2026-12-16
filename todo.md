consider making page type unified across all kinds so that format for a page can be known without context. It's only one byte, makes future extensions and page type versioning easier too.

Add num entries/btree len field to the btree root so that len operations are constant time.

Write a snapshot utility function using non-blocking read

Fix file creation for db, as it should be atomic. Currently, creates empty file then fills it's metadata non-atomically. Create tmp file, rename, fsync, then fsync parent dir.

Relpace root info hashmap with key trie. Reason being that delete needs to modify the map, but we cannot hold mutable reference to entry and a separate mutable reference to the map. If we use a trie, it is organized hierarchically and we can just hold a mutable reference to the node and control contents under it.

Add galloc tmp arena in reachability analysis

Consider changing flux buf so that it just hands out normal references instead of ownership and ref cells. Multiple overlapping scans should work (multi read same page), but currently will panic. Regular borrowing rules might be more sensible but may also introduce a lot of lifetime complexity to the code.

bio: default to fdatasync when alloc has not been called.

for improved remaining locked mem use procedure:
1. Read the soft limit with getrlimit(RLIMIT_MEMLOCK, ...) or prlimit().
2. Read your current locked amount from /proc/self/status, field VmLck.
3. Subtract, ideally on page boundaries.

In order to initialize bio first (needed for proper meta replication), separate out probe page size from meta init

Outstanding Pre 1.0 Work
- Support other platforms - Windows, OSX, BSD, Posix
- Add synchronous C API (pollster)