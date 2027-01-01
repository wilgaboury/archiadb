## Pre-Alpha

- Need to handle case when a page is allocated, written to flux, then an error occurs and the user handles it inside the transaction. This results in a leaked page, as it is removed from the freelist, and there is no path to it from a btree root. Right now, my solution would be to effectively catch any non operation validation errors, then poison the transaction, meaning commit should no longer succeed.
- btree len field to the btree root for constant time len operations
- snapshot utility function, takes a txn, key_path and new db
- add galloc tmp arena in reachability analysis
- in page io sync impl default to fdatasync when alloc has not been called
- improved remaining locked mem proceduce
    1. Read the soft limit with getrlimit(RLIMIT_MEMLOCK, ...) or prlimit().
    2. Read your current locked amount from /proc/self/status, field VmLck.
    3. Subtract, ideally on page boundaries.
- basic debug filesystem impl using fuser

## Pre-Beta

- linked linked list data structure
- Page IO backends for other platforms
    - Windows
    - OSX/BSD
    - Posix (sychronous)
- synchronous C API (pollster)
- Bad block detection and reporting to replicas
- fully featured fuse filesystem impl
    - per process txn begin/commit
    - file read/write abstraction (btree of index->block)