## Pre-Alpha

- need to give serious thought to what happens when a page is allocated, then written to flux, then an error occurs and is caught in the txn procedure, meaning a pointer to it is not commited all the way to a btree root, which would result in the page being effectively leaked upon commit. One option would be if a non-validation related error occurs, we need to just poisin the transaction and fail all future operations.
- unify first byte page type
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