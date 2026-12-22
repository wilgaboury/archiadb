<img align="left" height="60px" hspace="10" src="files/logo.svg"/>

# ArchiaDB

[![Build Status](https://github.com/wilgaboury/sbdb/workflows/build/badge.svg)](https://github.com/wilgaboury/sbdb/actions)
[![codecov](https://codecov.io/gh/wilgaboury/archiadb/graph/badge.svg?token=9WIXY37Q34)](https://codecov.io/gh/wilgaboury/archiadb)
[![Casual Maintenance Intended](https://casuallymaintained.tech/badge.svg)](https://casuallymaintained.tech/)

**NOTE: This is currently a work in progress; nothing here is fully implemented.**

The 60s called and they want their technology back. ArchiaDB is a hierarchical embedded OLTP database; a modern take on an old idea.


### AI Disclosure

LLMs were used sparingly, mostly for research, reference pseudo-code, or code review. This project has been my reprieve from extensive agent usage at work, so it is almost entirely handwritten.

## What is a hierarchical database?

Like other OLTP data stores, the paradigm is defined by how records are organized. For comparison, document databases use a set of collections, relational databases use a graph of tables, and key-value stores don't have any higher-level structure. A hierarchical database organizes records into a canonical tree of one-to-many relationships. None of these are strictly better than the others, but may be more suited to a given situation based on factors like data access/schema, user experience, and personal taste.

## Features

- strictly serializable transactions using conservative two-phase locking (C2PL)
    - concurrent multi-writer when transactions do not conflict
    - transaction locking is fair and guaranteed to succeed eventually
- non-blocking snapshot serializable read transactions
- single file with architecture-independent format
- uses copy-on-write data structures
    - crash-safe with O(1) nearly instant recovery, no WAL replay or integrity check needed
    - does not assume [powersafe overwrite](https://sqlite.org/psow.html)
- optional continuous data replication and repair, using a single file or multiple files
- completely unopinionated about key/value serialization
- relies on async Rust, but is fully runtime agnostic
- utilizes io_uring and direct I/O when possible

The internal workings are outlined in more detail here: [Design Doc](design.md)

## Design Intentions

ArchiaDB aims to provide concurrent transaction processing capabilities on top of a thin persistent map abstraction. By comparison, it is significantly less complex than SQLite, as it forgoes conveniences like joins, foreign keys, or a query language (parser, planner, optimizer, etc.). However, database operations utilize strictly serializable ACID transactions, which makes writing business logic fairly intuitive and easy. Additionally, each query has less overhead and users have more control over execution.