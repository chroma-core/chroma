# Single-node Chroma: the features of distributed Chroma

The single node, in process (`PersistentClient`, `EphemeralClient`) and as a server (`chroma run`), has these features of distributed Chroma, with the differences each section gives.

## The SQLite database of the data path

The database is in WAL mode: a read does not wait for a write. A normal stop writes the log of the writes back into `chroma.sqlite3`, which is then the only file of SQLite. After a stop that is not normal, such as a kill, the log stays in `chroma.sqlite3-wal`: a copy of the data path needs it too, or start and stop the server once before the copy. Chroma 1.5.9 opens the data path as it is.

SQLite keeps WAL to the processes of one machine. For a data path on a network filesystem (SMB, NFS), set `sqlitedb: journal_mode: delete`, the rollback journal of SQLite; with Docker, `-e CHROMA_SQLITEDB__JOURNAL_MODE=delete`. On an SMB share mounted by Docker with `vers=3.0`, the server needs the mount option `nobrl`, in either journal mode.

## Moving data out of Chroma Cloud

The CLI copies collections from Chroma Cloud into a running single-node server:

```bash
chroma login --api-key <your Chroma Cloud API key>
chroma copy --from-cloud --to-local --host http://127.0.0.1:8000 --db <database> --all
```

To copy only some collections, use `--collections <name>` once per collection instead of `--all`.

What arrives: every record with its document, metadata, embedding and URI, the metadata of the collection, and its schema, sparse and BM25 indexes included. Once Chroma Cloud has indexed the records, sparse and BM25 searches give the same scores as on Chroma Cloud. Records with the same score can come in another order. The dense index arrives as on Chroma Cloud: SPANN, with the same settings, unless the server has the option `spann` off: then HNSW. Collections whose metadata holds the legacy `hnsw:*` settings arrive with them.

The copy waits when the server asks it to, when a server fails and when the network falls, and says why. A collection that cannot be copied does not stop the others: at the end the CLI says what happened to it, and exits with code 1.

Run again, the same command compares every collection already on the server with Chroma Cloud, record by record, before it writes anything, and reports how many records are the same, missing, different and only on the server. A collection that is the same is left alone. For the others the CLI asks what to do. Where nobody can answer, add `--resume --yes` to add the records they do not have, or `--force --yes` to make them exact copies of Chroma Cloud: `--force` also removes the records that are not on Chroma Cloud.

The same command copies into Chroma 1.5.9.

## SPANN index

Chroma Cloud indexes the dense vectors of a collection with SPANN. The single node uses HNSW by default, and gives a collection that asks for SPANN a SPANN index, with the server option `spann`, on by default; every other collection gets HNSW.

To turn it off, with a configuration file:

```yaml
persist_path: "./data"
executor:
  local:
    spann: false
```

```bash
chroma run config.yaml
```

An environment variable also sets the option: `CHROMA_EXECUTOR__LOCAL__SPANN=false`.

`run --path` and the Python package in process (`PersistentClient`) have the option on and read no other option. A server or a client without a persistent data path gives every collection HNSW.

- With the option on, a collection created with a SPANN configuration or schema gets a SPANN index; any other collection gets HNSW.
- With the option off, a SPANN request gets HNSW. A SPANN collection created before still answers reads; a write to it fails with `SPANN collections need the executor option spann`.
- A read of a SPANN collection that fails with an error that distributed Chroma retries reads again: at once after a NotFound, otherwise after the backoff of `executor: local: retry` (`factor`, `min_delay_ms`, `max_delay_ms`, `max_attempts`, `jitter`), by default that of distributed Chroma: 2.0, 100 ms, 5000 ms, 5 times, with jitter.
- A write to a SPANN collection answers once its records are in the log and in SQLite, and reads see them at once. The server writes them to the files of the index later, as the compactor of distributed Chroma: every `compaction_interval_sec`, for the collections with at least `min_compaction_size` records after their last flush, or with one waiting at least `timeout_us`, at most `max_compaction_size` records per flush, and a flush that takes them all is followed by the next one at once. The options are under `local_compaction_manager:`, by default those of distributed Chroma except `max_compaction_size`: 10 s, 10 records, 50,000 records (distributed Chroma takes 10,000) and 86,400,000,000 µs (24 hours). With Docker, one variable per option, for example `-e CHROMA_LOCAL_COMPACTION_MANAGER__COMPACTION_INTERVAL_SEC=30`.
- During a bulk load, the reads of a SPANN collection slow down until its records reach the files of the index: each read also goes through the records that wait for a flush, so a read costs more as they grow, more with larger vectors and documents. A lower `compaction_interval_sec` keeps them fewer.
- A search of a SPANN collection takes the `read_level` of distributed Chroma. `index_only` reads no log: it answers what the last flush holds, so it does not see the records written after it, answers the old version of a record updated after it, and can still find a record deleted after it. `index_and_bounded_wal` also reads the first `executor: local: bounded_wal_limit` records after the flush. Unlike distributed Chroma, filters and sparse ranks read the current data of the records: a filter judges an updated record by its new metadata and leaves out a deleted one. `get` and `query` have no read level, as in distributed Chroma.
- A write to a SPANN collection whose log holds `log: sqlite: num_records_before_backpressure` records after its last flush, 100,000 by default as in distributed Chroma, is refused until a flush takes them, with the answer of distributed Chroma: 429, `log needs compaction before accepting more writes; please backoff exponentially and retry`. Unlike distributed Chroma, the answer also has the header `Retry-After`: the seconds, at least 1, until the end of the flushes that should take the log under the limit, estimated from the rounds of the compactor.
- Chroma 1.5.9 opens a data path with SPANN collections and serves the other collections as before. A SPANN collection answers there with an error, 500: do not write to it with Chroma 1.5.9. Deleting it there works; the single node removes its files at the next startup.

## Conditional transactions

The conditional transactions of distributed Chroma work on the single node, on in its configurations (`chroma run`, the Docker image and the Python client) as on Chroma Cloud, with the same API and, except for the differences below, the same answers as Chroma Cloud: `collection.conditional()` reads records, buffers writes, and commits them only if no record it read or writes changed after its reads; otherwise the commit fails with `ConditionalWriteConflictError` (409), and the client retries with a new transaction. They work over HTTP and in process, with the Rust bindings.

Reads and writes outside a transaction do not look at the log, and a collection that never uses them works as without transactions. To turn them off:

```yaml
enable_transactions: false
enable_log_scouting: false
```

With environment variables, `CHROMA_ENABLE_TRANSACTIONS=false` and `CHROMA_ENABLE_LOG_SCOUTING=false`. A configuration file of your own turns them on with `enable_transactions: true` and `enable_log_scouting: true`; without them they are off, as in distributed Chroma.

A commit checks the records written after its reads in the log of the collection. From its first conditional read or write, a collection keeps them for `log: sqlite: purge_cutoff_time_seconds` after they are written, by default 43,200 (12 hours), as distributed Chroma keeps its log, and purges them every `local_compaction_manager: purge_interval_sec`, by default 7,200 (2 hours). A collection that has used no transaction for that long, or since the server started, purges what it applied at once. A lower cutoff keeps the database file smaller.

Differences from Chroma Cloud:

- A later read of a transaction answers its records as they were at its first read, or fails with `StaleReadError` (412) when one changed after it, and the client starts again, as `collection.conditional().run()` does. Chroma Cloud answers them as they were.
- A record that a filter found at the first read and no longer finds is not in the later read, where Chroma Cloud answers it, so its commit does not check that record.
- A transaction whose reads are older than a restart of the server may fail at its commit with `StaleReadError` (412), as one older than the cutoff, and the client starts it again.
- A stale read names its error `StaleReadError`, the name the clients go by, where Chroma Cloud answers 412 with the name `ChromaError`.
- The positions in the log, the read token and `first_inserted_record_offset`, count the records of the whole server, not those of the collection.

## Attached functions

The attached functions of distributed Chroma work on the single node, with the same API: `collection.attach_function()` writes what a function computes from the records of a collection to its output collection. The functions are those of distributed Chroma: `record_counter`, `statistics` and `revision_history` run after each apply of the records of their input; `count_to_file_async` runs later, from its queue, and after 5 failures in a row it stops, as in distributed Chroma. `http_generate` and `http_currents` do not run on the single node, as they are part of Foundations, a service of Chroma Cloud: each of their runs fails, and they stop after 5.

A run of `record_counter`, `statistics` or `revision_history` that fails is tried again after a wait that doubles each time, from the timer of the compaction (10 s by default), with a random part of up to as much again, and at most 5 minutes. After 5 failures in a row the function stops, as distributed Chroma stops compacting the collection: the version of the input collection stays and no output comes. The failures are kept in the database: a restart of the server does not reset them. A function stopped starts again when detached with its output collection and attached again, which computes its output again from the records: `revision_history` then loses the revisions it archived.

`count_to_file_async` writes a file, and as in distributed Chroma it is only enabled with `allow_reset: true`. By default it writes in the data path. To write to S3 instead, give the storage under `local_compaction_manager:`, in the format of distributed Chroma, for example:

```yaml
local_compaction_manager:
  storage:
    s3:
      bucket: "chroma-storage"
      credentials: "AWS"
```

The storage holds only the files of the functions: the indexes stay in the data path.

Chroma 1.5.9 opens a data path with attached functions, and serves its collections as before; it does not run the functions. A synchronous function catches up with the writes of Chroma 1.5.9 once the single node opens the data path again. An asynchronous function takes the records that already existed and that Chroma 1.5.9 deleted or updated as if they had not existed: `count_to_file_async` does not count those deletes, and counts those upserts as new records. To count again, detach it and attach it again with a new file.

## Deleting a collection

Distributed Chroma deletes a collection in two phases: it marks the collection as deleted, and its garbage collector removes the files later. The single node deletes the collection and removes its index files before it answers; if removing a file fails, it retries at startup and every hour. The end result is the same: the collection and its files are gone.

## Forking a collection

Distributed Chroma forks a collection with copy-on-write: the fork shares the files of the source and writes files of its own only for what changes. The single node copies every record of the source into the fork, which keeps files of its own; the fork is visible once the copy has ended. The end result is the same: the fork answers with the records of the source at the moment of the fork.

## Failed compactions

As distributed Chroma, the single node counts the failed flushes of a SPANN collection in a row and leaves the collection out of the flushes after `local_compaction_manager: max_failure_count` of them, 5 by default; a flush that succeeds sets the count back to 0. Distributed Chroma brings such a collection back with a compaction that an operator asks for. The single node has no such request: every start of the server sets all the counts back to 0, so a restart tries every collection again.

## Clients

A client that needs to know which server it talks to reads `GET /api/v2/pre-flight-checks`. The single node answers with the usual fields and adds a `server` block, for example:

```json
{"max_batch_size": 5461, "supports_base64_encoding": true, "server": {"name": "Chroma", "version": "1.4.4", "features": ["sparse_vector_index", "bm25", "search", "fork", "api_keys", "indexing_status", "attached_functions", "spann", "conditional_transactions"]}}
```

`features` lists the features that the single node has beyond Chroma 1.5.9:

- `sparse_vector_index`: sparse vector indexes in the schema of a collection;
- `bm25`: sparse indexes with BM25 scoring;
- `search`: the Search API, hybrid search included;
- `fork`: collection fork and fork count;
- `api_keys`: API keys, as on Chroma Cloud;
- `indexing_status`: the indexing status of a collection. Distributed Chroma counts the operations of its log; the single node counts the records, so 3 adds and then 2 deletes count 1 and not 5. An HNSW collection has nothing waiting; a SPANN collection reports the records of its last flush as indexed and the operations of its log after it as not indexed;
- `attached_functions`: the attached functions of distributed Chroma;
- `spann`: SPANN indexes for the collections that ask for them, as on distributed Chroma; absent with `executor: local: spann: false`;
- `conditional_transactions`: the conditional transactions of distributed Chroma; present while `enable_transactions` is on.

With [API keys](mintlify/guides/deploy/client-server-mode.mdx), only a request with a valid key gets the block. Chroma 1.5.9 and distributed Chroma do not send the block, and clients that do not read it ignore it. `GET /api/v2/version` still answers `1.0.0`.
