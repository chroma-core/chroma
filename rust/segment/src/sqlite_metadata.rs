use std::{
    collections::{BTreeMap, HashMap},
    num::TryFromIntError,
};

use chroma_error::{ChromaError, ErrorCodes};
use chroma_sqlite::{
    db::SqliteDb,
    helpers::{
        delete_array_metadata, delete_array_metadata_keys, delete_metadata, update_metadata,
        update_metadata_rows, upsert_array_metadata, SQLITE_BIND_LIMIT,
    },
    table::{
        Collections, EmbeddingFulltextSearch, EmbeddingMetadata, EmbeddingMetadataArray,
        Embeddings, MaxSeqId,
    },
};
use chroma_types::{
    operator::{
        CountResult, Filter, GetResult, Limit, Projection, ProjectionOutput, ProjectionRecord, Scan,
    },
    plan::{Count, Get},
    BooleanOperator, Chunk, CollectionUuid, CompositeExpression, ContainsOperator,
    DocumentExpression, DocumentOperator, LogRecord, Metadata, MetadataComparison,
    MetadataExpression, MetadataSetValue, MetadataValue, MetadataValueConversionError, Operation,
    PrimitiveOperator, Schema, SegmentUuid, SetOperator, UpdateMetadata, UpdateMetadataValue,
    Where, CHROMA_DOCUMENT_KEY,
};
use sea_query::{
    Alias, DeleteStatement, Expr, ExprTrait, Func, InsertStatement, IntoColumnRef, LikeExpr,
    OnConflict, Query, ReturningClause, SimpleExpr, SqliteQueryBuilder, UpdateStatement,
};
use sea_query_binder::SqlxBinder;
use sqlx::{Row, Sqlite, Transaction};
use thiserror::Error;

const SUBQ_ALIAS: &str = "filter_limit_subq";

/// Bound parameters per `embeddings` row (segment_id, embedding_id, seq_id).
const EMBEDDINGS_INSERT_CHUNK: usize = SQLITE_BIND_LIMIT / 3;
/// Bound parameters per full-text-search row (rowid, string_value).
const FTS_INSERT_CHUNK: usize = SQLITE_BIND_LIMIT / 2;

/// One Add record from a maximal consecutive-Add run, prepared for the
/// batched path. The document is already embedded into the metadata map
/// (`chroma:document`), matching the per-record path.
struct BatchedAdd<'a> {
    seq_id: u64,
    embedding_id: &'a str,
    /// Record metadata plus the embedded `chroma:document` key, if any.
    metadata: Option<UpdateMetadata>,
    document: Option<&'a str>,
}

#[derive(Debug, Error)]
pub enum SqliteMetadataError {
    #[error("Invalid log offset: {0}")]
    LogOffset(#[from] TryFromIntError),
    #[error("Invalid metadata value: {0}")]
    MetadataValue(#[from] MetadataValueConversionError),
    #[error("Could not update metadata table: {0}")]
    UpdateMetadata(#[from] chroma_sqlite::helpers::MetadataError),
    #[error(transparent)]
    SeaQuery(#[from] sea_query::error::Error),
    #[error(transparent)]
    Sqlx(#[from] sqlx::Error),
    #[error("Could not serialize schema: {0}")]
    SerializeSchema(#[from] serde_json::Error),
}

impl ChromaError for SqliteMetadataError {
    fn code(&self) -> ErrorCodes {
        ErrorCodes::Internal
    }
}

pub struct SqliteMetadataWriter {
    pub db: SqliteDb,
}

pub struct ApplyLogsOutcome {
    pub schema_update: Option<Schema>,
}

impl SqliteMetadataWriter {
    pub fn new(db: SqliteDb) -> Self {
        Self { db }
    }

    fn add_record_stmt(
        segment_id: SegmentUuid,
        seq_id: u64,
        user_id: String,
    ) -> Result<InsertStatement, SqliteMetadataError> {
        Ok(Query::insert()
            .into_table(Embeddings::Table)
            .columns([
                Embeddings::SegmentId,
                Embeddings::EmbeddingId,
                Embeddings::SeqId,
            ])
            .values([segment_id.to_string().into(), user_id.into(), seq_id.into()])?
            .on_conflict(
                OnConflict::columns([Embeddings::SegmentId, Embeddings::EmbeddingId])
                    .do_nothing()
                    .to_owned(),
            )
            .returning_col(Embeddings::Id)
            .to_owned())
    }

    async fn add_record<C>(
        tx: &mut C,
        segment_id: SegmentUuid,
        seq_id: u64,
        user_id: String,
    ) -> Result<Option<u32>, SqliteMetadataError>
    where
        for<'connection> &'connection mut C: sqlx::Executor<'connection, Database = sqlx::Sqlite>,
    {
        let (add_rec_stmt, values) =
            Self::add_record_stmt(segment_id, seq_id, user_id)?.build_sqlx(SqliteQueryBuilder);
        Ok(sqlx::query_with(&add_rec_stmt, values)
            .fetch_optional(&mut *tx)
            .await?
            .map(|row| row.try_get(0))
            .transpose()?)
    }

    /// Multi-row variant of [`Self::add_record_stmt`]: inserts a run of Adds
    /// with `ON CONFLICT (segment_id, embedding_id) DO NOTHING`, returning
    /// `(id, embedding_id)` for every row that was actually inserted.
    /// Conflicting rows — an id that already exists, or a duplicate within
    /// the same run — produce no RETURNING row, which preserves
    /// first-Add-wins semantics.
    fn add_records_stmt(
        segment_id: SegmentUuid,
        rows: &[(u64, String)],
    ) -> Result<InsertStatement, SqliteMetadataError> {
        let mut stmt = Query::insert();
        stmt.into_table(Embeddings::Table).columns([
            Embeddings::SegmentId,
            Embeddings::EmbeddingId,
            Embeddings::SeqId,
        ]);
        for (seq_id, embedding_id) in rows {
            stmt.values([
                segment_id.to_string().into(),
                embedding_id.clone().into(),
                (*seq_id).into(),
            ])?;
        }
        Ok(stmt
            .on_conflict(
                OnConflict::columns([Embeddings::SegmentId, Embeddings::EmbeddingId])
                    .do_nothing()
                    .to_owned(),
            )
            .returning(ReturningClause::Columns(vec![
                Embeddings::Id.into_column_ref(),
                Embeddings::EmbeddingId.into_column_ref(),
            ]))
            .to_owned())
    }

    /// Insert a run of Adds into `embeddings`, chunked by the SQLite
    /// bind-parameter limit, and map the RETURNING rows by `embedding_id`
    /// (SQLite does not guarantee RETURNING row order) to the assigned row
    /// id. Only actually-inserted rows appear in the map.
    async fn add_records<C>(
        tx: &mut C,
        segment_id: SegmentUuid,
        rows: &[(u64, String)],
    ) -> Result<HashMap<String, u32>, SqliteMetadataError>
    where
        for<'connection> &'connection mut C: sqlx::Executor<'connection, Database = sqlx::Sqlite>,
    {
        let mut inserted = HashMap::new();
        for chunk in rows.chunks(EMBEDDINGS_INSERT_CHUNK) {
            let (stmt, values) =
                Self::add_records_stmt(segment_id, chunk)?.build_sqlx(SqliteQueryBuilder);
            let returning = sqlx::query_with(&stmt, values).fetch_all(&mut *tx).await?;
            for row in returning {
                let id: u32 = row.try_get(0)?;
                let embedding_id: String = row.try_get(1)?;
                inserted.entry(embedding_id).or_insert(id);
            }
        }
        Ok(inserted)
    }

    /// Multi-row variant of [`Self::add_document_stmt`] for a run of Adds.
    fn add_documents_stmt(rows: &[(u32, String)]) -> Result<InsertStatement, SqliteMetadataError> {
        let mut stmt = Query::insert();
        stmt.into_table(EmbeddingFulltextSearch::Table).columns([
            EmbeddingFulltextSearch::Rowid,
            EmbeddingFulltextSearch::StringValue,
        ]);
        for (rowid, document) in rows {
            stmt.values([(*rowid).into(), document.clone().into()])?;
        }
        Ok(stmt)
    }

    /// True when every metadata value is a plain scalar that the multi-row
    /// metadata upsert can express.
    fn is_batchable_metadata(metadata: &UpdateMetadata) -> bool {
        metadata.values().all(|value| {
            matches!(
                value,
                UpdateMetadataValue::Bool(_)
                    | UpdateMetadataValue::Int(_)
                    | UpdateMetadataValue::Float(_)
                    | UpdateMetadataValue::Str(_)
            )
        })
    }

    /// Per-record Add path, unchanged from before batching. Used for runs
    /// whose metadata the batched statements cannot express (None deletes,
    /// array values, sparse vectors).
    async fn apply_add_run_legacy<C>(
        tx: &mut C,
        segment_id: SegmentUuid,
        adds: &[BatchedAdd<'_>],
        schema: &mut Option<Schema>,
    ) -> Result<bool, SqliteMetadataError>
    where
        for<'connection> &'connection mut C: sqlx::Executor<'connection, Database = sqlx::Sqlite>,
    {
        let mut schema_modified = false;
        for add in adds {
            if let Some(offset_id) =
                Self::add_record(tx, segment_id, add.seq_id, add.embedding_id.to_string()).await?
            {
                if let Some(meta) = add.metadata.clone() {
                    for (key, value) in meta.iter() {
                        if Self::ensure_schema_for_update_value(schema, key, value) {
                            schema_modified = true;
                        }
                    }
                    Self::write_metadata(tx, offset_id, meta).await?;
                }
                if let Some(doc) = add.document {
                    Self::add_document(tx, offset_id, doc.to_string()).await?;
                }
            }
        }
        Ok(schema_modified)
    }

    /// Apply a maximal run of consecutive Add records.
    ///
    /// The run's `embeddings` rows are inserted with one multi-row
    /// `INSERT ... ON CONFLICT DO NOTHING RETURNING id, embedding_id`
    /// statement per bind-limit chunk; the inserted records' scalar metadata
    /// is upserted with one multi-row statement per chunk; their documents
    /// are inserted into the FTS table with one multi-row statement per
    /// chunk. This collapses the per-record sequence of four awaited
    /// statements (embeddings insert, scalar upsert, array-table cleanup,
    /// FTS insert) into a handful of statements per run.
    ///
    /// Records whose Add did not insert (id already present, or duplicated
    /// within the run) are skipped entirely, matching the per-record path:
    /// no metadata, no document, no schema effect (first Add wins).
    async fn apply_add_run<C>(
        tx: &mut C,
        segment_id: SegmentUuid,
        adds: &[BatchedAdd<'_>],
        schema: &mut Option<Schema>,
    ) -> Result<bool, SqliteMetadataError>
    where
        for<'connection> &'connection mut C: sqlx::Executor<'connection, Database = sqlx::Sqlite>,
    {
        // Fail-safe: only batch when every record's metadata consists of
        // plain scalars — the common ingest case. Anything else keeps the
        // unchanged per-record path so `write_metadata`'s exact
        // scalar/array/None-delete semantics are preserved.
        if adds.iter().any(|add| {
            add.metadata
                .as_ref()
                .is_some_and(|meta| !Self::is_batchable_metadata(meta))
        }) {
            return Self::apply_add_run_legacy(tx, segment_id, adds, schema).await;
        }

        let mut schema_modified = false;

        // 1. Insert the run's embeddings rows.
        let rows: Vec<(u64, String)> = adds
            .iter()
            .map(|add| (add.seq_id, add.embedding_id.to_string()))
            .collect();
        let inserted = Self::add_records(tx, segment_id, &rows).await?;

        // 2. Metadata and documents for the inserted records only. A
        //    duplicate id in the run maps to the same row id as its first
        //    occurrence; only the first occurrence may be processed.
        let mut processed: std::collections::HashSet<&str> = std::collections::HashSet::new();
        let mut scalar_rows: Vec<(u32, String, MetadataValue)> = Vec::new();
        let mut document_rows: Vec<(u32, String)> = Vec::new();
        let mut array_cleanup_pairs: Vec<(u32, String)> = Vec::new();
        for add in adds {
            let Some(&offset_id) = inserted.get(add.embedding_id) else {
                continue;
            };
            if !processed.insert(add.embedding_id) {
                continue;
            }
            if let Some(meta) = &add.metadata {
                for (key, value) in meta.iter() {
                    if Self::ensure_schema_for_update_value(schema, key, value) {
                        schema_modified = true;
                    }
                }
                if !meta.is_empty() {
                    // Collect the exact `(id, key)` array-table cleanup
                    // pairs: precisely the union of the per-record
                    // `delete_array_metadata_keys(id, keys)` deletes that
                    // `write_metadata` issues for each successfully inserted
                    // record — only the keys this record actually writes as
                    // scalars, never other records' keys. Exact pairs (not a
                    // cross-product over the run's key union, and never
                    // skipped at high key counts) are required for
                    // behavioral equivalence on every database state,
                    // including databases carrying orphaned array rows. See
                    // the cleanup statement below.
                    for (key, value) in meta.iter() {
                        array_cleanup_pairs.push((offset_id, key.clone()));
                        scalar_rows.push((
                            offset_id,
                            key.clone(),
                            MetadataValue::try_from(value)
                                .expect("scalar metadata converts to MetadataValue"),
                        ));
                    }
                }
            }
            if let Some(doc) = add.document {
                document_rows.push((offset_id, doc.to_string()));
            }
        }

        // 2a. Array-table cleanup: delete exactly the collected `(id, key)`
        //     pairs, chunked at two bound parameters per pair (999 / 2 =
        //     499 pairs). This is behaviorally identical to the per-record
        //     path on EVERY database state: the per-record path issues
        //     `DELETE … WHERE id = ? AND key IN (keys_i)` per inserted
        //     record, so its union is exactly this pair set — a cross-
        //     product over `id IN (ids) AND key IN (union)` would delete
        //     rows the per-record path keeps, and skipping cleanup at high
        //     key counts would leave rows it deletes.
        //
        //     Orphaned array rows CAN exist: the sysdb
        //     `delete_collection_with_conn` path deletes `embeddings` rows
        //     without cleaning this table, foreign keys are disabled for
        //     this connection, and SQLite reuses freed rowids — so a fresh
        //     insert can inherit a deleted collection's array rows. That
        //     pre-existing collection-delete bug is out of scope here; this
        //     cleanup deliberately matches the per-record path's behavior
        //     on such states (cleaning only the pairs actually written)
        //     rather than trying to repair them.
        if !array_cleanup_pairs.is_empty() {
            let chunk_size = (SQLITE_BIND_LIMIT / 2).max(1);
            for chunk in array_cleanup_pairs.chunks(chunk_size) {
                let mut condition = Expr::col(EmbeddingMetadataArray::Id)
                    .eq(chunk[0].0)
                    .and(Expr::col(EmbeddingMetadataArray::Key).eq(chunk[0].1.clone()));
                for (id, key) in &chunk[1..] {
                    condition = condition.or(Expr::col(EmbeddingMetadataArray::Id)
                        .eq(*id)
                        .and(Expr::col(EmbeddingMetadataArray::Key).eq(key.clone())));
                }
                let (sql, values) = Query::delete()
                    .from_table(EmbeddingMetadataArray::Table)
                    .and_where(condition)
                    .to_owned()
                    .build_sqlx(SqliteQueryBuilder);
                sqlx::query_with(&sql, values).execute(&mut *tx).await?;
            }
        }

        // 2b. Scalar metadata upsert (multi-row, chunked by bind limit).
        update_metadata_rows::<EmbeddingMetadata, _>(tx, scalar_rows).await?;

        // 3. FTS documents (multi-row, chunked by bind limit). Row ids come
        //    from freshly inserted embeddings rows, so no conflicts.
        for chunk in document_rows.chunks(FTS_INSERT_CHUNK) {
            let (sql, values) = Self::add_documents_stmt(chunk)?.build_sqlx(SqliteQueryBuilder);
            sqlx::query_with(&sql, values).execute(&mut *tx).await?;
        }

        Ok(schema_modified)
    }

    fn update_record_stmt(
        segment_id: SegmentUuid,
        seq_id: u64,
        user_id: String,
    ) -> UpdateStatement {
        Query::update()
            .table(Embeddings::Table)
            .and_where(
                Expr::col(Embeddings::SegmentId)
                    .eq(segment_id.to_string())
                    .and(Expr::col(Embeddings::EmbeddingId).eq(user_id)),
            )
            .value(Embeddings::SeqId, seq_id)
            .returning_col(Embeddings::Id)
            .to_owned()
    }

    async fn update_record<C>(
        tx: &mut C,
        segment_id: SegmentUuid,
        seq_id: u64,
        user_id: String,
    ) -> Result<Option<u32>, SqliteMetadataError>
    where
        for<'connection> &'connection mut C: sqlx::Executor<'connection, Database = sqlx::Sqlite>,
    {
        let (update_rec_stmt, values) =
            Self::update_record_stmt(segment_id, seq_id, user_id).build_sqlx(SqliteQueryBuilder);
        Ok(sqlx::query_with(&update_rec_stmt, values)
            .fetch_optional(&mut *tx)
            .await?
            .map(|row| row.try_get(0))
            .transpose()?)
    }

    fn upsert_record_stmt(
        segment_id: SegmentUuid,
        seq_id: u64,
        user_id: String,
    ) -> Result<InsertStatement, SqliteMetadataError> {
        Ok(Self::add_record_stmt(segment_id, seq_id, user_id)?
            .on_conflict(
                OnConflict::columns([Embeddings::SegmentId, Embeddings::EmbeddingId])
                    .update_columns([Embeddings::SeqId])
                    .to_owned(),
            )
            .to_owned())
    }

    async fn upsert_record<C>(
        tx: &mut C,
        segment_id: SegmentUuid,
        seq_id: u64,
        user_id: String,
    ) -> Result<u32, SqliteMetadataError>
    where
        for<'connection> &'connection mut C: sqlx::Executor<'connection, Database = sqlx::Sqlite>,
    {
        let (upsert_rec_stmt, values) =
            Self::upsert_record_stmt(segment_id, seq_id, user_id)?.build_sqlx(SqliteQueryBuilder);
        Ok(sqlx::query_with(&upsert_rec_stmt, values)
            .fetch_one(&mut *tx)
            .await?
            .try_get(0)?)
    }

    fn delete_record_stmt(segment_id: SegmentUuid, user_id: String) -> DeleteStatement {
        Query::delete()
            .from_table(Embeddings::Table)
            .and_where(
                Expr::col(Embeddings::SegmentId)
                    .eq(segment_id.to_string())
                    .and(Expr::col(Embeddings::EmbeddingId).eq(user_id)),
            )
            .returning_col(Embeddings::Id)
            .to_owned()
    }

    async fn delete_record<C>(
        tx: &mut C,
        segment_id: SegmentUuid,
        user_id: String,
    ) -> Result<Option<u32>, SqliteMetadataError>
    where
        for<'connection> &'connection mut C: sqlx::Executor<'connection, Database = sqlx::Sqlite>,
    {
        let (delete_rec_stmt, values) =
            Self::delete_record_stmt(segment_id, user_id).build_sqlx(SqliteQueryBuilder);
        Ok(sqlx::query_with(&delete_rec_stmt, values)
            .fetch_optional(&mut *tx)
            .await?
            .map(|r| r.try_get(0))
            .transpose()?)
    }

    fn add_document_stmt(
        id: u32,
        document: String,
    ) -> Result<InsertStatement, SqliteMetadataError> {
        Ok(Query::insert()
            .into_table(EmbeddingFulltextSearch::Table)
            .columns([
                EmbeddingFulltextSearch::Rowid,
                EmbeddingFulltextSearch::StringValue,
            ])
            .values([id.into(), document.into()])?
            .to_owned())
    }

    async fn add_document<C>(
        tx: &mut C,
        id: u32,
        document: String,
    ) -> Result<(), SqliteMetadataError>
    where
        for<'connection> &'connection mut C: sqlx::Executor<'connection, Database = sqlx::Sqlite>,
    {
        let (add_doc_stmt, values) =
            Self::add_document_stmt(id, document)?.build_sqlx(SqliteQueryBuilder);
        sqlx::query_with(&add_doc_stmt, values)
            .execute(&mut *tx)
            .await?;
        Ok(())
    }

    fn delete_document_stmt(id: u32) -> DeleteStatement {
        Query::delete()
            .from_table(EmbeddingFulltextSearch::Table)
            .and_where(Expr::col(EmbeddingFulltextSearch::Rowid).eq(id))
            .to_owned()
    }

    async fn delete_document<C>(tx: &mut C, id: u32) -> Result<(), SqliteMetadataError>
    where
        for<'connection> &'connection mut C: sqlx::Executor<'connection, Database = sqlx::Sqlite>,
    {
        let (delete_doc_stmt, values) =
            Self::delete_document_stmt(id).build_sqlx(SqliteQueryBuilder);
        sqlx::query_with(&delete_doc_stmt, values)
            .execute(&mut *tx)
            .await?;
        Ok(())
    }

    fn upsert_max_seq_id_stmt(
        segment_id: SegmentUuid,
        seq_id: u64,
    ) -> Result<InsertStatement, SqliteMetadataError> {
        Ok(Query::insert()
            .into_table(MaxSeqId::Table)
            .columns([MaxSeqId::SegmentId, MaxSeqId::SeqId])
            .values([segment_id.to_string().into(), seq_id.into()])?
            .on_conflict(
                OnConflict::column(MaxSeqId::SegmentId)
                    .update_column(MaxSeqId::SeqId)
                    .to_owned(),
            )
            .to_owned())
    }

    async fn upsert_max_seq_id<C>(
        tx: &mut C,
        segment_id: SegmentUuid,
        seq_id: u64,
    ) -> Result<(), SqliteMetadataError>
    where
        for<'connection> &'connection mut C: sqlx::Executor<'connection, Database = sqlx::Sqlite>,
    {
        let (upsert_max_seq_id_stmt, values) =
            Self::upsert_max_seq_id_stmt(segment_id, seq_id)?.build_sqlx(SqliteQueryBuilder);
        sqlx::query_with(&upsert_max_seq_id_stmt, values)
            .execute(&mut *tx)
            .await?;
        Ok(())
    }

    pub async fn begin(&self) -> Result<Transaction<'static, Sqlite>, SqliteMetadataError> {
        Ok(self.db.get_conn().begin().await?)
    }

    pub async fn update_collection_schema<C>(
        &self,
        collection_id: CollectionUuid,
        schema: &Schema,
        tx: &mut C,
    ) -> Result<(), SqliteMetadataError>
    where
        for<'connection> &'connection mut C: sqlx::Executor<'connection, Database = sqlx::Sqlite>,
    {
        let schema_str = serde_json::to_string(schema)?;
        let (sql, values) = Query::update()
            .table(Collections::Table)
            .value(Collections::SchemaStr, schema_str)
            .and_where(
                Expr::col((Collections::Table, Collections::Id)).eq(collection_id.to_string()),
            )
            .build_sqlx(SqliteQueryBuilder);
        sqlx::query_with(&sql, values).execute(&mut *tx).await?;
        Ok(())
    }

    fn ensure_schema_for_update_value(
        schema: &mut Option<Schema>,
        key: &str,
        value: &UpdateMetadataValue,
    ) -> bool {
        match value {
            UpdateMetadataValue::None => false,
            _ => {
                if let Some(schema_mut) = schema.as_mut() {
                    if let Ok(metadata_value) = MetadataValue::try_from(value) {
                        return schema_mut
                            .ensure_key_from_metadata(key, metadata_value.value_type());
                    }
                }
                false
            }
        }
    }

    /// Split `UpdateMetadata` into scalar values (for `embedding_metadata`)
    /// and a resolved `Metadata` map containing only array values (for
    /// `embedding_metadata_array`).  Keys set to `None` are collected
    /// separately so they can be deleted from both tables.
    fn split_metadata(
        meta: UpdateMetadata,
    ) -> (
        UpdateMetadata, // scalar (+ None) entries for the original table
        Metadata,       // array entries only
        Vec<String>,    // keys set to None (need deletion from array table too)
    ) {
        let mut scalars: UpdateMetadata = HashMap::new();
        let mut arrays: Metadata = HashMap::new();
        let mut deleted_keys: Vec<String> = Vec::new();
        for (key, value) in meta {
            match &value {
                UpdateMetadataValue::BoolArray(_)
                | UpdateMetadataValue::IntArray(_)
                | UpdateMetadataValue::FloatArray(_)
                | UpdateMetadataValue::StringArray(_) => {
                    // Safe: we just matched array variants.
                    if let Ok(mv) = MetadataValue::try_from(&value) {
                        arrays.insert(key, mv);
                    }
                }
                UpdateMetadataValue::None => {
                    // Delete from both tables.
                    deleted_keys.push(key.clone());
                    scalars.insert(key, value);
                }
                _ => {
                    scalars.insert(key, value);
                }
            }
        }
        (scalars, arrays, deleted_keys)
    }

    async fn write_metadata<C>(
        tx: &mut C,
        offset_id: u32,
        meta: UpdateMetadata,
    ) -> Result<(), SqliteMetadataError>
    where
        for<'connection> &'connection mut C: sqlx::Executor<'connection, Database = sqlx::Sqlite>,
    {
        let (mut scalars, arrays, deleted_keys) = Self::split_metadata(meta);

        // Keys becoming arrays must be removed from the scalar table.
        for key in arrays.keys() {
            scalars.insert(key.clone(), UpdateMetadataValue::None);
        }

        // Keys becoming scalars (or explicitly deleted) must be removed from the array table.
        let mut array_keys_to_delete = deleted_keys;
        for (key, val) in &scalars {
            if !matches!(val, UpdateMetadataValue::None) {
                array_keys_to_delete.push(key.clone());
            }
        }

        if !scalars.is_empty() {
            update_metadata::<EmbeddingMetadata, _, _>(tx, offset_id, scalars).await?;
        }

        if !array_keys_to_delete.is_empty() {
            delete_array_metadata_keys(tx, offset_id, &array_keys_to_delete).await?;
        }

        if !arrays.is_empty() {
            upsert_array_metadata(tx, offset_id, &arrays).await?;
        }

        Ok(())
    }

    pub async fn apply_logs<C>(
        &self,
        logs: Chunk<LogRecord>,
        segment_id: SegmentUuid,
        schema: Option<Schema>,
        tx: &mut C,
    ) -> Result<ApplyLogsOutcome, SqliteMetadataError>
    where
        for<'connection> &'connection mut C: sqlx::Executor<'connection, Database = sqlx::Sqlite>,
    {
        if logs.is_empty() {
            return Ok(ApplyLogsOutcome {
                schema_update: None,
            });
        }
        let mut schema = schema;
        let mut schema_modified = false;
        let mut max_seq_id = u64::MIN;

        // Visible records in log order (Chunk iteration skips invisible
        // entries, matching the previous per-record loop).
        let records: Vec<&LogRecord> = logs.iter().map(|(record, _)| record).collect();
        let mut index = 0;
        while index < records.len() {
            let record = records[index];
            let log_offset_unsigned = record.log_offset.try_into()?;
            max_seq_id = max_seq_id.max(log_offset_unsigned);

            match record.record.operation {
                Operation::BackfillFn => {
                    index += 1;
                }
                Operation::Add => {
                    // Batch only maximal runs of consecutive Adds; every
                    // other operation keeps the per-record path below so
                    // same-id multi-op semantics never reorder.
                    let mut end = index;
                    while end < records.len()
                        && matches!(records[end].record.operation, Operation::Add)
                    {
                        end += 1;
                    }
                    let run = records[index..end]
                        .iter()
                        .map(|record| {
                            let mut metadata = record.record.metadata.clone();
                            if let Some(doc) = &record.record.document {
                                let mut doc_embedded_meta = metadata.unwrap_or_default();
                                doc_embedded_meta.insert(
                                    CHROMA_DOCUMENT_KEY.to_string(),
                                    UpdateMetadataValue::Str(doc.clone()),
                                );
                                metadata = Some(doc_embedded_meta);
                            }
                            Ok(BatchedAdd {
                                seq_id: record.log_offset.try_into()?,
                                embedding_id: &record.record.id,
                                metadata,
                                document: record.record.document.as_deref(),
                            })
                        })
                        .collect::<Result<Vec<BatchedAdd<'_>>, SqliteMetadataError>>()?;
                    schema_modified |=
                        Self::apply_add_run(tx, segment_id, &run, &mut schema).await?;
                    index = end;
                }
                Operation::Update => {
                    let mut metadata_owned = record.record.metadata.clone();
                    if let Some(doc) = &record.record.document {
                        let mut doc_embedded_meta = metadata_owned.unwrap_or_default();
                        doc_embedded_meta.insert(
                            CHROMA_DOCUMENT_KEY.to_string(),
                            UpdateMetadataValue::Str(doc.clone()),
                        );
                        metadata_owned = Some(doc_embedded_meta);
                    }
                    if let Some(offset_id) = Self::update_record(
                        tx,
                        segment_id,
                        log_offset_unsigned,
                        record.record.id.clone(),
                    )
                    .await?
                    {
                        if let Some(meta) = metadata_owned {
                            for (key, value) in meta.iter() {
                                if Self::ensure_schema_for_update_value(&mut schema, key, value) {
                                    schema_modified = true;
                                }
                            }
                            Self::write_metadata(tx, offset_id, meta).await?;
                        }

                        if let Some(doc) = &record.record.document {
                            Self::delete_document(tx, offset_id).await?;
                            Self::add_document(tx, offset_id, doc.clone()).await?;
                        }
                    }
                    index += 1;
                }
                Operation::Upsert => {
                    let mut metadata_owned = record.record.metadata.clone();
                    if let Some(doc) = &record.record.document {
                        let mut doc_embedded_meta = metadata_owned.unwrap_or_default();
                        doc_embedded_meta.insert(
                            CHROMA_DOCUMENT_KEY.to_string(),
                            UpdateMetadataValue::Str(doc.clone()),
                        );
                        metadata_owned = Some(doc_embedded_meta);
                    }
                    let offset_id = Self::upsert_record(
                        tx,
                        segment_id,
                        log_offset_unsigned,
                        record.record.id.clone(),
                    )
                    .await?;

                    if let Some(meta) = metadata_owned {
                        for (key, value) in meta.iter() {
                            if Self::ensure_schema_for_update_value(&mut schema, key, value) {
                                schema_modified = true;
                            }
                        }
                        Self::write_metadata(tx, offset_id, meta).await?;
                    }

                    if let Some(doc) = &record.record.document {
                        Self::delete_document(tx, offset_id).await?;
                        Self::add_document(tx, offset_id, doc.clone()).await?;
                    }
                    index += 1;
                }
                Operation::Delete => {
                    if let Some(offset_id) =
                        Self::delete_record(tx, segment_id, record.record.id.clone()).await?
                    {
                        delete_metadata::<EmbeddingMetadata, _, _>(tx, offset_id).await?;
                        delete_array_metadata(tx, offset_id).await?;
                        Self::delete_document(tx, offset_id).await?;
                    }
                    index += 1;
                }
            }
        }

        Self::upsert_max_seq_id(tx, segment_id, max_seq_id).await?;

        Ok(ApplyLogsOutcome {
            schema_update: if schema_modified { schema } else { None },
        })
    }
}

trait IntoSqliteExpr {
    /// Evaluate to a binary integer (0/1) indicating boolean value
    /// We cannot directly use a boolean value because `Any` and `All` aggregation does not exist
    /// We need to use `Min` and `Max` as a workaround
    /// In SQLite, boolean can be implicitly treated as binary integer
    fn eval(&self) -> SimpleExpr;
}

impl IntoSqliteExpr for Where {
    fn eval(&self) -> SimpleExpr {
        match self {
            Where::Composite(expr) => expr.eval(),
            Where::Document(expr) => expr.eval(),
            Where::Metadata(expr) => {
                // Local chroma is mixing the usage of int and float
                match &expr.comparison {
                    MetadataComparison::Set(op, MetadataSetValue::Int(is)) => {
                        let alt = MetadataExpression {
                            key: expr.key.clone(),
                            comparison: MetadataComparison::Set(
                                op.clone(),
                                MetadataSetValue::Float(
                                    is.iter().cloned().map(|i| i as f64).collect(),
                                ),
                            ),
                        };
                        match op {
                            SetOperator::In => expr.eval().or(alt.eval()),
                            SetOperator::NotIn => expr.eval().and(alt.eval()),
                        }
                    }
                    MetadataComparison::Set(op, MetadataSetValue::Float(fs)) => {
                        let alt = MetadataExpression {
                            key: expr.key.clone(),
                            comparison: MetadataComparison::Set(
                                op.clone(),
                                MetadataSetValue::Int(
                                    fs.iter().cloned().map(|f| f as i64).collect(),
                                ),
                            ),
                        };
                        match op {
                            SetOperator::In => expr.eval().or(alt.eval()),
                            SetOperator::NotIn => expr.eval().and(alt.eval()),
                        }
                    }
                    // since the metadata expr eval handles the union in case of int and float, we can just pass through
                    _ => expr.eval(),
                }
            }
        }
    }
}

// this function creates a union subquery for int and float queries
// this utilizes index on int and float columns separately and combines results after
// for better performance

// then on Where::eval(), directly eval the subquery instead of using the OR logic
fn create_union_subquery_for_int_float_ops(
    key: String,
    op: PrimitiveOperator,
    val: MetadataValue,
) -> sea_query::SelectStatement {
    let key_col = Expr::col((EmbeddingMetadata::Table, EmbeddingMetadata::Key));
    let key_cond = key_col.clone().eq(key).and(key_col.is_not_null());

    let mut subq1 = Query::select()
        .column(EmbeddingMetadata::Id)
        .from(EmbeddingMetadata::Table)
        .and_where(key_cond.clone())
        .to_owned();

    let mut subq2 = Query::select()
        .column(EmbeddingMetadata::Id)
        .from(EmbeddingMetadata::Table)
        .and_where(key_cond)
        .to_owned();

    // if val is int or float, create two variables, i and f and based on which one convert it to the other type
    let (i, f) = match val {
        MetadataValue::Int(i) => (i, i as f64),
        MetadataValue::Float(f) => (f as i64, f),
        // if val is not int or float, return the subquery as is, no union necessary
        _ => return subq1,
    };

    let int_col = Expr::col((EmbeddingMetadata::Table, EmbeddingMetadata::IntValue));
    let float_col = Expr::col((EmbeddingMetadata::Table, EmbeddingMetadata::FloatValue));

    match op {
        PrimitiveOperator::Equal => {
            subq1.and_where(int_col.eq(i));
            subq2.and_where(float_col.eq(f));
        }
        PrimitiveOperator::NotEqual => {
            subq1.and_where(int_col.eq(i));
            subq2.and_where(float_col.eq(f));
        }
        PrimitiveOperator::GreaterThan => {
            subq1.and_where(int_col.gt(i));
            subq2.and_where(float_col.gt(f));
        }
        PrimitiveOperator::GreaterThanOrEqual => {
            subq1.and_where(int_col.gte(i));
            subq2.and_where(float_col.gte(f));
        }
        PrimitiveOperator::LessThan => {
            subq1.and_where(int_col.lt(i));
            subq2.and_where(float_col.lt(f));
        }
        PrimitiveOperator::LessThanOrEqual => {
            subq1.and_where(int_col.lte(i));
            subq2.and_where(float_col.lte(f));
        }
    }

    subq1.union(sea_query::UnionType::Distinct, subq2);

    subq1
}

impl IntoSqliteExpr for CompositeExpression {
    fn eval(&self) -> SimpleExpr {
        match self.operator {
            BooleanOperator::And => {
                let mut expr = SimpleExpr::Value(sea_query::Value::Bool(Some(true)));
                for child in &self.children {
                    expr = Expr::expr(expr).and(child.eval());
                }
                expr
            }
            BooleanOperator::Or => {
                let mut expr = SimpleExpr::Value(sea_query::Value::Bool(Some(false)));
                for child in &self.children {
                    expr = Expr::expr(expr).or(child.eval());
                }
                expr
            }
        }
    }
}

impl IntoSqliteExpr for DocumentExpression {
    fn eval(&self) -> SimpleExpr {
        let subq = Query::select()
            .column(EmbeddingFulltextSearch::Rowid)
            .from(EmbeddingFulltextSearch::Table)
            .and_where(match self.operator {
                DocumentOperator::Contains | DocumentOperator::NotContains => {
                    Expr::col(EmbeddingFulltextSearch::StringValue).like(
                        LikeExpr::new(format!(
                            "%{}%",
                            self.pattern
                                .replace("\\", "\\\\") // escape user-provided backslashes
                                .replace("%", "\\%") // escape % characters
                                .replace("_", "\\_") // escape _ characters
                        ))
                        .escape('\\'),
                    )
                }
                DocumentOperator::Regex | DocumentOperator::NotRegex => Expr::cust_with_exprs(
                    "? REGEXP ?",
                    [
                        Expr::col(EmbeddingFulltextSearch::StringValue).into(),
                        Expr::value(&self.pattern),
                    ],
                ),
            })
            .to_owned();
        match self.operator {
            DocumentOperator::Contains | DocumentOperator::Regex => {
                Expr::col((Embeddings::Table, Embeddings::Id)).in_subquery(subq)
            }
            DocumentOperator::NotContains | DocumentOperator::NotRegex => {
                Expr::col((Embeddings::Table, Embeddings::Id)).not_in_subquery(subq)
            }
        }
    }
}

impl IntoSqliteExpr for MetadataExpression {
    fn eval(&self) -> SimpleExpr {
        let key_col = Expr::col((EmbeddingMetadata::Table, EmbeddingMetadata::Key));
        let key_cond = key_col
            .clone()
            .eq(self.key.to_string())
            .and(key_col.is_not_null());
        match &self.comparison {
            MetadataComparison::Primitive(op, val) => {
                let (col, sval) = match val {
                    MetadataValue::Bool(b) => (EmbeddingMetadata::BoolValue, Expr::val(*b)),
                    MetadataValue::Int(i) => (EmbeddingMetadata::IntValue, Expr::val(*i)),
                    MetadataValue::Float(f) => (EmbeddingMetadata::FloatValue, Expr::val(*f)),
                    MetadataValue::Str(s) => (EmbeddingMetadata::StringValue, Expr::val(s)),
                    MetadataValue::SparseVector(_) => {
                        unimplemented!("Comparision with sparse vector is not allowed")
                    }
                    MetadataValue::BoolArray(_)
                    | MetadataValue::IntArray(_)
                    | MetadataValue::FloatArray(_)
                    | MetadataValue::StringArray(_) => {
                        unimplemented!(
                            "Primitive comparison with array metadata values is not supported"
                        )
                    }
                };
                let scol = Expr::col((EmbeddingMetadata::Table, col));
                let mut subq = Query::select()
                    .column(EmbeddingMetadata::Id)
                    .from(EmbeddingMetadata::Table)
                    .and_where(key_cond.clone())
                    .to_owned();

                match op {
                    PrimitiveOperator::Equal => {
                        if matches!(val, MetadataValue::Int(_) | MetadataValue::Float(_)) {
                            subq = create_union_subquery_for_int_float_ops(
                                self.key.clone(),
                                op.clone(),
                                val.clone(),
                            );
                        } else {
                            subq.and_where(scol.eq(sval));
                        }
                        Expr::col((Embeddings::Table, Embeddings::Id)).in_subquery(subq)
                    }
                    PrimitiveOperator::NotEqual => {
                        if matches!(val, MetadataValue::Int(_) | MetadataValue::Float(_)) {
                            subq = create_union_subquery_for_int_float_ops(
                                self.key.clone(),
                                op.clone(),
                                val.clone(),
                            );
                        } else {
                            subq.and_where(scol.eq(sval));
                        }
                        Expr::col((Embeddings::Table, Embeddings::Id)).not_in_subquery(subq)
                    }
                    PrimitiveOperator::GreaterThan => {
                        if matches!(val, MetadataValue::Int(_) | MetadataValue::Float(_)) {
                            subq = create_union_subquery_for_int_float_ops(
                                self.key.clone(),
                                op.clone(),
                                val.clone(),
                            );
                        } else {
                            subq.and_where(scol.gt(sval));
                        }
                        Expr::col((Embeddings::Table, Embeddings::Id)).in_subquery(subq)
                    }
                    PrimitiveOperator::GreaterThanOrEqual => {
                        if matches!(val, MetadataValue::Int(_) | MetadataValue::Float(_)) {
                            subq = create_union_subquery_for_int_float_ops(
                                self.key.clone(),
                                op.clone(),
                                val.clone(),
                            );
                        } else {
                            subq.and_where(scol.gte(sval));
                        }
                        Expr::col((Embeddings::Table, Embeddings::Id)).in_subquery(subq)
                    }
                    PrimitiveOperator::LessThan => {
                        if matches!(val, MetadataValue::Int(_) | MetadataValue::Float(_)) {
                            subq = create_union_subquery_for_int_float_ops(
                                self.key.clone(),
                                op.clone(),
                                val.clone(),
                            );
                        } else {
                            subq.and_where(scol.lt(sval));
                        }
                        Expr::col((Embeddings::Table, Embeddings::Id)).in_subquery(subq)
                    }
                    PrimitiveOperator::LessThanOrEqual => {
                        if matches!(val, MetadataValue::Int(_) | MetadataValue::Float(_)) {
                            subq = create_union_subquery_for_int_float_ops(
                                self.key.clone(),
                                op.clone(),
                                val.clone(),
                            );
                        } else {
                            subq.and_where(scol.lte(sval));
                        }
                        Expr::col((Embeddings::Table, Embeddings::Id)).in_subquery(subq)
                    }
                }
            }
            MetadataComparison::Set(op, vals) => {
                let (col, svals) = match vals {
                    MetadataSetValue::Bool(bs) => (
                        EmbeddingMetadata::BoolValue,
                        bs.iter().cloned().map(Expr::val).collect::<Vec<_>>(),
                    ),
                    MetadataSetValue::Int(is) => (
                        EmbeddingMetadata::IntValue,
                        is.iter().cloned().map(Expr::val).collect::<Vec<_>>(),
                    ),
                    MetadataSetValue::Float(fs) => (
                        EmbeddingMetadata::FloatValue,
                        fs.iter().cloned().map(Expr::val).collect::<Vec<_>>(),
                    ),
                    MetadataSetValue::Str(ss) => (
                        EmbeddingMetadata::StringValue,
                        ss.iter().cloned().map(Expr::val).collect::<Vec<_>>(),
                    ),
                };
                let scol = Expr::col((EmbeddingMetadata::Table, col));
                let subq = Query::select()
                    .column(EmbeddingMetadata::Id)
                    .from(EmbeddingMetadata::Table)
                    .and_where(key_cond.clone())
                    .and_where(scol.is_in(svals))
                    .to_owned();

                match op {
                    SetOperator::In => {
                        Expr::col((Embeddings::Table, Embeddings::Id)).in_subquery(subq)
                    }
                    SetOperator::NotIn => {
                        Expr::col((Embeddings::Table, Embeddings::Id)).not_in_subquery(subq)
                    }
                }
            }
            MetadataComparison::ArrayContains(contains_op, val) => {
                // Array contains: arrays are stored exploded in the separate
                // `embedding_metadata_array` table (one row per element).
                // A contains check is an equality lookup on the scalar value.
                let (col, sval) = match val {
                    MetadataValue::Bool(b) => (EmbeddingMetadataArray::BoolValue, Expr::val(*b)),
                    MetadataValue::Int(i) => (EmbeddingMetadataArray::IntValue, Expr::val(*i)),
                    MetadataValue::Float(f) => (EmbeddingMetadataArray::FloatValue, Expr::val(*f)),
                    MetadataValue::Str(s) => (EmbeddingMetadataArray::StringValue, Expr::val(s)),
                    _ => unreachable!("ArrayContains only supports scalar metadata values"),
                };
                let arr_key_col =
                    Expr::col((EmbeddingMetadataArray::Table, EmbeddingMetadataArray::Key));
                let arr_key_cond = arr_key_col
                    .clone()
                    .eq(self.key.to_string())
                    .and(arr_key_col.is_not_null());
                let scol = Expr::col((EmbeddingMetadataArray::Table, col));
                let subq = Query::select()
                    .column(EmbeddingMetadataArray::Id)
                    .from(EmbeddingMetadataArray::Table)
                    .and_where(arr_key_cond)
                    .and_where(scol.eq(sval))
                    .to_owned();

                match contains_op {
                    ContainsOperator::Contains => {
                        Expr::col((Embeddings::Table, Embeddings::Id)).in_subquery(subq)
                    }
                    ContainsOperator::NotContains => {
                        Expr::col((Embeddings::Table, Embeddings::Id)).not_in_subquery(subq)
                    }
                }
            }
        }
    }
}

#[derive(Clone, Debug)]
pub struct SqliteMetadataReader {
    pub db: SqliteDb,
}

impl SqliteMetadataReader {
    pub fn new(db: SqliteDb) -> Self {
        Self { db }
    }

    /// Accumulate an exploded array element into the metadata map.
    ///
    /// Column layout: 0=id, 1=key, 2=string_value, 3=int_value, 4=float_value, 5=bool_value
    fn accumulate_array_value(
        metadata: &mut HashMap<String, MetadataValue>,
        key: &str,
        row: &sqlx::sqlite::SqliteRow,
    ) -> Result<(), SqliteMetadataError> {
        if let Ok(Some(s)) = row.try_get::<Option<String>, _>(2) {
            match metadata.get_mut(key) {
                Some(MetadataValue::StringArray(arr)) => arr.push(s),
                _ => {
                    metadata.insert(key.to_string(), MetadataValue::StringArray(vec![s]));
                }
            }
        } else if let Ok(Some(i)) = row.try_get::<Option<i64>, _>(3) {
            match metadata.get_mut(key) {
                Some(MetadataValue::IntArray(arr)) => arr.push(i),
                _ => {
                    metadata.insert(key.to_string(), MetadataValue::IntArray(vec![i]));
                }
            }
        } else if let Ok(Some(f)) = row.try_get::<Option<f64>, _>(4) {
            match metadata.get_mut(key) {
                Some(MetadataValue::FloatArray(arr)) => arr.push(f),
                _ => {
                    metadata.insert(key.to_string(), MetadataValue::FloatArray(vec![f]));
                }
            }
        } else if let Ok(Some(b)) = row.try_get::<Option<bool>, _>(5) {
            match metadata.get_mut(key) {
                Some(MetadataValue::BoolArray(arr)) => arr.push(b),
                _ => {
                    metadata.insert(key.to_string(), MetadataValue::BoolArray(vec![b]));
                }
            }
        }
        Ok(())
    }

    pub async fn current_max_seq_id(
        &self,
        segment_id: &SegmentUuid,
    ) -> Result<u64, SqliteMetadataError> {
        let (sql, values) = Query::select()
            .column(MaxSeqId::SeqId)
            .from(MaxSeqId::Table)
            .and_where(Expr::col(MaxSeqId::SegmentId).eq(segment_id.to_string()))
            .build_sqlx(SqliteQueryBuilder);
        let row_opt = sqlx::query_with(&sql, values)
            .fetch_optional(self.db.get_conn())
            .await?;
        Ok(row_opt
            .map(|row| row.try_get::<u64, _>(0))
            .transpose()?
            .unwrap_or_default())
    }

    pub async fn count(
        &self,
        Count {
            scan: Scan {
                collection_and_segments,
                ..
            },
            ..
        }: Count,
    ) -> Result<CountResult, SqliteMetadataError> {
        let (sql, values) = Query::select()
            .expr(Func::count(Expr::col(Embeddings::Id)))
            .from(Embeddings::Table)
            .and_where(
                Expr::col(Embeddings::SegmentId)
                    .eq(collection_and_segments.metadata_segment.id.to_string()),
            )
            .build_sqlx(SqliteQueryBuilder);

        // Count should yield exactly one row with exactly one column
        let count = sqlx::query_with(&sql, values)
            .fetch_one(self.db.get_conn())
            .await?
            .try_get(0)?;
        Ok(CountResult {
            count,
            pulled_log_bytes: 0,
        })
    }

    pub async fn get(
        &self,
        Get {
            scan: Scan {
                collection_and_segments,
                ..
            },
            filter: Filter {
                query_ids,
                where_clause,
            },
            limit: Limit { offset, limit },
            proj: Projection {
                document, metadata, ..
            },
        }: Get,
    ) -> Result<GetResult, SqliteMetadataError> {
        let mut filter_limit_query = Query::select();
        filter_limit_query.columns([
            (Embeddings::Table, Embeddings::Id),
            (Embeddings::Table, Embeddings::EmbeddingId),
        ]);
        filter_limit_query.from(Embeddings::Table).and_where(
            Expr::col((Embeddings::Table, Embeddings::SegmentId))
                .eq(collection_and_segments.metadata_segment.id.to_string()),
        );

        if let Some(ids) = &query_ids {
            filter_limit_query
                .cond_where(Expr::col((Embeddings::Table, Embeddings::EmbeddingId)).is_in(ids));
        }

        if let Some(whr) = &where_clause {
            filter_limit_query.distinct().cond_where(whr.eval());
        }

        filter_limit_query
            .order_by((Embeddings::Table, Embeddings::Id), sea_query::Order::Asc)
            .offset(offset as u64)
            .limit(limit.unwrap_or(u32::MAX) as u64);

        let alias = Alias::new(SUBQ_ALIAS);
        let mut projection_query = Query::select();
        projection_query
            .columns([
                (alias.clone(), Embeddings::Id),
                (alias.clone(), Embeddings::EmbeddingId),
            ])
            .from_subquery(filter_limit_query, alias.clone());

        if document || metadata {
            projection_query
                .left_join(
                    EmbeddingMetadata::Table,
                    Expr::col((alias.clone(), Embeddings::Id))
                        .equals((EmbeddingMetadata::Table, EmbeddingMetadata::Id)),
                )
                .columns(
                    [
                        EmbeddingMetadata::Key,
                        EmbeddingMetadata::StringValue,
                        EmbeddingMetadata::IntValue,
                        EmbeddingMetadata::FloatValue,
                        EmbeddingMetadata::BoolValue,
                    ]
                    .map(|c| (EmbeddingMetadata::Table, c)),
                );
        }

        let (sql, values) = projection_query.build_sqlx(SqliteQueryBuilder);

        let rows = sqlx::query_with(&sql, values)
            .fetch_all(self.db.get_conn())
            .await?;

        let mut records = BTreeMap::new();

        for row in rows {
            let offset_id: u32 = row.try_get(0)?;
            let user_id: String = row.try_get(1)?;
            let record = records.entry(offset_id).or_insert(ProjectionRecord {
                id: user_id,
                document: None,
                embedding: None,
                metadata: (document || metadata).then_some(HashMap::new()),
            });

            if document || metadata {
                if let Ok(key) = row.try_get::<String, _>(2) {
                    if let Some(metadata) = record.metadata.as_mut() {
                        if let Ok(Some(s)) = row.try_get(3) {
                            metadata.insert(key.clone(), MetadataValue::Str(s));
                        } else if let Ok(Some(i)) = row.try_get(4) {
                            metadata.insert(key.clone(), MetadataValue::Int(i));
                        } else if let Ok(Some(f)) = row.try_get(5) {
                            metadata.insert(key.clone(), MetadataValue::Float(f));
                        } else if let Ok(Some(b)) = row.try_get(6) {
                            metadata.insert(key, MetadataValue::Bool(b));
                        }
                    }
                }
            }
        }

        // Fetch array metadata from the separate array table and merge
        // into the records we already have.
        if metadata && !records.is_empty() {
            let offset_ids: Vec<u32> = records.keys().copied().collect();
            let (arr_sql, arr_vals) = Query::select()
                .columns([
                    EmbeddingMetadataArray::Id,
                    EmbeddingMetadataArray::Key,
                    EmbeddingMetadataArray::StringValue,
                    EmbeddingMetadataArray::IntValue,
                    EmbeddingMetadataArray::FloatValue,
                    EmbeddingMetadataArray::BoolValue,
                ])
                .from(EmbeddingMetadataArray::Table)
                .and_where(
                    Expr::col(EmbeddingMetadataArray::Id)
                        .is_in(offset_ids.iter().copied().map(|id| id as i64)),
                )
                .build_sqlx(SqliteQueryBuilder);

            let arr_rows = sqlx::query_with(&arr_sql, arr_vals)
                .fetch_all(self.db.get_conn())
                .await?;

            for row in arr_rows {
                let offset_id: u32 = row.try_get(0)?;
                let key: String = row.try_get(1)?;
                if let Some(record) = records.get_mut(&offset_id) {
                    if let Some(md) = record.metadata.as_mut() {
                        Self::accumulate_array_value(md, &key, &row)?;
                    }
                }
            }
        }

        Ok(GetResult {
            pulled_log_bytes: 0,
            result: ProjectionOutput {
                records: records
                    .into_values()
                    .map(|mut rec| {
                        if let Some(mut meta) = rec.metadata.take() {
                            if let Some(MetadataValue::Str(doc)) = meta.remove(CHROMA_DOCUMENT_KEY)
                            {
                                rec.document = Some(doc);
                            }
                            if !meta.is_empty() {
                                rec.metadata = Some(meta)
                            }
                        }
                        rec
                    })
                    .collect(),
            },
        })
    }
}

#[cfg(test)]
mod tests {
    use super::{SqliteMetadataReader, SqliteMetadataWriter};
    use crate::test::TestReferenceSegment;
    use chroma_sqlite::db::test_utils::get_new_sqlite_db;
    use chroma_types::{
        operator::{Filter, Limit, Projection, Scan},
        plan::{Count, Get, ReadLevel},
        strategies::{any_collection_data_and_where_filter, TestCollectionData},
        Chunk, CollectionAndSegments, ContainsOperator, DocumentOperator, LogRecord,
        MetadataComparison, MetadataExpression, MetadataValue, Operation, OperationRecord,
        PrimitiveOperator, Schema, SegmentUuid, UpdateMetadata, UpdateMetadataValue, Where,
    };
    use proptest::prelude::*;
    use sqlx::Row;
    use std::collections::{BTreeMap, HashMap};
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
    use std::sync::OnceLock;
    use std::time::Instant;
    use tokio::runtime::Runtime;

    proptest! {
        #[test]
        fn test_count(
            test_data in any::<TestCollectionData>()
        ) {
            let runtime = Runtime::new().expect("Should be able to start tokio runtime");
            let mut ref_seg = TestReferenceSegment::default();
            let sqlite_seg_writer = SqliteMetadataWriter {
                db: runtime.block_on(get_new_sqlite_db())
            };

            let metadata_seg_id = test_data.collection_and_segments.metadata_segment.id;
            ref_seg.apply_logs(test_data.logs.clone(), metadata_seg_id);
            let mut tx = runtime.block_on(sqlite_seg_writer.begin()).expect("Should be able to start transaction");
            let data: Chunk<LogRecord> = Chunk::new(test_data.logs.clone().into());
            runtime.block_on(sqlite_seg_writer.apply_logs(
                data,
                metadata_seg_id,
                test_data
                    .collection_and_segments
                    .collection
                    .schema
                    .clone(),
                &mut *tx,
            ))
            .expect("Should be able to apply logs");
            runtime.block_on(tx.commit()).expect("Should be able to commit log");

            let sqlite_seg_reader = SqliteMetadataReader {
                db: sqlite_seg_writer.db
            };
            let plan = Count { scan: Scan { collection_and_segments: test_data.collection_and_segments.clone(), shard_index: 0, num_shards: 1, log_upper_bound_offset: 0 }, read_level: ReadLevel::default() };
            let ref_count = ref_seg.count(plan.clone()).expect("Count should not fail").count;
            let sqlite_count = runtime.block_on(sqlite_seg_reader.count(plan)).expect("Count should not fail").count;
            assert_eq!(sqlite_count, ref_count);
        }
    }

    proptest! {
        #[test]
        fn test_get(
            (test_data, where_clause) in any_collection_data_and_where_filter()
        ) {
            let runtime = Runtime::new().expect("Should be able to start tokio runtime");
            let mut ref_seg = TestReferenceSegment::default();
            let sqlite_seg_writer = SqliteMetadataWriter {
                db: runtime.block_on(get_new_sqlite_db())
            };

            let metadata_seg_id = test_data.collection_and_segments.metadata_segment.id;
            ref_seg.apply_logs(test_data.logs.clone(), metadata_seg_id);
            let mut tx = runtime.block_on(sqlite_seg_writer.begin()).expect("Should be able to start transaction");
            let data: Chunk<LogRecord> = Chunk::new(test_data.logs.clone().into());
            runtime.block_on(sqlite_seg_writer.apply_logs(
                data,
                metadata_seg_id,
                test_data
                    .collection_and_segments
                    .collection
                    .schema
                    .clone(),
                &mut *tx,
            ))
            .expect("Should be able to apply logs");
            runtime.block_on(tx.commit()).expect("Should be able to commit log");

            let sqlite_seg_reader = SqliteMetadataReader {
                db: sqlite_seg_writer.db
            };

            let plan = Get {
                scan: Scan {
                    collection_and_segments: test_data.collection_and_segments.clone(),
                    shard_index: 0,
                    num_shards: 1,
                    log_upper_bound_offset: 0,
                },
                filter: Filter {
                    query_ids: None,
                    where_clause: Some(where_clause.clause),
                },
                limit: Limit {
                    offset: 3,
                    limit: Some(6),
                },
                proj: Projection {
                    document: true,
                    embedding: false,
                    metadata: true,
                },
            };
            let ref_get = ref_seg.get(plan.clone()).expect("Get should not fail");
            let sqlite_get = runtime.block_on(sqlite_seg_reader.get(plan)).expect("Get should not fail");
            assert_eq!(sqlite_get, ref_get);
        }
    }

    #[tokio::test]
    async fn test_metadata_key_null_edge_case() {
        let mut ref_seg = TestReferenceSegment::default();
        let sqlite_seg_writer = SqliteMetadataWriter {
            db: get_new_sqlite_db().await,
        };

        let mut logs = Vec::new();
        let mut metadata1 = HashMap::new();
        metadata1.insert(
            "test_key".to_string(),
            UpdateMetadataValue::Str("test_value".to_string()),
        );

        let mut metadata2 = HashMap::new();
        metadata2.insert("test_key".to_string(), UpdateMetadataValue::None);

        logs.push(LogRecord {
            log_offset: 0,
            record: OperationRecord {
                id: "id1".to_string(),
                metadata: Some(metadata1),
                document: None,
                operation: Operation::Add,
                embedding: None,
                encoding: None,
            },
        });

        logs.push(LogRecord {
            log_offset: 1,
            record: OperationRecord {
                id: "id2".to_string(),
                metadata: Some(metadata2),
                document: None,
                operation: Operation::Add,
                embedding: None,
                encoding: None,
            },
        });

        let collection_and_segments = CollectionAndSegments::test(3);
        let metadata_seg_id = collection_and_segments.metadata_segment.id;

        ref_seg.apply_logs(logs.clone(), metadata_seg_id);
        let mut tx = sqlite_seg_writer
            .begin()
            .await
            .expect("Should be able to start transaction");
        let data: Chunk<LogRecord> = Chunk::new(logs.into());
        sqlite_seg_writer
            .apply_logs(
                data,
                metadata_seg_id,
                collection_and_segments.collection.schema.clone(),
                &mut *tx,
            )
            .await
            .expect("Should be able to apply logs");
        tx.commit().await.expect("Should be able to commit log");

        let sqlite_seg_reader = SqliteMetadataReader {
            db: sqlite_seg_writer.db,
        };

        let where_clause = Where::Metadata(MetadataExpression {
            key: "test_key".to_string(),
            comparison: MetadataComparison::Primitive(
                PrimitiveOperator::Equal,
                MetadataValue::Str("test_value".to_string()),
            ),
        });

        let plan = Get {
            scan: Scan {
                collection_and_segments: collection_and_segments.clone(),
                shard_index: 0,
                num_shards: 1,
                log_upper_bound_offset: 0,
            },
            filter: Filter {
                query_ids: None,
                where_clause: Some(where_clause),
            },
            limit: Limit {
                offset: 0,
                limit: None,
            },
            proj: Projection {
                document: false,
                embedding: false,
                metadata: true,
            },
        };

        let ref_get = ref_seg.get(plan.clone()).expect("Get should not fail");
        let sqlite_get = sqlite_seg_reader
            .get(plan)
            .await
            .expect("Get should not fail");
        assert_eq!(sqlite_get, ref_get);
        assert_eq!(ref_get.result.records.len(), 1);
        assert_eq!(ref_get.result.records[0].id, "id1");

        // Test not equal, to ensure null metadata is also returned for key
        let where_clause2 = Where::Metadata(MetadataExpression {
            key: "test_key".to_string(),
            comparison: MetadataComparison::Primitive(
                PrimitiveOperator::NotEqual,
                MetadataValue::Str("failing_value".to_string()),
            ),
        });

        let plan2 = Get {
            scan: Scan {
                collection_and_segments: collection_and_segments.clone(),
                shard_index: 0,
                num_shards: 1,
                log_upper_bound_offset: 0,
            },
            filter: Filter {
                query_ids: None,
                where_clause: Some(where_clause2),
            },
            limit: Limit {
                offset: 0,
                limit: None,
            },
            proj: Projection {
                document: false,
                embedding: false,
                metadata: true,
            },
        };

        let ref_get2 = ref_seg.get(plan2.clone()).expect("Get should not fail");
        let sqlite_get2 = sqlite_seg_reader
            .get(plan2)
            .await
            .expect("Get should not fail");
        assert_eq!(sqlite_get2, ref_get2);
        assert_eq!(ref_get2.result.records.len(), 2);
        assert_eq!(ref_get2.result.records[0].id, "id1");
        assert_eq!(ref_get2.result.records[1].id, "id2");
    }

    #[tokio::test]
    async fn test_fts_match_no_metadata_match() {
        let mut ref_seg = TestReferenceSegment::default();
        let sqlite_seg_writer = SqliteMetadataWriter {
            db: get_new_sqlite_db().await,
        };

        let mut logs = Vec::new();
        let mut metadata = HashMap::new();
        metadata.insert(
            "test_key".to_string(),
            UpdateMetadataValue::Str("different_value".to_string()),
        );

        logs.push(LogRecord {
            log_offset: 0,
            record: OperationRecord {
                id: "id1".to_string(),
                metadata: Some(metadata),
                document: Some("test document content".to_string()),
                operation: Operation::Add,
                embedding: None,
                encoding: None,
            },
        });

        let collection_and_segments = CollectionAndSegments::test(3);
        let metadata_seg_id = collection_and_segments.metadata_segment.id;

        ref_seg.apply_logs(logs.clone(), metadata_seg_id);
        let mut tx = sqlite_seg_writer
            .begin()
            .await
            .expect("Should be able to start transaction");
        let data: Chunk<LogRecord> = Chunk::new(logs.into());
        sqlite_seg_writer
            .apply_logs(
                data,
                metadata_seg_id,
                collection_and_segments.collection.schema.clone(),
                &mut *tx,
            )
            .await
            .expect("Should be able to apply logs");
        tx.commit().await.expect("Should be able to commit log");

        let sqlite_seg_reader = SqliteMetadataReader {
            db: sqlite_seg_writer.db,
        };

        let fts_where_clause = Where::Document(chroma_types::DocumentExpression {
            pattern: "test document".to_string(),
            operator: DocumentOperator::Contains,
        });

        let metadata_where_clause = Where::Metadata(MetadataExpression {
            key: "test_key".to_string(),
            comparison: MetadataComparison::Primitive(
                PrimitiveOperator::Equal,
                MetadataValue::Str("test_value".to_string()),
            ),
        });

        let hybrid_where_clause = Where::Composite(chroma_types::CompositeExpression {
            operator: chroma_types::BooleanOperator::And,
            children: vec![
                Where::Document(chroma_types::DocumentExpression {
                    pattern: "test document".to_string(),
                    operator: DocumentOperator::Contains,
                }),
                Where::Metadata(MetadataExpression {
                    key: "test_key".to_string(),
                    comparison: MetadataComparison::Primitive(
                        PrimitiveOperator::Equal,
                        MetadataValue::Str("test_value".to_string()),
                    ),
                }),
            ],
        });

        let fts_plan = Get {
            scan: Scan {
                collection_and_segments: collection_and_segments.clone(),
                shard_index: 0,
                num_shards: 1,
                log_upper_bound_offset: 0,
            },
            filter: Filter {
                query_ids: None,
                where_clause: Some(fts_where_clause),
            },
            limit: Limit {
                offset: 0,
                limit: None,
            },
            proj: Projection {
                document: true,
                embedding: false,
                metadata: true,
            },
        };

        let ref_get = ref_seg.get(fts_plan.clone()).expect("Get should not fail");
        let sqlite_get = sqlite_seg_reader
            .get(fts_plan)
            .await
            .expect("Get should not fail");
        assert_eq!(sqlite_get, ref_get);
        assert_eq!(ref_get.result.records.len(), 1);
        assert_eq!(ref_get.result.records[0].id, "id1");

        // Test metadata where clause
        let metadata_plan = Get {
            scan: Scan {
                collection_and_segments: collection_and_segments.clone(),
                shard_index: 0,
                num_shards: 1,
                log_upper_bound_offset: 0,
            },
            filter: Filter {
                query_ids: None,
                where_clause: Some(metadata_where_clause),
            },
            limit: Limit {
                offset: 0,
                limit: None,
            },
            proj: Projection {
                document: false,
                embedding: false,
                metadata: true,
            },
        };

        let ref_get2 = ref_seg
            .get(metadata_plan.clone())
            .expect("Get should not fail");
        let sqlite_get2 = sqlite_seg_reader
            .get(metadata_plan)
            .await
            .expect("Get should not fail");
        assert_eq!(sqlite_get2, ref_get2);
        assert_eq!(ref_get2.result.records.len(), 0);

        let hybrid_plan = Get {
            scan: Scan {
                collection_and_segments: collection_and_segments.clone(),
                shard_index: 0,
                num_shards: 1,
                log_upper_bound_offset: 0,
            },
            filter: Filter {
                query_ids: None,
                where_clause: Some(hybrid_where_clause),
            },
            limit: Limit {
                offset: 0,
                limit: None,
            },
            proj: Projection {
                document: true,
                embedding: false,
                metadata: true,
            },
        };

        let ref_get = ref_seg
            .get(hybrid_plan.clone())
            .expect("Get should not fail");
        let sqlite_get = sqlite_seg_reader
            .get(hybrid_plan)
            .await
            .expect("Get should not fail");
        assert_eq!(sqlite_get, ref_get);

        // no results bc fts matches but metadata does not
        assert_eq!(ref_get.result.records.len(), 0);
    }

    /// Helper: create logs, write them, and return reader + collection_and_segments.
    async fn setup_with_logs(
        logs: Vec<LogRecord>,
    ) -> (SqliteMetadataReader, CollectionAndSegments) {
        let writer = SqliteMetadataWriter {
            db: get_new_sqlite_db().await,
        };
        let cas = CollectionAndSegments::test(3);
        let seg_id = cas.metadata_segment.id;
        let mut tx = writer.begin().await.expect("begin tx");
        writer
            .apply_logs(
                Chunk::new(logs.into()),
                seg_id,
                cas.collection.schema.clone(),
                &mut *tx,
            )
            .await
            .expect("apply logs");
        tx.commit().await.expect("commit");
        let reader = SqliteMetadataReader { db: writer.db };
        (reader, cas)
    }

    fn make_get_plan(cas: &CollectionAndSegments, where_clause: Option<Where>) -> Get {
        Get {
            scan: Scan {
                collection_and_segments: cas.clone(),
                shard_index: 0,
                num_shards: 1,
                log_upper_bound_offset: 0,
            },
            filter: Filter {
                query_ids: None,
                where_clause,
            },
            limit: Limit {
                offset: 0,
                limit: None,
            },
            proj: Projection {
                document: false,
                embedding: false,
                metadata: true,
            },
        }
    }

    #[tokio::test]
    async fn test_array_metadata_write_and_read() {
        // Write records with array metadata and read them back.
        let mut meta = HashMap::new();
        meta.insert(
            "tags".to_string(),
            UpdateMetadataValue::StringArray(vec!["action".to_string(), "comedy".to_string()]),
        );
        meta.insert(
            "scores".to_string(),
            UpdateMetadataValue::IntArray(vec![10, 20, 30]),
        );
        meta.insert(
            "scalar_key".to_string(),
            UpdateMetadataValue::Str("plain".to_string()),
        );

        let logs = vec![LogRecord {
            log_offset: 0,
            record: OperationRecord {
                id: "id1".to_string(),
                metadata: Some(meta),
                document: None,
                operation: Operation::Add,
                embedding: None,
                encoding: None,
            },
        }];

        let (reader, cas) = setup_with_logs(logs).await;
        let plan = make_get_plan(&cas, None);
        let result = reader.get(plan).await.expect("get");
        assert_eq!(result.result.records.len(), 1);

        let md = result.result.records[0]
            .metadata
            .as_ref()
            .expect("metadata present");

        // Scalar comes back as scalar.
        assert_eq!(
            md.get("scalar_key"),
            Some(&MetadataValue::Str("plain".to_string()))
        );

        // String array round-trips (order may vary within the array).
        match md.get("tags") {
            Some(MetadataValue::StringArray(arr)) => {
                let mut sorted = arr.clone();
                sorted.sort();
                assert_eq!(sorted, vec!["action", "comedy"]);
            }
            other => panic!("Expected StringArray for 'tags', got {:?}", other),
        }

        // Int array round-trips.
        match md.get("scores") {
            Some(MetadataValue::IntArray(arr)) => {
                let mut sorted = arr.clone();
                sorted.sort();
                assert_eq!(sorted, vec![10, 20, 30]);
            }
            other => panic!("Expected IntArray for 'scores', got {:?}", other),
        }
    }

    #[tokio::test]
    async fn test_array_contains_query() {
        // Two records: id1 has tags ["action", "comedy"], id2 has tags ["drama"].
        let mut meta1 = HashMap::new();
        meta1.insert(
            "tags".to_string(),
            UpdateMetadataValue::StringArray(vec!["action".to_string(), "comedy".to_string()]),
        );
        let mut meta2 = HashMap::new();
        meta2.insert(
            "tags".to_string(),
            UpdateMetadataValue::StringArray(vec!["drama".to_string()]),
        );

        let logs = vec![
            LogRecord {
                log_offset: 0,
                record: OperationRecord {
                    id: "id1".to_string(),
                    metadata: Some(meta1),
                    document: None,
                    operation: Operation::Add,
                    embedding: None,
                    encoding: None,
                },
            },
            LogRecord {
                log_offset: 1,
                record: OperationRecord {
                    id: "id2".to_string(),
                    metadata: Some(meta2),
                    document: None,
                    operation: Operation::Add,
                    embedding: None,
                    encoding: None,
                },
            },
        ];

        let (reader, cas) = setup_with_logs(logs).await;

        // $contains "action" → should match only id1
        let contains_action = Where::Metadata(MetadataExpression {
            key: "tags".to_string(),
            comparison: MetadataComparison::ArrayContains(
                ContainsOperator::Contains,
                MetadataValue::Str("action".to_string()),
            ),
        });
        let plan = make_get_plan(&cas, Some(contains_action));
        let result = reader.get(plan).await.expect("get");
        assert_eq!(result.result.records.len(), 1);
        assert_eq!(result.result.records[0].id, "id1");

        // $contains "drama" → should match only id2
        let contains_drama = Where::Metadata(MetadataExpression {
            key: "tags".to_string(),
            comparison: MetadataComparison::ArrayContains(
                ContainsOperator::Contains,
                MetadataValue::Str("drama".to_string()),
            ),
        });
        let plan = make_get_plan(&cas, Some(contains_drama));
        let result = reader.get(plan).await.expect("get");
        assert_eq!(result.result.records.len(), 1);
        assert_eq!(result.result.records[0].id, "id2");

        // $contains "unknown" → no matches
        let contains_none = Where::Metadata(MetadataExpression {
            key: "tags".to_string(),
            comparison: MetadataComparison::ArrayContains(
                ContainsOperator::Contains,
                MetadataValue::Str("unknown".to_string()),
            ),
        });
        let plan = make_get_plan(&cas, Some(contains_none));
        let result = reader.get(plan).await.expect("get");
        assert_eq!(result.result.records.len(), 0);
    }

    #[tokio::test]
    async fn test_array_not_contains_query() {
        // id1: tags=["action","comedy"], id2: tags=["drama"]
        let mut meta1 = HashMap::new();
        meta1.insert(
            "tags".to_string(),
            UpdateMetadataValue::StringArray(vec!["action".to_string(), "comedy".to_string()]),
        );
        let mut meta2 = HashMap::new();
        meta2.insert(
            "tags".to_string(),
            UpdateMetadataValue::StringArray(vec!["drama".to_string()]),
        );

        let logs = vec![
            LogRecord {
                log_offset: 0,
                record: OperationRecord {
                    id: "id1".to_string(),
                    metadata: Some(meta1),
                    document: None,
                    operation: Operation::Add,
                    embedding: None,
                    encoding: None,
                },
            },
            LogRecord {
                log_offset: 1,
                record: OperationRecord {
                    id: "id2".to_string(),
                    metadata: Some(meta2),
                    document: None,
                    operation: Operation::Add,
                    embedding: None,
                    encoding: None,
                },
            },
        ];

        let (reader, cas) = setup_with_logs(logs).await;

        // $not_contains "action" → should exclude id1, returning only id2
        let not_contains_action = Where::Metadata(MetadataExpression {
            key: "tags".to_string(),
            comparison: MetadataComparison::ArrayContains(
                ContainsOperator::NotContains,
                MetadataValue::Str("action".to_string()),
            ),
        });
        let plan = make_get_plan(&cas, Some(not_contains_action));
        let result = reader.get(plan).await.expect("get");
        assert_eq!(result.result.records.len(), 1);
        assert_eq!(result.result.records[0].id, "id2");
    }

    #[tokio::test]
    async fn test_array_int_contains_query() {
        // Test contains on integer arrays.
        let mut meta1 = HashMap::new();
        meta1.insert(
            "scores".to_string(),
            UpdateMetadataValue::IntArray(vec![1, 2, 3]),
        );
        let mut meta2 = HashMap::new();
        meta2.insert(
            "scores".to_string(),
            UpdateMetadataValue::IntArray(vec![4, 5]),
        );

        let logs = vec![
            LogRecord {
                log_offset: 0,
                record: OperationRecord {
                    id: "id1".to_string(),
                    metadata: Some(meta1),
                    document: None,
                    operation: Operation::Add,
                    embedding: None,
                    encoding: None,
                },
            },
            LogRecord {
                log_offset: 1,
                record: OperationRecord {
                    id: "id2".to_string(),
                    metadata: Some(meta2),
                    document: None,
                    operation: Operation::Add,
                    embedding: None,
                    encoding: None,
                },
            },
        ];

        let (reader, cas) = setup_with_logs(logs).await;

        // $contains 2 → id1 only
        let contains_2 = Where::Metadata(MetadataExpression {
            key: "scores".to_string(),
            comparison: MetadataComparison::ArrayContains(
                ContainsOperator::Contains,
                MetadataValue::Int(2),
            ),
        });
        let plan = make_get_plan(&cas, Some(contains_2));
        let result = reader.get(plan).await.expect("get");
        assert_eq!(result.result.records.len(), 1);
        assert_eq!(result.result.records[0].id, "id1");

        // $contains 5 → id2 only
        let contains_5 = Where::Metadata(MetadataExpression {
            key: "scores".to_string(),
            comparison: MetadataComparison::ArrayContains(
                ContainsOperator::Contains,
                MetadataValue::Int(5),
            ),
        });
        let plan = make_get_plan(&cas, Some(contains_5));
        let result = reader.get(plan).await.expect("get");
        assert_eq!(result.result.records.len(), 1);
        assert_eq!(result.result.records[0].id, "id2");
    }

    #[tokio::test]
    async fn test_array_metadata_update() {
        // Verify that updating an array replaces the old exploded rows.
        let mut meta_v1 = HashMap::new();
        meta_v1.insert(
            "tags".to_string(),
            UpdateMetadataValue::StringArray(vec!["old_a".to_string(), "old_b".to_string()]),
        );

        let mut meta_v2 = HashMap::new();
        meta_v2.insert(
            "tags".to_string(),
            UpdateMetadataValue::StringArray(vec!["new_x".to_string()]),
        );

        let logs = vec![
            LogRecord {
                log_offset: 0,
                record: OperationRecord {
                    id: "id1".to_string(),
                    metadata: Some(meta_v1),
                    document: None,
                    operation: Operation::Add,
                    embedding: None,
                    encoding: None,
                },
            },
            LogRecord {
                log_offset: 1,
                record: OperationRecord {
                    id: "id1".to_string(),
                    metadata: Some(meta_v2),
                    document: None,
                    operation: Operation::Update,
                    embedding: None,
                    encoding: None,
                },
            },
        ];

        let (reader, cas) = setup_with_logs(logs).await;

        // After update, $contains "old_a" should NOT match
        let contains_old = Where::Metadata(MetadataExpression {
            key: "tags".to_string(),
            comparison: MetadataComparison::ArrayContains(
                ContainsOperator::Contains,
                MetadataValue::Str("old_a".to_string()),
            ),
        });
        let plan = make_get_plan(&cas, Some(contains_old));
        let result = reader.get(plan).await.expect("get");
        assert_eq!(result.result.records.len(), 0);

        // $contains "new_x" should match
        let contains_new = Where::Metadata(MetadataExpression {
            key: "tags".to_string(),
            comparison: MetadataComparison::ArrayContains(
                ContainsOperator::Contains,
                MetadataValue::Str("new_x".to_string()),
            ),
        });
        let plan = make_get_plan(&cas, Some(contains_new));
        let result = reader.get(plan).await.expect("get");
        assert_eq!(result.result.records.len(), 1);
        assert_eq!(result.result.records[0].id, "id1");

        // Read back metadata to verify the array was replaced
        let plan = make_get_plan(&cas, None);
        let result = reader.get(plan).await.expect("get");
        let md = result.result.records[0]
            .metadata
            .as_ref()
            .expect("metadata");
        match md.get("tags") {
            Some(MetadataValue::StringArray(arr)) => {
                assert_eq!(arr, &vec!["new_x".to_string()]);
            }
            other => panic!("Expected StringArray, got {:?}", other),
        }
    }

    #[tokio::test]
    async fn test_mixed_scalar_and_array_metadata() {
        // Verify that scalar metadata (embedding_metadata table) and
        // array metadata (embedding_metadata_array table) coexist correctly
        // on the same record and are both returned when projecting.
        let mut meta = HashMap::new();
        meta.insert(
            "name".to_string(),
            UpdateMetadataValue::Str("Alice".to_string()),
        );
        meta.insert("score".to_string(), UpdateMetadataValue::Int(42));
        meta.insert(
            "tags".to_string(),
            UpdateMetadataValue::StringArray(vec!["admin".to_string(), "user".to_string()]),
        );
        meta.insert(
            "ratings".to_string(),
            UpdateMetadataValue::FloatArray(vec![4.5, 3.2]),
        );

        let logs = vec![LogRecord {
            log_offset: 0,
            record: OperationRecord {
                id: "id1".to_string(),
                metadata: Some(meta),
                document: Some("hello world".to_string()),
                operation: Operation::Add,
                embedding: None,
                encoding: None,
            },
        }];

        let (reader, cas) = setup_with_logs(logs).await;

        // Read back all metadata (no filter).
        let plan = Get {
            scan: Scan {
                collection_and_segments: cas.clone(),
                shard_index: 0,
                num_shards: 1,
                log_upper_bound_offset: 0,
            },
            filter: Filter {
                query_ids: None,
                where_clause: None,
            },
            limit: Limit {
                offset: 0,
                limit: None,
            },
            proj: Projection {
                document: true,
                embedding: false,
                metadata: true,
            },
        };
        let result = reader.get(plan).await.expect("get");
        assert_eq!(result.result.records.len(), 1);

        let rec = &result.result.records[0];
        assert_eq!(rec.document.as_deref(), Some("hello world"));

        let md = rec.metadata.as_ref().expect("metadata");
        // Scalars
        assert_eq!(
            md.get("name"),
            Some(&MetadataValue::Str("Alice".to_string()))
        );
        assert_eq!(md.get("score"), Some(&MetadataValue::Int(42)));
        // Arrays
        match md.get("tags") {
            Some(MetadataValue::StringArray(arr)) => {
                let mut sorted = arr.clone();
                sorted.sort();
                assert_eq!(sorted, vec!["admin", "user"]);
            }
            other => panic!("Expected StringArray for 'tags', got {:?}", other),
        }
        match md.get("ratings") {
            Some(MetadataValue::FloatArray(arr)) => {
                assert_eq!(arr.len(), 2);
                let mut sorted = arr.clone();
                sorted.sort_by(|a, b| a.partial_cmp(b).unwrap());
                assert!((sorted[0] - 3.2).abs() < 1e-6);
                assert!((sorted[1] - 4.5).abs() < 1e-6);
            }
            other => panic!("Expected FloatArray for 'ratings', got {:?}", other),
        }

        // Now filter by $contains on the array while scalars also present.
        let contains_admin = Where::Metadata(MetadataExpression {
            key: "tags".to_string(),
            comparison: MetadataComparison::ArrayContains(
                ContainsOperator::Contains,
                MetadataValue::Str("admin".to_string()),
            ),
        });
        let plan = make_get_plan(&cas, Some(contains_admin));
        let result = reader.get(plan).await.expect("get");
        assert_eq!(result.result.records.len(), 1);
        assert_eq!(result.result.records[0].id, "id1");

        // Filter by scalar while arrays also present.
        let eq_score = Where::Metadata(MetadataExpression {
            key: "score".to_string(),
            comparison: MetadataComparison::Primitive(
                PrimitiveOperator::Equal,
                MetadataValue::Int(42),
            ),
        });
        let plan = make_get_plan(&cas, Some(eq_score));
        let result = reader.get(plan).await.expect("get");
        assert_eq!(result.result.records.len(), 1);
        assert_eq!(result.result.records[0].id, "id1");
    }

    #[tokio::test]
    async fn test_delete_cleans_array_metadata() {
        // Add a record with array metadata, then delete it.
        // Verify the record is gone and the array table is clean
        // (a subsequent add + contains query doesn't see stale data).
        let mut meta = HashMap::new();
        meta.insert(
            "tags".to_string(),
            UpdateMetadataValue::StringArray(vec!["stale_a".to_string(), "stale_b".to_string()]),
        );
        meta.insert("score".to_string(), UpdateMetadataValue::Int(99));

        let logs = vec![
            LogRecord {
                log_offset: 0,
                record: OperationRecord {
                    id: "id1".to_string(),
                    metadata: Some(meta),
                    document: None,
                    operation: Operation::Add,
                    embedding: None,
                    encoding: None,
                },
            },
            // Delete the same record.
            LogRecord {
                log_offset: 1,
                record: OperationRecord {
                    id: "id1".to_string(),
                    metadata: None,
                    document: None,
                    operation: Operation::Delete,
                    embedding: None,
                    encoding: None,
                },
            },
        ];

        let (reader, cas) = setup_with_logs(logs).await;

        // No records should exist.
        let plan = make_get_plan(&cas, None);
        let result = reader.get(plan).await.expect("get");
        assert_eq!(result.result.records.len(), 0);

        // A $contains query for the old value should also return nothing,
        // confirming no orphaned rows in the array table.
        let contains_stale = Where::Metadata(MetadataExpression {
            key: "tags".to_string(),
            comparison: MetadataComparison::ArrayContains(
                ContainsOperator::Contains,
                MetadataValue::Str("stale_a".to_string()),
            ),
        });
        let plan = make_get_plan(&cas, Some(contains_stale));
        let result = reader.get(plan).await.expect("get");
        assert_eq!(result.result.records.len(), 0);
    }

    #[tokio::test]
    async fn test_float_and_bool_contains_query() {
        // Test $contains on float and bool array types.
        let mut meta1 = HashMap::new();
        meta1.insert(
            "ratings".to_string(),
            UpdateMetadataValue::FloatArray(vec![4.5, 3.2, 1.0]),
        );
        meta1.insert(
            "flags".to_string(),
            UpdateMetadataValue::BoolArray(vec![true, false]),
        );

        let mut meta2 = HashMap::new();
        meta2.insert(
            "ratings".to_string(),
            UpdateMetadataValue::FloatArray(vec![2.0, 5.0]),
        );
        meta2.insert(
            "flags".to_string(),
            UpdateMetadataValue::BoolArray(vec![false]),
        );

        let logs = vec![
            LogRecord {
                log_offset: 0,
                record: OperationRecord {
                    id: "id1".to_string(),
                    metadata: Some(meta1),
                    document: None,
                    operation: Operation::Add,
                    embedding: None,
                    encoding: None,
                },
            },
            LogRecord {
                log_offset: 1,
                record: OperationRecord {
                    id: "id2".to_string(),
                    metadata: Some(meta2),
                    document: None,
                    operation: Operation::Add,
                    embedding: None,
                    encoding: None,
                },
            },
        ];

        let (reader, cas) = setup_with_logs(logs).await;

        // Float $contains 4.5 → id1 only
        let contains_4_5 = Where::Metadata(MetadataExpression {
            key: "ratings".to_string(),
            comparison: MetadataComparison::ArrayContains(
                ContainsOperator::Contains,
                MetadataValue::Float(4.5),
            ),
        });
        let plan = make_get_plan(&cas, Some(contains_4_5));
        let result = reader.get(plan).await.expect("get");
        assert_eq!(result.result.records.len(), 1);
        assert_eq!(result.result.records[0].id, "id1");

        // Float $contains 5.0 → id2 only
        let contains_5 = Where::Metadata(MetadataExpression {
            key: "ratings".to_string(),
            comparison: MetadataComparison::ArrayContains(
                ContainsOperator::Contains,
                MetadataValue::Float(5.0),
            ),
        });
        let plan = make_get_plan(&cas, Some(contains_5));
        let result = reader.get(plan).await.expect("get");
        assert_eq!(result.result.records.len(), 1);
        assert_eq!(result.result.records[0].id, "id2");

        // Float $not_contains 4.5 → id2 only
        let not_contains_4_5 = Where::Metadata(MetadataExpression {
            key: "ratings".to_string(),
            comparison: MetadataComparison::ArrayContains(
                ContainsOperator::NotContains,
                MetadataValue::Float(4.5),
            ),
        });
        let plan = make_get_plan(&cas, Some(not_contains_4_5));
        let result = reader.get(plan).await.expect("get");
        assert_eq!(result.result.records.len(), 1);
        assert_eq!(result.result.records[0].id, "id2");

        // Bool $contains true → id1 only (id2 has only [false])
        let contains_true = Where::Metadata(MetadataExpression {
            key: "flags".to_string(),
            comparison: MetadataComparison::ArrayContains(
                ContainsOperator::Contains,
                MetadataValue::Bool(true),
            ),
        });
        let plan = make_get_plan(&cas, Some(contains_true));
        let result = reader.get(plan).await.expect("get");
        assert_eq!(result.result.records.len(), 1);
        assert_eq!(result.result.records[0].id, "id1");

        // Bool $contains false → both id1 and id2
        let contains_false = Where::Metadata(MetadataExpression {
            key: "flags".to_string(),
            comparison: MetadataComparison::ArrayContains(
                ContainsOperator::Contains,
                MetadataValue::Bool(false),
            ),
        });
        let plan = make_get_plan(&cas, Some(contains_false));
        let result = reader.get(plan).await.expect("get");
        assert_eq!(result.result.records.len(), 2);

        // Bool $not_contains true → id2 only
        let not_contains_true = Where::Metadata(MetadataExpression {
            key: "flags".to_string(),
            comparison: MetadataComparison::ArrayContains(
                ContainsOperator::NotContains,
                MetadataValue::Bool(true),
            ),
        });
        let plan = make_get_plan(&cas, Some(not_contains_true));
        let result = reader.get(plan).await.expect("get");
        assert_eq!(result.result.records.len(), 1);
        assert_eq!(result.result.records[0].id, "id2");

        // Read back and verify array types are correct.
        let plan = make_get_plan(&cas, None);
        let result = reader.get(plan).await.expect("get");
        assert_eq!(result.result.records.len(), 2);

        for rec in &result.result.records {
            let md = rec.metadata.as_ref().expect("metadata");
            match md.get("ratings") {
                Some(MetadataValue::FloatArray(_)) => {}
                other => panic!(
                    "Expected FloatArray for 'ratings' on {}, got {:?}",
                    rec.id, other
                ),
            }
            match md.get("flags") {
                Some(MetadataValue::BoolArray(_)) => {}
                other => panic!(
                    "Expected BoolArray for 'flags' on {}, got {:?}",
                    rec.id, other
                ),
            }
        }
    }

    #[tokio::test]
    async fn test_delete_isolation() {
        // Two records with array metadata. Delete one, verify the other is
        // completely unaffected — both its scalar and array metadata survive.
        let mut meta1 = HashMap::new();
        meta1.insert(
            "tags".to_string(),
            UpdateMetadataValue::StringArray(vec!["a".to_string(), "b".to_string()]),
        );
        meta1.insert("x".to_string(), UpdateMetadataValue::Int(1));

        let mut meta2 = HashMap::new();
        meta2.insert(
            "tags".to_string(),
            UpdateMetadataValue::StringArray(vec!["c".to_string(), "d".to_string()]),
        );
        meta2.insert("x".to_string(), UpdateMetadataValue::Int(2));

        let logs = vec![
            LogRecord {
                log_offset: 0,
                record: OperationRecord {
                    id: "id1".to_string(),
                    metadata: Some(meta1),
                    document: None,
                    operation: Operation::Add,
                    embedding: None,
                    encoding: None,
                },
            },
            LogRecord {
                log_offset: 1,
                record: OperationRecord {
                    id: "id2".to_string(),
                    metadata: Some(meta2),
                    document: None,
                    operation: Operation::Add,
                    embedding: None,
                    encoding: None,
                },
            },
            // Delete only id1.
            LogRecord {
                log_offset: 2,
                record: OperationRecord {
                    id: "id1".to_string(),
                    metadata: None,
                    document: None,
                    operation: Operation::Delete,
                    embedding: None,
                    encoding: None,
                },
            },
        ];

        let (reader, cas) = setup_with_logs(logs).await;

        // Only id2 should remain.
        let plan = make_get_plan(&cas, None);
        let result = reader.get(plan).await.expect("get");
        assert_eq!(result.result.records.len(), 1);
        assert_eq!(result.result.records[0].id, "id2");

        let md = result.result.records[0]
            .metadata
            .as_ref()
            .expect("metadata");
        assert_eq!(md.get("x"), Some(&MetadataValue::Int(2)));
        match md.get("tags") {
            Some(MetadataValue::StringArray(arr)) => {
                let mut sorted = arr.clone();
                sorted.sort();
                assert_eq!(sorted, vec!["c", "d"]);
            }
            other => panic!("Expected StringArray for 'tags', got {:?}", other),
        }

        // $contains "a" (from deleted id1) should return nothing.
        let contains_a = Where::Metadata(MetadataExpression {
            key: "tags".to_string(),
            comparison: MetadataComparison::ArrayContains(
                ContainsOperator::Contains,
                MetadataValue::Str("a".to_string()),
            ),
        });
        let plan = make_get_plan(&cas, Some(contains_a));
        let result = reader.get(plan).await.expect("get");
        assert_eq!(result.result.records.len(), 0);

        // $contains "c" (from surviving id2) should return id2.
        let contains_c = Where::Metadata(MetadataExpression {
            key: "tags".to_string(),
            comparison: MetadataComparison::ArrayContains(
                ContainsOperator::Contains,
                MetadataValue::Str("c".to_string()),
            ),
        });
        let plan = make_get_plan(&cas, Some(contains_c));
        let result = reader.get(plan).await.expect("get");
        assert_eq!(result.result.records.len(), 1);
        assert_eq!(result.result.records[0].id, "id2");
    }

    #[tokio::test]
    async fn test_partial_metadata_key_delete() {
        // A record has scalar "name", array "tags", and array "scores".
        // Update with tags=None to delete just that key.
        // Verify "name" and "scores" survive, "tags" is gone, and
        // $contains queries reflect the change.
        let mut meta = HashMap::new();
        meta.insert(
            "name".to_string(),
            UpdateMetadataValue::Str("Alice".to_string()),
        );
        meta.insert(
            "tags".to_string(),
            UpdateMetadataValue::StringArray(vec!["admin".to_string(), "user".to_string()]),
        );
        meta.insert(
            "scores".to_string(),
            UpdateMetadataValue::IntArray(vec![10, 20]),
        );

        let mut delete_tags = HashMap::new();
        delete_tags.insert("tags".to_string(), UpdateMetadataValue::None);

        let logs = vec![
            LogRecord {
                log_offset: 0,
                record: OperationRecord {
                    id: "id1".to_string(),
                    metadata: Some(meta),
                    document: None,
                    operation: Operation::Add,
                    embedding: None,
                    encoding: None,
                },
            },
            // Update: delete only the "tags" key.
            LogRecord {
                log_offset: 1,
                record: OperationRecord {
                    id: "id1".to_string(),
                    metadata: Some(delete_tags),
                    document: None,
                    operation: Operation::Update,
                    embedding: None,
                    encoding: None,
                },
            },
        ];

        let (reader, cas) = setup_with_logs(logs).await;

        // Read back: "tags" should be gone, "name" and "scores" survive.
        let plan = make_get_plan(&cas, None);
        let result = reader.get(plan).await.expect("get");
        assert_eq!(result.result.records.len(), 1);

        let md = result.result.records[0]
            .metadata
            .as_ref()
            .expect("metadata");
        assert_eq!(
            md.get("name"),
            Some(&MetadataValue::Str("Alice".to_string()))
        );
        assert!(md.get("tags").is_none(), "tags should have been deleted");
        match md.get("scores") {
            Some(MetadataValue::IntArray(arr)) => {
                let mut sorted = arr.clone();
                sorted.sort();
                assert_eq!(sorted, vec![10, 20]);
            }
            other => panic!("Expected IntArray for 'scores', got {:?}", other),
        }

        // $contains "admin" should return nothing (tags deleted).
        let contains_admin = Where::Metadata(MetadataExpression {
            key: "tags".to_string(),
            comparison: MetadataComparison::ArrayContains(
                ContainsOperator::Contains,
                MetadataValue::Str("admin".to_string()),
            ),
        });
        let plan = make_get_plan(&cas, Some(contains_admin));
        let result = reader.get(plan).await.expect("get");
        assert_eq!(result.result.records.len(), 0);

        // $contains 10 on scores should still work.
        let contains_10 = Where::Metadata(MetadataExpression {
            key: "scores".to_string(),
            comparison: MetadataComparison::ArrayContains(
                ContainsOperator::Contains,
                MetadataValue::Int(10),
            ),
        });
        let plan = make_get_plan(&cas, Some(contains_10));
        let result = reader.get(plan).await.expect("get");
        assert_eq!(result.result.records.len(), 1);
        assert_eq!(result.result.records[0].id, "id1");
    }

    #[tokio::test]
    async fn test_metadata_type_change_scalar_to_array() {
        // Add a record with a scalar "tags" field, then update it to an array.
        // The old scalar value must be cleaned from embedding_metadata so that
        // a scalar equality query no longer matches.
        let mut meta_v1 = HashMap::new();
        meta_v1.insert(
            "tags".to_string(),
            UpdateMetadataValue::Str("old_scalar".to_string()),
        );

        let mut meta_v2 = HashMap::new();
        meta_v2.insert(
            "tags".to_string(),
            UpdateMetadataValue::StringArray(vec!["new_a".to_string(), "new_b".to_string()]),
        );

        let logs = vec![
            LogRecord {
                log_offset: 0,
                record: OperationRecord {
                    id: "id1".to_string(),
                    metadata: Some(meta_v1),
                    document: None,
                    operation: Operation::Add,
                    embedding: None,
                    encoding: None,
                },
            },
            LogRecord {
                log_offset: 1,
                record: OperationRecord {
                    id: "id1".to_string(),
                    metadata: Some(meta_v2),
                    document: None,
                    operation: Operation::Update,
                    embedding: None,
                    encoding: None,
                },
            },
        ];

        let (reader, cas) = setup_with_logs(logs).await;

        // The old scalar value must NOT be returned by an equality query.
        let eq_old = Where::Metadata(MetadataExpression {
            key: "tags".to_string(),
            comparison: MetadataComparison::Primitive(
                PrimitiveOperator::Equal,
                MetadataValue::Str("old_scalar".to_string()),
            ),
        });
        let plan = make_get_plan(&cas, Some(eq_old));
        let result = reader.get(plan).await.expect("get");
        assert_eq!(
            result.result.records.len(),
            0,
            "Stale scalar value should have been removed"
        );

        // The new array value should be queryable via $contains.
        let contains_new = Where::Metadata(MetadataExpression {
            key: "tags".to_string(),
            comparison: MetadataComparison::ArrayContains(
                ContainsOperator::Contains,
                MetadataValue::Str("new_a".to_string()),
            ),
        });
        let plan = make_get_plan(&cas, Some(contains_new));
        let result = reader.get(plan).await.expect("get");
        assert_eq!(result.result.records.len(), 1);
        assert_eq!(result.result.records[0].id, "id1");

        // Read back metadata and verify it's an array now.
        let plan = make_get_plan(&cas, None);
        let result = reader.get(plan).await.expect("get");
        let md = result.result.records[0]
            .metadata
            .as_ref()
            .expect("metadata");
        match md.get("tags") {
            Some(MetadataValue::StringArray(arr)) => {
                let mut sorted = arr.clone();
                sorted.sort();
                assert_eq!(sorted, vec!["new_a", "new_b"]);
            }
            other => panic!("Expected StringArray, got {:?}", other),
        }
    }

    #[tokio::test]
    async fn test_metadata_type_change_array_to_scalar() {
        // Add a record with an array "tags" field, then update it to a scalar.
        // The old array rows must be cleaned from embedding_metadata_array so
        // that a $contains query no longer matches.
        let mut meta_v1 = HashMap::new();
        meta_v1.insert(
            "tags".to_string(),
            UpdateMetadataValue::StringArray(vec!["old_a".to_string(), "old_b".to_string()]),
        );

        let mut meta_v2 = HashMap::new();
        meta_v2.insert(
            "tags".to_string(),
            UpdateMetadataValue::Str("new_scalar".to_string()),
        );

        let logs = vec![
            LogRecord {
                log_offset: 0,
                record: OperationRecord {
                    id: "id1".to_string(),
                    metadata: Some(meta_v1),
                    document: None,
                    operation: Operation::Add,
                    embedding: None,
                    encoding: None,
                },
            },
            LogRecord {
                log_offset: 1,
                record: OperationRecord {
                    id: "id1".to_string(),
                    metadata: Some(meta_v2),
                    document: None,
                    operation: Operation::Update,
                    embedding: None,
                    encoding: None,
                },
            },
        ];

        let (reader, cas) = setup_with_logs(logs).await;

        // The old array values must NOT match a $contains query.
        let contains_old = Where::Metadata(MetadataExpression {
            key: "tags".to_string(),
            comparison: MetadataComparison::ArrayContains(
                ContainsOperator::Contains,
                MetadataValue::Str("old_a".to_string()),
            ),
        });
        let plan = make_get_plan(&cas, Some(contains_old));
        let result = reader.get(plan).await.expect("get");
        assert_eq!(
            result.result.records.len(),
            0,
            "Stale array rows should have been removed"
        );

        // The new scalar value should be queryable via equality.
        let eq_new = Where::Metadata(MetadataExpression {
            key: "tags".to_string(),
            comparison: MetadataComparison::Primitive(
                PrimitiveOperator::Equal,
                MetadataValue::Str("new_scalar".to_string()),
            ),
        });
        let plan = make_get_plan(&cas, Some(eq_new));
        let result = reader.get(plan).await.expect("get");
        assert_eq!(result.result.records.len(), 1);
        assert_eq!(result.result.records[0].id, "id1");

        // Read back metadata and verify it's a scalar now.
        let plan = make_get_plan(&cas, None);
        let result = reader.get(plan).await.expect("get");
        let md = result.result.records[0]
            .metadata
            .as_ref()
            .expect("metadata");
        assert_eq!(
            md.get("tags"),
            Some(&MetadataValue::Str("new_scalar".to_string()))
        );
    }

    #[tokio::test]
    async fn test_metadata_type_change_scalar_to_array_two_apply_logs() {
        // Simulate the e2e path: Add is applied in one apply_logs call,
        // then Update is applied in a second apply_logs call.
        let mut meta_v1 = HashMap::new();
        meta_v1.insert(
            "tags".to_string(),
            UpdateMetadataValue::Str("old_scalar".to_string()),
        );

        let mut meta_v2 = HashMap::new();
        meta_v2.insert(
            "tags".to_string(),
            UpdateMetadataValue::StringArray(vec!["new_a".to_string(), "new_b".to_string()]),
        );

        let writer = SqliteMetadataWriter {
            db: get_new_sqlite_db().await,
        };
        let cas = CollectionAndSegments::test(3);
        let seg_id = cas.metadata_segment.id;

        // First apply_logs: Add
        let mut tx = writer.begin().await.expect("begin tx");
        writer
            .apply_logs(
                Chunk::new(
                    vec![LogRecord {
                        log_offset: 0,
                        record: OperationRecord {
                            id: "id1".to_string(),
                            metadata: Some(meta_v1),
                            document: None,
                            operation: Operation::Add,
                            embedding: None,
                            encoding: None,
                        },
                    }]
                    .into(),
                ),
                seg_id,
                cas.collection.schema.clone(),
                &mut *tx,
            )
            .await
            .expect("apply logs (add)");
        tx.commit().await.expect("commit");

        // Second apply_logs: Update (scalar -> array)
        let mut tx = writer.begin().await.expect("begin tx");
        writer
            .apply_logs(
                Chunk::new(
                    vec![LogRecord {
                        log_offset: 1,
                        record: OperationRecord {
                            id: "id1".to_string(),
                            metadata: Some(meta_v2),
                            document: None,
                            operation: Operation::Update,
                            embedding: None,
                            encoding: None,
                        },
                    }]
                    .into(),
                ),
                seg_id,
                cas.collection.schema.clone(),
                &mut *tx,
            )
            .await
            .expect("apply logs (update)");
        tx.commit().await.expect("commit");

        let reader = SqliteMetadataReader { db: writer.db };

        // The old scalar value must NOT match.
        let eq_old = Where::Metadata(MetadataExpression {
            key: "tags".to_string(),
            comparison: MetadataComparison::Primitive(
                PrimitiveOperator::Equal,
                MetadataValue::Str("old_scalar".to_string()),
            ),
        });
        let plan = make_get_plan(&cas, Some(eq_old));
        let result = reader.get(plan).await.expect("get");
        assert_eq!(
            result.result.records.len(),
            0,
            "Stale scalar value should have been removed after type change"
        );

        // The new array value should be queryable.
        let contains_new = Where::Metadata(MetadataExpression {
            key: "tags".to_string(),
            comparison: MetadataComparison::ArrayContains(
                ContainsOperator::Contains,
                MetadataValue::Str("new_a".to_string()),
            ),
        });
        let plan = make_get_plan(&cas, Some(contains_new));
        let result = reader.get(plan).await.expect("get");
        assert_eq!(result.result.records.len(), 1);
    }

    #[tokio::test]
    async fn test_metadata_type_change_via_upsert() {
        // Upsert with scalar, then upsert again changing to array.
        // Verifies the Upsert code path (not just Update) also cleans up.
        let mut meta_v1 = HashMap::new();
        meta_v1.insert(
            "tags".to_string(),
            UpdateMetadataValue::Str("scalar_val".to_string()),
        );

        let mut meta_v2 = HashMap::new();
        meta_v2.insert(
            "tags".to_string(),
            UpdateMetadataValue::StringArray(vec!["arr_a".to_string(), "arr_b".to_string()]),
        );

        let logs = vec![
            LogRecord {
                log_offset: 0,
                record: OperationRecord {
                    id: "id1".to_string(),
                    metadata: Some(meta_v1),
                    document: None,
                    operation: Operation::Upsert,
                    embedding: None,
                    encoding: None,
                },
            },
            LogRecord {
                log_offset: 1,
                record: OperationRecord {
                    id: "id1".to_string(),
                    metadata: Some(meta_v2),
                    document: None,
                    operation: Operation::Upsert,
                    embedding: None,
                    encoding: None,
                },
            },
        ];

        let (reader, cas) = setup_with_logs(logs).await;

        // Old scalar must be gone.
        let eq_old = Where::Metadata(MetadataExpression {
            key: "tags".to_string(),
            comparison: MetadataComparison::Primitive(
                PrimitiveOperator::Equal,
                MetadataValue::Str("scalar_val".to_string()),
            ),
        });
        let plan = make_get_plan(&cas, Some(eq_old));
        let result = reader.get(plan).await.expect("get");
        assert_eq!(result.result.records.len(), 0, "Stale scalar from upsert");

        // New array must be queryable.
        let contains_new = Where::Metadata(MetadataExpression {
            key: "tags".to_string(),
            comparison: MetadataComparison::ArrayContains(
                ContainsOperator::Contains,
                MetadataValue::Str("arr_a".to_string()),
            ),
        });
        let plan = make_get_plan(&cas, Some(contains_new));
        let result = reader.get(plan).await.expect("get");
        assert_eq!(result.result.records.len(), 1);
    }

    #[tokio::test]
    async fn test_metadata_rapid_type_flip() {
        // scalar -> array -> scalar: two type changes in rapid succession.
        let mut meta_v1 = HashMap::new();
        meta_v1.insert(
            "tags".to_string(),
            UpdateMetadataValue::Str("original".to_string()),
        );

        let mut meta_v2 = HashMap::new();
        meta_v2.insert(
            "tags".to_string(),
            UpdateMetadataValue::StringArray(vec!["mid_a".to_string()]),
        );

        let mut meta_v3 = HashMap::new();
        meta_v3.insert(
            "tags".to_string(),
            UpdateMetadataValue::Str("final_scalar".to_string()),
        );

        let logs = vec![
            LogRecord {
                log_offset: 0,
                record: OperationRecord {
                    id: "id1".to_string(),
                    metadata: Some(meta_v1),
                    document: None,
                    operation: Operation::Add,
                    embedding: None,
                    encoding: None,
                },
            },
            LogRecord {
                log_offset: 1,
                record: OperationRecord {
                    id: "id1".to_string(),
                    metadata: Some(meta_v2),
                    document: None,
                    operation: Operation::Update,
                    embedding: None,
                    encoding: None,
                },
            },
            LogRecord {
                log_offset: 2,
                record: OperationRecord {
                    id: "id1".to_string(),
                    metadata: Some(meta_v3),
                    document: None,
                    operation: Operation::Update,
                    embedding: None,
                    encoding: None,
                },
            },
        ];

        let (reader, cas) = setup_with_logs(logs).await;

        // Original scalar must be gone.
        let eq_original = Where::Metadata(MetadataExpression {
            key: "tags".to_string(),
            comparison: MetadataComparison::Primitive(
                PrimitiveOperator::Equal,
                MetadataValue::Str("original".to_string()),
            ),
        });
        let plan = make_get_plan(&cas, Some(eq_original));
        let result = reader.get(plan).await.expect("get");
        assert_eq!(
            result.result.records.len(),
            0,
            "Original scalar should be gone"
        );

        // Intermediate array must be gone.
        let contains_mid = Where::Metadata(MetadataExpression {
            key: "tags".to_string(),
            comparison: MetadataComparison::ArrayContains(
                ContainsOperator::Contains,
                MetadataValue::Str("mid_a".to_string()),
            ),
        });
        let plan = make_get_plan(&cas, Some(contains_mid));
        let result = reader.get(plan).await.expect("get");
        assert_eq!(
            result.result.records.len(),
            0,
            "Intermediate array should be gone"
        );

        // Final scalar must be queryable.
        let eq_final = Where::Metadata(MetadataExpression {
            key: "tags".to_string(),
            comparison: MetadataComparison::Primitive(
                PrimitiveOperator::Equal,
                MetadataValue::Str("final_scalar".to_string()),
            ),
        });
        let plan = make_get_plan(&cas, Some(eq_final));
        let result = reader.get(plan).await.expect("get");
        assert_eq!(result.result.records.len(), 1);

        // Verify readback.
        let plan = make_get_plan(&cas, None);
        let result = reader.get(plan).await.expect("get");
        assert_eq!(
            result.result.records[0]
                .metadata
                .as_ref()
                .unwrap()
                .get("tags"),
            Some(&MetadataValue::Str("final_scalar".to_string()))
        );
    }

    #[tokio::test]
    async fn test_metadata_mixed_simultaneous_type_changes() {
        // Single update changes "color" from scalar->array AND "tags" from array->scalar.
        let mut meta_v1 = HashMap::new();
        meta_v1.insert(
            "color".to_string(),
            UpdateMetadataValue::Str("red".to_string()),
        );
        meta_v1.insert(
            "tags".to_string(),
            UpdateMetadataValue::StringArray(vec!["old_a".to_string(), "old_b".to_string()]),
        );

        let mut meta_v2 = HashMap::new();
        meta_v2.insert(
            "color".to_string(),
            UpdateMetadataValue::StringArray(vec!["blue".to_string(), "green".to_string()]),
        );
        meta_v2.insert(
            "tags".to_string(),
            UpdateMetadataValue::Str("new_scalar".to_string()),
        );

        let logs = vec![
            LogRecord {
                log_offset: 0,
                record: OperationRecord {
                    id: "id1".to_string(),
                    metadata: Some(meta_v1),
                    document: None,
                    operation: Operation::Add,
                    embedding: None,
                    encoding: None,
                },
            },
            LogRecord {
                log_offset: 1,
                record: OperationRecord {
                    id: "id1".to_string(),
                    metadata: Some(meta_v2),
                    document: None,
                    operation: Operation::Update,
                    embedding: None,
                    encoding: None,
                },
            },
        ];

        let (reader, cas) = setup_with_logs(logs).await;

        // "color" old scalar must be gone.
        let eq_red = Where::Metadata(MetadataExpression {
            key: "color".to_string(),
            comparison: MetadataComparison::Primitive(
                PrimitiveOperator::Equal,
                MetadataValue::Str("red".to_string()),
            ),
        });
        let plan = make_get_plan(&cas, Some(eq_red));
        let result = reader.get(plan).await.expect("get");
        assert_eq!(
            result.result.records.len(),
            0,
            "Old color scalar should be gone"
        );

        // "color" new array must be queryable.
        let contains_blue = Where::Metadata(MetadataExpression {
            key: "color".to_string(),
            comparison: MetadataComparison::ArrayContains(
                ContainsOperator::Contains,
                MetadataValue::Str("blue".to_string()),
            ),
        });
        let plan = make_get_plan(&cas, Some(contains_blue));
        let result = reader.get(plan).await.expect("get");
        assert_eq!(result.result.records.len(), 1);

        // "tags" old array must be gone.
        let contains_old_a = Where::Metadata(MetadataExpression {
            key: "tags".to_string(),
            comparison: MetadataComparison::ArrayContains(
                ContainsOperator::Contains,
                MetadataValue::Str("old_a".to_string()),
            ),
        });
        let plan = make_get_plan(&cas, Some(contains_old_a));
        let result = reader.get(plan).await.expect("get");
        assert_eq!(
            result.result.records.len(),
            0,
            "Old tags array should be gone"
        );

        // "tags" new scalar must be queryable.
        let eq_new_scalar = Where::Metadata(MetadataExpression {
            key: "tags".to_string(),
            comparison: MetadataComparison::Primitive(
                PrimitiveOperator::Equal,
                MetadataValue::Str("new_scalar".to_string()),
            ),
        });
        let plan = make_get_plan(&cas, Some(eq_new_scalar));
        let result = reader.get(plan).await.expect("get");
        assert_eq!(result.result.records.len(), 1);
    }

    #[tokio::test]
    async fn test_metadata_delete_after_type_change() {
        // Add with scalar, update to array, then delete the key entirely.
        // Verifies None cleans up from the array table (not just scalar).
        let mut meta_v1 = HashMap::new();
        meta_v1.insert(
            "tags".to_string(),
            UpdateMetadataValue::Str("scalar_val".to_string()),
        );

        let mut meta_v2 = HashMap::new();
        meta_v2.insert(
            "tags".to_string(),
            UpdateMetadataValue::StringArray(vec!["arr_a".to_string(), "arr_b".to_string()]),
        );

        let mut meta_v3 = HashMap::new();
        meta_v3.insert("tags".to_string(), UpdateMetadataValue::None);

        let logs = vec![
            LogRecord {
                log_offset: 0,
                record: OperationRecord {
                    id: "id1".to_string(),
                    metadata: Some(meta_v1),
                    document: None,
                    operation: Operation::Add,
                    embedding: None,
                    encoding: None,
                },
            },
            LogRecord {
                log_offset: 1,
                record: OperationRecord {
                    id: "id1".to_string(),
                    metadata: Some(meta_v2),
                    document: None,
                    operation: Operation::Update,
                    embedding: None,
                    encoding: None,
                },
            },
            LogRecord {
                log_offset: 2,
                record: OperationRecord {
                    id: "id1".to_string(),
                    metadata: Some(meta_v3),
                    document: None,
                    operation: Operation::Update,
                    embedding: None,
                    encoding: None,
                },
            },
        ];

        let (reader, cas) = setup_with_logs(logs).await;

        // Record still exists but has no "tags" key at all.
        let plan = make_get_plan(&cas, None);
        let result = reader.get(plan).await.expect("get");
        assert_eq!(result.result.records.len(), 1);
        let has_tags = result.result.records[0]
            .metadata
            .as_ref()
            .map(|md| md.contains_key("tags"))
            .unwrap_or(false);
        assert!(
            !has_tags,
            "tags key should be fully deleted, got {:?}",
            result.result.records[0].metadata
        );

        // Neither scalar nor array queries should match.
        let eq_scalar = Where::Metadata(MetadataExpression {
            key: "tags".to_string(),
            comparison: MetadataComparison::Primitive(
                PrimitiveOperator::Equal,
                MetadataValue::Str("scalar_val".to_string()),
            ),
        });
        let plan = make_get_plan(&cas, Some(eq_scalar));
        let result = reader.get(plan).await.expect("get");
        assert_eq!(result.result.records.len(), 0);

        let contains_arr = Where::Metadata(MetadataExpression {
            key: "tags".to_string(),
            comparison: MetadataComparison::ArrayContains(
                ContainsOperator::Contains,
                MetadataValue::Str("arr_a".to_string()),
            ),
        });
        let plan = make_get_plan(&cas, Some(contains_arr));
        let result = reader.get(plan).await.expect("get");
        assert_eq!(result.result.records.len(), 0);
    }

    // ─────────────────────────────────────────────────────────────────────
    // Add-run batching (#7895): behavioral equivalence tests.
    //
    // These tests pin the CURRENT `apply_logs` semantics that batching must
    // preserve:
    //   * only maximal runs of consecutive Add records are batched;
    //   * the first Add for an id wins; later Adds for the same id in the
    //     same run are skipped entirely (no metadata, no document, no schema
    //     effect), whether the conflict is intra-run or with an existing row;
    //   * Update/Upsert/Delete keep the per-record path and ordering;
    //   * multi-row statements must respect SQLite's bind-parameter limit.
    //
    // They pass on the unbatched implementation and must keep passing after
    // batching lands. Perf evidence lives in `bench_apply_logs_add_batch`.
    // ─────────────────────────────────────────────────────────────────────

    fn scalar_meta(entries: &[(&str, UpdateMetadataValue)]) -> Option<UpdateMetadata> {
        Some(
            entries
                .iter()
                .map(|(k, v)| (k.to_string(), v.clone()))
                .collect::<UpdateMetadata>(),
        )
    }

    fn add_log(
        log_offset: i64,
        id: &str,
        metadata: Option<UpdateMetadata>,
        document: Option<&str>,
    ) -> LogRecord {
        LogRecord {
            log_offset,
            record: OperationRecord {
                id: id.to_string(),
                metadata,
                document: document.map(|d| d.to_string()),
                operation: Operation::Add,
                embedding: None,
                encoding: None,
            },
        }
    }

    fn update_log(
        log_offset: i64,
        id: &str,
        metadata: Option<UpdateMetadata>,
        document: Option<&str>,
    ) -> LogRecord {
        LogRecord {
            log_offset,
            record: OperationRecord {
                id: id.to_string(),
                metadata,
                document: document.map(|d| d.to_string()),
                operation: Operation::Update,
                embedding: None,
                encoding: None,
            },
        }
    }

    fn upsert_log(
        log_offset: i64,
        id: &str,
        metadata: Option<UpdateMetadata>,
        document: Option<&str>,
    ) -> LogRecord {
        LogRecord {
            log_offset,
            record: OperationRecord {
                id: id.to_string(),
                metadata,
                document: document.map(|d| d.to_string()),
                operation: Operation::Upsert,
                embedding: None,
                encoding: None,
            },
        }
    }

    fn delete_log(log_offset: i64, id: &str) -> LogRecord {
        LogRecord {
            log_offset,
            record: OperationRecord {
                id: id.to_string(),
                metadata: None,
                document: None,
                operation: Operation::Delete,
                embedding: None,
                encoding: None,
            },
        }
    }

    /// Assert the SQLite segment state matches the reference segment,
    /// compared by record id (documents + metadata projection).
    async fn assert_state_matches_reference(
        reader: &SqliteMetadataReader,
        ref_seg: &TestReferenceSegment,
        cas: &CollectionAndSegments,
    ) {
        let plan = Get {
            scan: Scan {
                collection_and_segments: cas.clone(),
                shard_index: 0,
                num_shards: 1,
                log_upper_bound_offset: 0,
            },
            filter: Filter {
                query_ids: None,
                where_clause: None,
            },
            limit: Limit {
                offset: 0,
                limit: None,
            },
            proj: Projection {
                document: true,
                embedding: false,
                metadata: true,
            },
        };
        let ref_get = ref_seg.get(plan.clone()).expect("reference get");
        let sqlite_get = reader.get(plan).await.expect("sqlite get");
        let by_id = |records: Vec<chroma_types::operator::ProjectionRecord>| {
            let mut map = BTreeMap::new();
            for record in records {
                map.insert(record.id.clone(), (record.document, record.metadata));
            }
            map
        };
        assert_eq!(
            by_id(sqlite_get.result.records),
            by_id(ref_get.result.records),
            "sqlite state diverged from reference segment"
        );
    }

    #[tokio::test]
    async fn test_add_run_duplicate_ids_first_wins() {
        let mut ref_seg = TestReferenceSegment::default();
        let writer = SqliteMetadataWriter {
            db: get_new_sqlite_db().await,
        };
        let cas = CollectionAndSegments::test(3);
        let seg_id = cas.metadata_segment.id;

        // A run of consecutive Adds where id1 appears three times: only the
        // first occurrence's metadata and document may be attached.
        let logs = vec![
            add_log(
                0,
                "id1",
                scalar_meta(&[
                    ("a", UpdateMetadataValue::Int(1)),
                    ("s", UpdateMetadataValue::Str("v1".to_string())),
                ]),
                Some("first doc"),
            ),
            add_log(
                1,
                "id1",
                scalar_meta(&[
                    ("a", UpdateMetadataValue::Int(2)),
                    ("s", UpdateMetadataValue::Str("v2".to_string())),
                ]),
                Some("second doc"),
            ),
            add_log(
                2,
                "id2",
                scalar_meta(&[("b", UpdateMetadataValue::Bool(true))]),
                None,
            ),
            add_log(
                3,
                "id1",
                scalar_meta(&[("a", UpdateMetadataValue::Int(3))]),
                Some("third doc"),
            ),
            add_log(4, "id3", None, Some("doc only")),
        ];

        ref_seg.apply_logs(logs.clone(), seg_id);
        let mut tx = writer.begin().await.expect("begin tx");
        writer
            .apply_logs(
                Chunk::new(logs.into()),
                seg_id,
                cas.collection.schema.clone(),
                &mut *tx,
            )
            .await
            .expect("apply logs");
        tx.commit().await.expect("commit");

        let reader = SqliteMetadataReader {
            db: writer.db.clone(),
        };
        assert_state_matches_reference(&reader, &ref_seg, &cas).await;

        let plan = make_get_plan(&cas, None);
        let result = reader.get(plan).await.expect("get");
        assert_eq!(result.result.records.len(), 3);
        let id1 = result
            .result
            .records
            .iter()
            .find(|r| r.id == "id1")
            .expect("id1 present");
        assert_eq!(id1.document.as_deref(), Some("first doc"));
        let md = id1.metadata.as_ref().expect("id1 metadata");
        assert_eq!(md.get("a"), Some(&MetadataValue::Int(1)));
        assert_eq!(md.get("s"), Some(&MetadataValue::Str("v1".to_string())));

        // Raw check: the skipped duplicate Adds must not have written
        // metadata rows or FTS rows for id1.
        let embedding_row_id: i64 =
            sqlx::query("SELECT id FROM embeddings WHERE segment_id = ? AND embedding_id = 'id1'")
                .bind(seg_id.to_string())
                .fetch_one(writer.db.get_conn())
                .await
                .expect("id1 row")
                .get(0);
        let meta_row_count: i64 =
            sqlx::query("SELECT COUNT(*) FROM embedding_metadata WHERE id = ?")
                .bind(embedding_row_id)
                .fetch_one(writer.db.get_conn())
                .await
                .expect("meta count")
                .get(0);
        // Keys: a, s, chroma:document — nothing from the duplicate Adds.
        assert_eq!(meta_row_count, 3);
        let fts_value: String =
            sqlx::query("SELECT string_value FROM embedding_fulltext_search WHERE rowid = ?")
                .bind(embedding_row_id)
                .fetch_one(writer.db.get_conn())
                .await
                .expect("fts row")
                .get(0);
        assert_eq!(fts_value, "first doc");
    }

    #[tokio::test]
    async fn test_add_run_mixed_operations_across_boundaries() {
        let mut ref_seg = TestReferenceSegment::default();
        let writer = SqliteMetadataWriter {
            db: get_new_sqlite_db().await,
        };
        let cas = CollectionAndSegments::test(3);
        let seg_id = cas.metadata_segment.id;

        let logs = vec![
            add_log(
                0,
                "id1",
                scalar_meta(&[("x", UpdateMetadataValue::Int(1))]),
                None,
            ),
            add_log(
                1,
                "id2",
                scalar_meta(&[("y", UpdateMetadataValue::Int(2))]),
                Some("doc2"),
            ),
            update_log(
                2,
                "id1",
                scalar_meta(&[
                    ("x", UpdateMetadataValue::Int(5)),
                    ("z", UpdateMetadataValue::Str("added".to_string())),
                ]),
                None,
            ),
            add_log(
                3,
                "id3",
                scalar_meta(&[("w", UpdateMetadataValue::Float(3.5))]),
                None,
            ),
            delete_log(4, "id2"),
            add_log(
                5,
                "id2",
                scalar_meta(&[("y2", UpdateMetadataValue::Int(9))]),
                Some("doc2b"),
            ),
            upsert_log(
                6,
                "id4",
                scalar_meta(&[("u", UpdateMetadataValue::Bool(false))]),
                Some("doc4"),
            ),
            upsert_log(
                7,
                "id1",
                scalar_meta(&[("x", UpdateMetadataValue::Int(7))]),
                Some("doc1b"),
            ),
            add_log(8, "id5", None, None),
            add_log(
                9,
                "id1",
                scalar_meta(&[("x", UpdateMetadataValue::Int(99))]),
                Some("ignored"),
            ),
        ];

        ref_seg.apply_logs(logs.clone(), seg_id);
        let mut tx = writer.begin().await.expect("begin tx");
        writer
            .apply_logs(
                Chunk::new(logs.into()),
                seg_id,
                cas.collection.schema.clone(),
                &mut *tx,
            )
            .await
            .expect("apply logs");
        tx.commit().await.expect("commit");

        let reader = SqliteMetadataReader {
            db: writer.db.clone(),
        };
        assert_state_matches_reference(&reader, &ref_seg, &cas).await;

        let plan = make_get_plan(&cas, None);
        let result = reader.get(plan).await.expect("get");
        assert_eq!(result.result.records.len(), 5);

        fn find<'a>(
            records: &'a [chroma_types::operator::ProjectionRecord],
            id: &str,
            msg: &str,
        ) -> &'a chroma_types::operator::ProjectionRecord {
            records
                .iter()
                .find(|r| r.id == id)
                .unwrap_or_else(|| panic!("{msg}"))
        }

        // id1: Add, Update, Upsert, then a skipped duplicate Add.
        let id1 = find(&result.result.records, "id1", "id1 present");
        assert_eq!(id1.document.as_deref(), Some("doc1b"));
        let md = id1.metadata.as_ref().expect("id1 metadata");
        assert_eq!(md.get("x"), Some(&MetadataValue::Int(7)));
        assert_eq!(md.get("z"), Some(&MetadataValue::Str("added".to_string())));

        // id2: Add, Delete, re-Add — delete-then-add ordering preserved.
        let id2 = find(&result.result.records, "id2", "id2 present");
        assert_eq!(id2.document.as_deref(), Some("doc2b"));
        let md = id2.metadata.as_ref().expect("id2 metadata");
        assert_eq!(md.get("y2"), Some(&MetadataValue::Int(9)));
        assert!(!md.contains_key("y"));

        // id3: batched Add between non-Add ops.
        let id3 = find(&result.result.records, "id3", "id3 present");
        assert_eq!(
            id3.metadata.as_ref().unwrap().get("w"),
            Some(&MetadataValue::Float(3.5))
        );

        // id4: Upsert of a new id.
        let id4 = find(&result.result.records, "id4", "id4 present");
        assert_eq!(id4.document.as_deref(), Some("doc4"));
        assert_eq!(
            id4.metadata.as_ref().unwrap().get("u"),
            Some(&MetadataValue::Bool(false))
        );

        // id5: bare Add (no metadata, no document).
        let id5 = find(&result.result.records, "id5", "id5 present");
        assert!(id5.metadata.is_none());
        assert!(id5.document.is_none());
    }

    #[tokio::test]
    async fn test_add_run_spans_statement_chunk_boundaries() {
        let mut ref_seg = TestReferenceSegment::default();
        let writer = SqliteMetadataWriter {
            db: get_new_sqlite_db().await,
        };
        let cas = CollectionAndSegments::test(3);
        let seg_id = cas.metadata_segment.id;

        // 700 consecutive Adds: crosses the embeddings chunk (999/3 = 333
        // rows), the metadata chunk (999/6 = 166 rows) and the FTS chunk
        // (999/2 = 499 rows). The final Add repeats "id0000", whose first
        // occurrence landed in the first embeddings chunk — first Add wins.
        const N: usize = 700;
        let mut logs = Vec::with_capacity(N + 1);
        for i in 0..N {
            logs.push(add_log(
                i as i64,
                &format!("id{i:04}"),
                scalar_meta(&[
                    ("n", UpdateMetadataValue::Int(i as i64)),
                    ("s", UpdateMetadataValue::Str(format!("value {i}"))),
                ]),
                Some(format!("document body {i}").as_str()),
            ));
        }
        logs.push(add_log(
            N as i64,
            "id0000",
            scalar_meta(&[("n", UpdateMetadataValue::Int(-1))]),
            Some("duplicate doc"),
        ));

        ref_seg.apply_logs(logs.clone(), seg_id);
        let mut tx = writer.begin().await.expect("begin tx");
        writer
            .apply_logs(
                Chunk::new(logs.into()),
                seg_id,
                cas.collection.schema.clone(),
                &mut *tx,
            )
            .await
            .expect("apply logs");
        tx.commit().await.expect("commit");

        let reader = SqliteMetadataReader {
            db: writer.db.clone(),
        };
        assert_state_matches_reference(&reader, &ref_seg, &cas).await;

        let plan = make_get_plan(&cas, None);
        let result = reader.get(plan).await.expect("get");
        assert_eq!(result.result.records.len(), N);

        let id0 = result
            .result
            .records
            .iter()
            .find(|r| r.id == "id0000")
            .expect("id0000 present");
        assert_eq!(id0.document.as_deref(), Some("document body 0"));
        let md = id0.metadata.as_ref().expect("id0000 metadata");
        assert_eq!(md.get("n"), Some(&MetadataValue::Int(0)));

        let id_last = result
            .result
            .records
            .iter()
            .find(|r| r.id == format!("id{:04}", N - 1))
            .expect("last id present");
        assert_eq!(
            id_last.metadata.as_ref().unwrap().get("n"),
            Some(&MetadataValue::Int((N - 1) as i64))
        );
    }

    #[tokio::test]
    async fn test_add_run_existing_ids_skipped_and_later_ops_apply() {
        let mut ref_seg = TestReferenceSegment::default();
        let writer = SqliteMetadataWriter {
            db: get_new_sqlite_db().await,
        };
        let cas = CollectionAndSegments::test(3);
        let seg_id = cas.metadata_segment.id;

        // Seed: id1 already exists with metadata and a document.
        let seed = vec![add_log(
            0,
            "id1",
            scalar_meta(&[("a", UpdateMetadataValue::Int(1))]),
            Some("one"),
        )];
        ref_seg.apply_logs(seed.clone(), seg_id);
        let mut tx = writer.begin().await.expect("begin tx");
        writer
            .apply_logs(
                Chunk::new(seed.into()),
                seg_id,
                cas.collection.schema.clone(),
                &mut *tx,
            )
            .await
            .expect("apply seed");
        tx.commit().await.expect("commit seed");

        // Second call: an Add for the existing id must be skipped entirely,
        // while a fresh id in the same run is batched normally and a later
        // Update to the existing id still applies.
        let logs = vec![
            add_log(
                1,
                "id1",
                scalar_meta(&[("a", UpdateMetadataValue::Int(2))]),
                Some("two"),
            ),
            add_log(
                2,
                "id2",
                scalar_meta(&[("b", UpdateMetadataValue::Int(2))]),
                None,
            ),
            update_log(
                3,
                "id1",
                scalar_meta(&[("c", UpdateMetadataValue::Int(3))]),
                Some("one-b"),
            ),
        ];
        ref_seg.apply_logs(logs.clone(), seg_id);
        let mut tx = writer.begin().await.expect("begin tx");
        writer
            .apply_logs(
                Chunk::new(logs.into()),
                seg_id,
                cas.collection.schema.clone(),
                &mut *tx,
            )
            .await
            .expect("apply logs");
        tx.commit().await.expect("commit");

        let reader = SqliteMetadataReader {
            db: writer.db.clone(),
        };
        assert_state_matches_reference(&reader, &ref_seg, &cas).await;

        let plan = make_get_plan(&cas, None);
        let result = reader.get(plan).await.expect("get");
        assert_eq!(result.result.records.len(), 2);

        let id1 = result
            .result
            .records
            .iter()
            .find(|r| r.id == "id1")
            .expect("id1 present");
        // Skipped Add must not have overwritten metadata or document; the
        // Update must have merged c=3 and replaced the document.
        assert_eq!(id1.document.as_deref(), Some("one-b"));
        let md = id1.metadata.as_ref().expect("id1 metadata");
        assert_eq!(md.get("a"), Some(&MetadataValue::Int(1)));
        assert_eq!(md.get("c"), Some(&MetadataValue::Int(3)));

        let id2 = result
            .result
            .records
            .iter()
            .find(|r| r.id == "id2")
            .expect("id2 present");
        assert_eq!(
            id2.metadata.as_ref().unwrap().get("b"),
            Some(&MetadataValue::Int(2))
        );

        // Raw check: id1's FTS row must hold the updated document, and its
        // scalar metadata must not contain the skipped Add's value anywhere.
        let embedding_row_id: i64 =
            sqlx::query("SELECT id FROM embeddings WHERE segment_id = ? AND embedding_id = 'id1'")
                .bind(seg_id.to_string())
                .fetch_one(writer.db.get_conn())
                .await
                .expect("id1 row")
                .get(0);
        let fts_value: String =
            sqlx::query("SELECT string_value FROM embedding_fulltext_search WHERE rowid = ?")
                .bind(embedding_row_id)
                .fetch_one(writer.db.get_conn())
                .await
                .expect("fts row")
                .get(0);
        assert_eq!(fts_value, "one-b");
        let overwritten_rows: i64 =
            sqlx::query("SELECT COUNT(*) FROM embedding_metadata WHERE id = ? AND int_value = 2")
                .bind(embedding_row_id)
                .fetch_one(writer.db.get_conn())
                .await
                .expect("count")
                .get(0);
        assert_eq!(overwritten_rows, 0);
    }

    #[tokio::test]
    async fn test_add_run_with_array_metadata_mixed_with_scalar() {
        let mut ref_seg = TestReferenceSegment::default();
        let writer = SqliteMetadataWriter {
            db: get_new_sqlite_db().await,
        };
        let cas = CollectionAndSegments::test(3);
        let seg_id = cas.metadata_segment.id;

        // Array-valued Add metadata forces the WHOLE consecutive Add run
        // onto the unchanged per-record path (batching is all-or-nothing per
        // run, so no neighbour is batched either); this pins that fallback.
        let logs = vec![
            add_log(
                0,
                "id1",
                scalar_meta(&[
                    (
                        "tags",
                        UpdateMetadataValue::StringArray(vec!["a".to_string(), "b".to_string()]),
                    ),
                    ("scalar", UpdateMetadataValue::Str("s1".to_string())),
                ]),
                None,
            ),
            add_log(
                1,
                "id2",
                scalar_meta(&[("n", UpdateMetadataValue::Int(2))]),
                Some("doc2"),
            ),
            add_log(
                2,
                "id3",
                scalar_meta(&[("scores", UpdateMetadataValue::IntArray(vec![1, 2]))]),
                None,
            ),
        ];

        ref_seg.apply_logs(logs.clone(), seg_id);
        let mut tx = writer.begin().await.expect("begin tx");
        writer
            .apply_logs(
                Chunk::new(logs.into()),
                seg_id,
                cas.collection.schema.clone(),
                &mut *tx,
            )
            .await
            .expect("apply logs");
        tx.commit().await.expect("commit");

        let reader = SqliteMetadataReader {
            db: writer.db.clone(),
        };
        assert_state_matches_reference(&reader, &ref_seg, &cas).await;

        let plan = make_get_plan(&cas, None);
        let result = reader.get(plan).await.expect("get");
        assert_eq!(result.result.records.len(), 3);
        let id1 = result
            .result
            .records
            .iter()
            .find(|r| r.id == "id1")
            .expect("id1 present");
        let md = id1.metadata.as_ref().expect("id1 metadata");
        assert_eq!(
            md.get("tags"),
            Some(&MetadataValue::StringArray(vec![
                "a".to_string(),
                "b".to_string()
            ]))
        );
        assert_eq!(
            md.get("scalar"),
            Some(&MetadataValue::Str("s1".to_string()))
        );
        let id3 = result
            .result
            .records
            .iter()
            .find(|r| r.id == "id3")
            .expect("id3 present");
        assert_eq!(
            id3.metadata.as_ref().unwrap().get("scores"),
            Some(&MetadataValue::IntArray(vec![1, 2]))
        );
    }

    #[tokio::test]
    async fn test_add_run_schema_outcome_first_add_wins() {
        let writer = SqliteMetadataWriter {
            db: get_new_sqlite_db().await,
        };
        let cas = CollectionAndSegments::test(3);
        let seg_id = cas.metadata_segment.id;

        // Only records whose Add actually inserted a row may contribute to
        // the schema outcome. The duplicate Add carries a `ghost_key` no
        // other record has: if any implementation wrongly ran the schema
        // accumulation for skipped duplicates, `ghost_key` would leak into
        // the returned schema and this test would fail.
        let logs = vec![
            add_log(
                0,
                "id1",
                scalar_meta(&[("str_key", UpdateMetadataValue::Str("v".to_string()))]),
                None,
            ),
            add_log(
                1,
                "id1",
                scalar_meta(&[
                    ("int_key", UpdateMetadataValue::Int(1)),
                    ("ghost_key", UpdateMetadataValue::Str("ghost".to_string())),
                ]),
                None,
            ),
            add_log(
                2,
                "id2",
                scalar_meta(&[("int_key", UpdateMetadataValue::Int(2))]),
                None,
            ),
        ];
        let mut tx = writer.begin().await.expect("begin tx");
        let outcome = writer
            .apply_logs(
                Chunk::new(logs.into()),
                seg_id,
                Some(Schema::default()),
                &mut *tx,
            )
            .await
            .expect("apply logs");
        tx.commit().await.expect("commit");

        let schema_update = outcome
            .schema_update
            .clone()
            .expect("schema should be modified");
        let serialized = serde_json::to_string(&schema_update).expect("serialize schema");
        assert!(serialized.contains("str_key"));
        assert!(serialized.contains("int_key"));
        // The skipped duplicate Add's unique key must not leak into the
        // schema (first Add wins).
        assert!(
            !serialized.contains("ghost_key"),
            "ghost_key from the skipped duplicate Add leaked into the schema: {serialized}"
        );
        // ... and must not have been written to the scalar metadata table.
        let ghost_rows: i64 =
            sqlx::query("SELECT COUNT(*) FROM embedding_metadata WHERE key = 'ghost_key'")
                .fetch_one(writer.db.get_conn())
                .await
                .expect("ghost count")
                .get(0);
        assert_eq!(ghost_rows, 0, "ghost_key rows must not exist");

        // A follow-up run against the ACCUMULATED schema (as the backfill
        // caller reuses `schema_update`) that introduces no new keys must
        // not report a schema update.
        let logs2 = vec![add_log(
            3,
            "id3",
            scalar_meta(&[("str_key", UpdateMetadataValue::Str("x".to_string()))]),
            None,
        )];
        let mut tx = writer.begin().await.expect("begin tx");
        let outcome2 = writer
            .apply_logs(
                Chunk::new(logs2.into()),
                seg_id,
                outcome.schema_update,
                &mut *tx,
            )
            .await
            .expect("apply logs2");
        tx.commit().await.expect("commit2");
        assert!(
            outcome2.schema_update.is_none(),
            "no new keys -> no schema update"
        );
    }

    #[tokio::test]
    async fn test_add_run_with_backfill_record_between_adds() {
        let mut ref_seg = TestReferenceSegment::default();
        let writer = SqliteMetadataWriter {
            db: get_new_sqlite_db().await,
        };
        let cas = CollectionAndSegments::test(3);
        let seg_id = cas.metadata_segment.id;

        // BackfillFn records are no-ops for state but still contribute to
        // max_seq_id and break Add runs.
        let mut backfill_log = add_log(1, "id_skipped", None, None);
        backfill_log.record.operation = Operation::BackfillFn;
        let logs = vec![
            add_log(
                0,
                "id1",
                scalar_meta(&[("a", UpdateMetadataValue::Int(1))]),
                None,
            ),
            backfill_log,
            add_log(
                2,
                "id2",
                scalar_meta(&[("b", UpdateMetadataValue::Int(2))]),
                None,
            ),
        ];

        ref_seg.apply_logs(logs.clone(), seg_id);
        let mut tx = writer.begin().await.expect("begin tx");
        writer
            .apply_logs(
                Chunk::new(logs.into()),
                seg_id,
                cas.collection.schema.clone(),
                &mut *tx,
            )
            .await
            .expect("apply logs");
        tx.commit().await.expect("commit");

        let reader = SqliteMetadataReader {
            db: writer.db.clone(),
        };
        assert_state_matches_reference(&reader, &ref_seg, &cas).await;

        // max_seq_id must cover every log offset, including BackfillFn's.
        let max_seq_id = reader
            .current_max_seq_id(&seg_id)
            .await
            .expect("max seq id");
        assert_eq!(max_seq_id, 2);

        let plan = make_get_plan(&cas, None);
        let result = reader.get(plan).await.expect("get");
        assert_eq!(result.result.records.len(), 2);
    }

    /// Seeds the reachable orphan state produced by the pre-existing
    /// `sysdb::delete_collection_with_conn` bug: that path deletes the
    /// victim's `embedding_metadata`, `embedding_fulltext_search` and
    /// `embeddings` rows but leaves its `embedding_metadata_array` rows
    /// behind (foreign keys are off, so nothing blocks it). Returns the
    /// victim's `embeddings.id` so tests can assert rowid reuse.
    async fn seed_collection_delete_orphan(
        writer: &SqliteMetadataWriter,
        seg_id: SegmentUuid,
        victim: &str,
    ) -> i64 {
        let victim_row_id: i64 =
            sqlx::query("SELECT id FROM embeddings WHERE segment_id = ? AND embedding_id = ?")
                .bind(seg_id.to_string())
                .bind(victim)
                .fetch_one(writer.db.get_conn())
                .await
                .expect("victim row exists")
                .get(0);
        // Mirror sysdb's table-by-table cleanup — everything except the
        // array table, which is exactly the pre-existing bug.
        sqlx::query("DELETE FROM embedding_metadata WHERE id = ?")
            .bind(victim_row_id)
            .execute(writer.db.get_conn())
            .await
            .expect("delete scalar metadata");
        sqlx::query("DELETE FROM embedding_fulltext_search WHERE rowid = ?")
            .bind(victim_row_id)
            .execute(writer.db.get_conn())
            .await
            .expect("delete fts row");
        sqlx::query("DELETE FROM embeddings WHERE id = ?")
            .bind(victim_row_id)
            .execute(writer.db.get_conn())
            .await
            .expect("delete embeddings row");
        victim_row_id
    }

    /// Regression guard (review follow-up, case A): orphaned
    /// `embedding_metadata_array` rows are reachable — the sysdb
    /// collection-delete path leaves them behind, foreign keys are off, and
    /// SQLite reuses freed rowids. When a run contains a DIFFERENT record
    /// whose key collides with an orphan's key, cleanup must stay limited
    /// to the exact `(id, key)` pairs each record actually writes — the
    /// per-record path retains the unrelated orphan, and so must the
    /// batched path. (A cross-product over the run's key union would
    /// wrongly delete it.)
    #[tokio::test]
    async fn test_add_run_orphan_cross_product_legacy_parity() {
        let writer = SqliteMetadataWriter {
            db: get_new_sqlite_db().await,
        };
        let cas = CollectionAndSegments::test(3);
        let seg_id = cas.metadata_segment.id;

        // Victim: an embeddings row carrying two stale array rows under
        // key "tags".
        let mut seed_meta = HashMap::new();
        seed_meta.insert(
            "tags".to_string(),
            UpdateMetadataValue::StringArray(vec![
                "ghost_val".to_string(),
                "ghost_val2".to_string(),
            ]),
        );
        let seed_logs = vec![add_log(0, "victim", Some(seed_meta), None)];
        let mut tx = writer.begin().await.expect("begin seed tx");
        writer
            .apply_logs(
                Chunk::new(seed_logs.into()),
                seg_id,
                cas.collection.schema.clone(),
                &mut *tx,
            )
            .await
            .expect("apply seed");
        tx.commit().await.expect("commit seed");
        let victim_row_id = seed_collection_delete_orphan(&writer, seg_id, "victim").await;

        // Fresh run: n1 (first insert — inherits the victim's rowid) writes
        // key "a"; n2 writes key "tags". The orphan rows (victim rowid,
        // "tags") belong to NEITHER record's own cleanup set.
        let logs = vec![
            add_log(
                1,
                "n1",
                scalar_meta(&[("a", UpdateMetadataValue::Int(1))]),
                None,
            ),
            add_log(
                2,
                "n2",
                scalar_meta(&[("tags", UpdateMetadataValue::Int(9))]),
                None,
            ),
        ];
        let mut tx = writer.begin().await.expect("begin tx");
        writer
            .apply_logs(
                Chunk::new(logs.into()),
                seg_id,
                cas.collection.schema.clone(),
                &mut *tx,
            )
            .await
            .expect("apply logs");
        tx.commit().await.expect("commit");

        let n1_row_id: i64 =
            sqlx::query("SELECT id FROM embeddings WHERE segment_id = ? AND embedding_id = 'n1'")
                .bind(seg_id.to_string())
                .fetch_one(writer.db.get_conn())
                .await
                .expect("n1 row")
                .get(0);
        assert_eq!(
            n1_row_id, victim_row_id,
            "rowid must be reused for the orphan to be reachable"
        );

        // Legacy parity: the unrelated orphan rows must be retained.
        let stale_rows: i64 =
            sqlx::query("SELECT COUNT(*) FROM embedding_metadata_array WHERE id = ?")
                .bind(n1_row_id)
                .fetch_one(writer.db.get_conn())
                .await
                .expect("stale count")
                .get(0);
        assert_eq!(
            stale_rows, 2,
            "unrelated orphan array rows must be retained exactly as the \
             per-record path leaves them"
        );

        // Reads must match what the per-record path produces: n1 shows its
        // own scalar plus the phantom array; n2 shows its fresh scalar.
        let reader = SqliteMetadataReader {
            db: writer.db.clone(),
        };
        let plan = make_get_plan(&cas, None);
        let result = reader.get(plan).await.expect("get");
        assert_eq!(result.result.records.len(), 2);
        let n1 = result
            .result
            .records
            .iter()
            .find(|r| r.id == "n1")
            .expect("n1 present");
        let md = n1.metadata.as_ref().expect("n1 metadata");
        assert_eq!(md.get("a"), Some(&MetadataValue::Int(1)));
        match md.get("tags") {
            Some(MetadataValue::StringArray(arr)) => {
                let mut sorted = arr.clone();
                sorted.sort();
                assert_eq!(
                    sorted,
                    vec!["ghost_val".to_string(), "ghost_val2".to_string()]
                );
            }
            other => panic!("expected phantom StringArray for 'tags', got {:?}", other),
        }
        let n2 = result
            .result
            .records
            .iter()
            .find(|r| r.id == "n2")
            .expect("n2 present");
        assert_eq!(
            n2.metadata.as_ref().unwrap().get("tags"),
            Some(&MetadataValue::Int(9))
        );
    }

    /// Regression guard (review follow-up, case B): cleanup must never be
    /// skipped, no matter how many distinct scalar keys a run carries. With
    /// >=999 distinct keys, a stale orphan array row under a record's OWN
    /// key must still be cleared so the fresh scalar wins in GET and the
    /// filters stay consistent — exactly as the per-record path does. (A
    /// batched implementation that skips cleanup at high key counts lets
    /// the stale array rows shadow the fresh scalar in GET and contradict
    /// the scalar-equality filter.)
    #[tokio::test]
    async fn test_add_run_many_distinct_keys_cleanup_exact() {
        let writer = SqliteMetadataWriter {
            db: get_new_sqlite_db().await,
        };
        let cas = CollectionAndSegments::test(3);
        let seg_id = cas.metadata_segment.id;

        // Victim with a stale array under key "tags" (two exploded rows).
        let mut seed_meta = HashMap::new();
        seed_meta.insert(
            "tags".to_string(),
            UpdateMetadataValue::StringArray(vec![
                "ghost_val".to_string(),
                "ghost_val2".to_string(),
            ]),
        );
        let seed_logs = vec![add_log(0, "victim", Some(seed_meta), None)];
        let mut tx = writer.begin().await.expect("begin seed tx");
        writer
            .apply_logs(
                Chunk::new(seed_logs.into()),
                seg_id,
                cas.collection.schema.clone(),
                &mut *tx,
            )
            .await
            .expect("apply seed");
        tx.commit().await.expect("commit seed");
        let victim_row_id = seed_collection_delete_orphan(&writer, seg_id, "victim").await;

        // Run: 1000 consecutive Adds. m0 comes first (inherits the victim's
        // rowid) and writes key "tags" as a fresh scalar; the 999 fillers
        // carry 999 distinct keys, so the run holds 1000 distinct keys.
        let mut logs = vec![add_log(
            0,
            "m0",
            scalar_meta(&[("tags", UpdateMetadataValue::Str("fresh".to_string()))]),
            None,
        )];
        for i in 0..999i64 {
            logs.push(add_log(
                i + 1,
                &format!("filler{i:04}"),
                scalar_meta(&[(format!("k{i:04}").as_str(), UpdateMetadataValue::Int(i))]),
                None,
            ));
        }
        let mut tx = writer.begin().await.expect("begin tx");
        writer
            .apply_logs(
                Chunk::new(logs.into()),
                seg_id,
                cas.collection.schema.clone(),
                &mut *tx,
            )
            .await
            .expect("apply logs");
        tx.commit().await.expect("commit");

        let m0_row_id: i64 =
            sqlx::query("SELECT id FROM embeddings WHERE segment_id = ? AND embedding_id = 'm0'")
                .bind(seg_id.to_string())
                .fetch_one(writer.db.get_conn())
                .await
                .expect("m0 row")
                .get(0);
        assert_eq!(
            m0_row_id, victim_row_id,
            "rowid must be reused for the orphan to be reachable"
        );

        // The same-record stale array rows must be gone.
        let stale_rows: i64 =
            sqlx::query("SELECT COUNT(*) FROM embedding_metadata_array WHERE id = ?")
                .bind(m0_row_id)
                .fetch_one(writer.db.get_conn())
                .await
                .expect("stale count")
                .get(0);
        assert_eq!(
            stale_rows, 0,
            "stale array rows must be cleaned up regardless of distinct key count"
        );
        let fresh_scalar_rows: i64 = sqlx::query(
            "SELECT COUNT(*) FROM embedding_metadata \
             WHERE id = ? AND key = 'tags' AND string_value = 'fresh'",
        )
        .bind(m0_row_id)
        .fetch_one(writer.db.get_conn())
        .await
        .expect("fresh scalar count")
        .get(0);
        assert_eq!(fresh_scalar_rows, 1, "fresh scalar row must be present");

        let reader = SqliteMetadataReader {
            db: writer.db.clone(),
        };

        // GET returns the fresh scalar (no stale array shadowing it).
        let plan = make_get_plan(&cas, None);
        let result = reader.get(plan).await.expect("get");
        let m0 = result
            .result
            .records
            .iter()
            .find(|r| r.id == "m0")
            .expect("m0 present");
        assert_eq!(
            m0.metadata.as_ref().expect("m0 metadata").get("tags"),
            Some(&MetadataValue::Str("fresh".to_string()))
        );

        // Filter consistency: scalar equality matches m0 and the filtered
        // projection shows the fresh scalar.
        let eq_fresh = Where::Metadata(MetadataExpression {
            key: "tags".to_string(),
            comparison: MetadataComparison::Primitive(
                PrimitiveOperator::Equal,
                MetadataValue::Str("fresh".to_string()),
            ),
        });
        let plan = make_get_plan(&cas, Some(eq_fresh));
        let result = reader.get(plan).await.expect("filtered get");
        assert_eq!(result.result.records.len(), 1);
        assert_eq!(result.result.records[0].id, "m0");
        assert_eq!(
            result.result.records[0]
                .metadata
                .as_ref()
                .expect("metadata")
                .get("tags"),
            Some(&MetadataValue::Str("fresh".to_string()))
        );

        // The stale ghost value must not match anything.
        let contains_ghost = Where::Metadata(MetadataExpression {
            key: "tags".to_string(),
            comparison: MetadataComparison::ArrayContains(
                ContainsOperator::Contains,
                MetadataValue::Str("ghost_val".to_string()),
            ),
        });
        let plan = make_get_plan(&cas, Some(contains_ghost));
        let result = reader.get(plan).await.expect("contains get");
        assert_eq!(
            result.result.records.len(),
            0,
            "stale ghost values must not match after the fresh scalar write"
        );
    }

    // ─────────────────────────────────────────────────────────────────────
    // Perf evidence for #7895 (issue methodology: 2500-record add batches,
    // 4 scalar metadata keys + document, sequential batches on one DB).
    // Statement counts come from sqlx's per-statement tracing events (real
    // database instrumentation); wall time measures `apply_logs` only.
    // ─────────────────────────────────────────────────────────────────────

    struct QueryCounts {
        insert: AtomicU64,
        update: AtomicU64,
        delete: AtomicU64,
        select: AtomicU64,
        other: AtomicU64,
        captured_events: AtomicU64,
    }

    impl QueryCounts {
        fn new() -> Self {
            Self {
                insert: AtomicU64::new(0),
                update: AtomicU64::new(0),
                delete: AtomicU64::new(0),
                select: AtomicU64::new(0),
                other: AtomicU64::new(0),
                captured_events: AtomicU64::new(0),
            }
        }
    }

    static QUERY_COUNTS: OnceLock<QueryCounts> = OnceLock::new();

    static DELETE_STATEMENT_SAMPLE: OnceLock<std::sync::Mutex<Option<String>>> = OnceLock::new();

    /// Gates statement counting. Counting is enabled only for the dedicated
    /// counting phase and MUST be disabled during the timed phase so the
    /// instrumentation cannot bias the measurement.
    ///
    /// The gate is consulted dynamically: the subscriber overrides
    /// `register_callsite` to return `Interest::sometimes()`. Without that
    /// override, tracing's default registers each SQL callsite once —
    /// calling `enabled()` a single time and caching `Interest::always()` /
    /// `never()` — which would freeze whatever the gate happened to be at
    /// first use. With `sometimes()`, sqlx's per-statement
    /// `tracing::enabled!` check consults `enabled()` on every event, so a
    /// disabled gate costs only the callsite interest check.
    static COUNTING_ENABLED: AtomicBool = AtomicBool::new(false);

    /// Counts SQL statements issued by sqlx from its per-statement tracing
    /// events (target "sqlx::query"; the summary field carries the leading
    /// SQL verb).
    struct StatementCountingSubscriber;

    impl tracing::Subscriber for StatementCountingSubscriber {
        // Dynamic gating: report `sometimes` interest so `enabled()` is
        // consulted per event instead of being cached at callsite
        // registration (see COUNTING_ENABLED).
        fn register_callsite(
            &self,
            _meta: &'static tracing::Metadata<'static>,
        ) -> tracing::subscriber::Interest {
            tracing::subscriber::Interest::sometimes()
        }

        fn enabled(&self, meta: &tracing::Metadata<'_>) -> bool {
            COUNTING_ENABLED.load(Ordering::Relaxed) && meta.target().starts_with("sqlx")
        }

        fn new_span(&self, _attrs: &tracing::span::Attributes<'_>) -> tracing::Id {
            tracing::Id::from_u64(1)
        }

        fn record(&self, _span: &tracing::Id, _values: &tracing::span::Record<'_>) {}

        fn record_follows_from(&self, _span: &tracing::Id, _follows: &tracing::Id) {}

        fn event(&self, event: &tracing::Event<'_>) {
            struct SummaryVisitor {
                summary: Option<String>,
                statement: Option<String>,
            }

            impl tracing::field::Visit for SummaryVisitor {
                fn record_debug(
                    &mut self,
                    field: &tracing::field::Field,
                    value: &dyn std::fmt::Debug,
                ) {
                    if field.name() == "summary" {
                        self.summary = Some(format!("{value:?}"));
                    } else if field.name() == "db.statement" {
                        self.statement = Some(format!("{value:?}"));
                    }
                }
            }

            let counts = QUERY_COUNTS.get_or_init(QueryCounts::new);
            let mut visitor = SummaryVisitor {
                summary: None,
                statement: None,
            };
            event.record(&mut visitor);
            counts.captured_events.fetch_add(1, Ordering::Relaxed);
            let verb = visitor
                .summary
                .unwrap_or_default()
                .trim_matches('"')
                .split_whitespace()
                .next()
                .unwrap_or("")
                .to_ascii_uppercase();
            if verb == "DELETE" {
                let sample_cell =
                    DELETE_STATEMENT_SAMPLE.get_or_init(|| std::sync::Mutex::new(None));
                if let Ok(mut sample) = sample_cell.lock() {
                    if sample.is_none() {
                        *sample = visitor.statement.take();
                    }
                }
            }
            let bucket = match verb.as_str() {
                "INSERT" => &counts.insert,
                "UPDATE" => &counts.update,
                "DELETE" => &counts.delete,
                "SELECT" => &counts.select,
                _ => &counts.other,
            };
            bucket.fetch_add(1, Ordering::Relaxed);
        }

        fn enter(&self, _span: &tracing::Id) {}
        fn exit(&self, _span: &tracing::Id) {}
    }

    fn make_add_batch(batch_index: i64, record_count: usize) -> Vec<LogRecord> {
        (0..record_count)
            .map(|i| LogRecord {
                log_offset: batch_index * 10_000_000 + i as i64,
                record: OperationRecord {
                    id: format!("b{batch_index}_id{i:06}"),
                    embedding: Some(vec![0.5f32; 128]),
                    encoding: None,
                    metadata: scalar_meta(&[
                        ("int_key", UpdateMetadataValue::Int(i as i64)),
                        ("float_key", UpdateMetadataValue::Float(i as f64 * 0.5)),
                        (
                            "str_key",
                            UpdateMetadataValue::Str(format!("string value {i}")),
                        ),
                        ("bool_key", UpdateMetadataValue::Bool(i % 2 == 0)),
                    ]),
                    document: Some(format!(
                        "This is the document body for record {i} in batch \
                             {batch_index}, padded with some text so trigram \
                             tokenization sees realistic content."
                    )),
                    operation: Operation::Add,
                },
            })
            .collect()
    }

    #[ignore = "perf harness for #7895 (path must be fully qualified for --exact): \
                cargo test -p chroma-segment --lib \
                sqlite_metadata::tests::bench_apply_logs_add_batch -- \
                --ignored --exact --nocapture"]
    #[tokio::test]
    async fn bench_apply_logs_add_batch() {
        const RECORD_COUNT: usize = 2500;
        const TIMED_BATCHES: usize = 7;

        // Statement counting must not race with other tests: this bench is
        // meant to be invoked in isolation (see the #[ignore] hint).
        let counts = QUERY_COUNTS.get_or_init(QueryCounts::new);
        let _ = tracing::subscriber::set_global_default(StatementCountingSubscriber);

        let writer = SqliteMetadataWriter {
            db: get_new_sqlite_db().await,
        };
        let cas = CollectionAndSegments::test(3);
        let seg_id = cas.metadata_segment.id;

        // ── Phase 1: statement counts for one 2500-record add batch
        // (counting ENABLED) ──
        let snapshot = || {
            (
                counts.insert.load(Ordering::Relaxed),
                counts.update.load(Ordering::Relaxed),
                counts.delete.load(Ordering::Relaxed),
                counts.select.load(Ordering::Relaxed),
                counts.other.load(Ordering::Relaxed),
                counts.captured_events.load(Ordering::Relaxed),
            )
        };
        COUNTING_ENABLED.store(true, Ordering::Relaxed);
        let logs = make_add_batch(0, RECORD_COUNT);
        let before = snapshot();
        let mut tx = writer.begin().await.expect("begin tx");
        writer
            .apply_logs(
                Chunk::new(logs.into()),
                seg_id,
                cas.collection.schema.clone(),
                &mut *tx,
            )
            .await
            .expect("apply logs (counted batch)");
        tx.commit().await.expect("commit");
        let after = snapshot();
        // Counting is off for everything that follows.
        COUNTING_ENABLED.store(false, Ordering::Relaxed);
        let total_counted = after.5 - before.5;
        println!(
            "[bench] 2500-record add batch statement counts (sqlx tracing): \
             INSERT={} UPDATE={} DELETE={} SELECT={} OTHER={} TOTAL={}",
            after.0 - before.0,
            after.1 - before.1,
            after.2 - before.2,
            after.3 - before.3,
            after.4 - before.4,
            total_counted
        );
        assert!(
            total_counted > 0,
            "statement counting captured 0 events - instrumentation failed; \
             refusing to report timing without verified counting"
        );
        if let Some(sample) = DELETE_STATEMENT_SAMPLE
            .get_or_init(|| std::sync::Mutex::new(None))
            .lock()
            .unwrap()
            .as_ref()
        {
            println!("[bench] sample DELETE statement: {sample}");
        }

        // ── Phase 2: wall time of apply_logs over sequential batches,
        // with counting DISABLED so the instrumentation cannot bias the
        // measurement ──
        let disabled_snapshot = snapshot();
        let mut elapsed_ms: Vec<f64> = Vec::with_capacity(TIMED_BATCHES);
        for batch in 1..=TIMED_BATCHES {
            let logs = make_add_batch(batch as i64, RECORD_COUNT);
            let mut tx = writer.begin().await.expect("begin tx");
            let start = Instant::now();
            writer
                .apply_logs(
                    Chunk::new(logs.into()),
                    seg_id,
                    cas.collection.schema.clone(),
                    &mut *tx,
                )
                .await
                .expect("apply logs (timed batch)");
            elapsed_ms.push(start.elapsed().as_secs_f64() * 1000.0);
            tx.commit().await.expect("commit");
        }

        // The timed phase must not have captured any statement events.
        assert_eq!(
            snapshot(),
            disabled_snapshot,
            "statement counting was active during the timed phase; \
             the timing measurement is biased"
        );

        // Sanity: every record from every batch landed in `embeddings`.
        let total_rows: i64 = sqlx::query("SELECT COUNT(*) FROM embeddings")
            .fetch_one(writer.db.get_conn())
            .await
            .expect("count rows")
            .get(0);
        assert_eq!(
            total_rows,
            (RECORD_COUNT * (TIMED_BATCHES + 1)) as i64,
            "all records from all batches must be inserted"
        );

        let mut sorted = elapsed_ms.clone();
        sorted.sort_by(|a, b| a.partial_cmp(b).unwrap());
        // Drop the first batch as warmup; median over the rest.
        let tail = &sorted[1..];
        let median = tail[tail.len() / 2];
        for (i, ms) in elapsed_ms.iter().enumerate() {
            println!("[bench] apply_logs batch {}: {:.1} ms", i + 1, ms);
        }
        println!(
            "[bench] apply_logs 2500-record add batch: median of last {} = {:.1} ms \
             (min {:.1}, max {:.1})",
            tail.len(),
            median,
            sorted[0],
            sorted[sorted.len() - 1]
        );
    }
}
