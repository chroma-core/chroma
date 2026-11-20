// The Search API on a SPANN collection, with the search in two moments (SQLite in its snapshot, then the files) against
// the reference search that does all of it in one snapshot of SQLite: the same searches on the same collection answer
// the same records, in the same order, with the same documents, embeddings, metadata and scores.

use super::*;
use chroma_types::operator::{Aggregate, GroupBy, Key, QueryVector, Rank, RankExpr, Select};
use chroma_types::{
    IndexConfig, Metadata, MetadataComparison, MetadataExpression, MetadataValue,
    PrimitiveOperator, SparseIndexAlgorithm, SparseVector, SparseVectorIndexConfig, UpdateMetadata,
    UpdateMetadataValue, Where,
};
use std::sync::atomic::Ordering;

const DIMENSION: usize = 8;
const RECORDS: usize = 200;
const SPARSE_KEY: &str = "sparse";

// Numbers in [0, 1) of a generator of its own (xorshift64*), the same at every run: random embeddings and sparse values
// leave no two records with the same score, where the two searches may order them differently.
struct Numbers(u64);

impl Numbers {
    fn next(&mut self) -> f32 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        (self.0.wrapping_mul(0x2545_f491_4f6c_dd1d) >> 40) as f32 / (1u64 << 24) as f32
    }

    fn dense(&mut self) -> Vec<f32> {
        (0..DIMENSION).map(|_| self.next() * 2.0 - 1.0).collect()
    }

    // Three of the 40 dimensions, in order, with their values.
    fn sparse(&mut self) -> SparseVector {
        let mut indices = Vec::new();
        while indices.len() < 3 {
            let index = (self.next() * 40.0) as u32;
            if !indices.contains(&index) {
                indices.push(index);
            }
        }
        indices.sort_unstable();
        SparseVector::from_pairs(indices.into_iter().map(|index| (index, self.next() + 0.01)))
    }
}

// The metadata of record i, for an add: a group of five, a kind of three, a sparse vector, and one key of each other
// type of metadata, since the search in two moments takes the metadata from the record segment and the search in one
// snapshot from SQLite.
fn metadata_of(i: usize, numbers: &mut Numbers) -> Metadata {
    [
        ("group".to_string(), MetadataValue::Int((i % 5) as i64)),
        (
            "kind".to_string(),
            MetadataValue::Str(["a", "b", "c"][i % 3].to_string()),
        ),
        (
            SPARSE_KEY.to_string(),
            MetadataValue::SparseVector(numbers.sparse()),
        ),
        ("even".to_string(), MetadataValue::Bool(i.is_multiple_of(2))),
        (
            "weight".to_string(),
            MetadataValue::Float(numbers.next() as f64),
        ),
        (
            "flags".to_string(),
            MetadataValue::BoolArray(vec![i.is_multiple_of(2), i.is_multiple_of(3)]),
        ),
        (
            "counts".to_string(),
            MetadataValue::IntArray(vec![i as i64, (i * 7 % 11) as i64]),
        ),
        (
            "weights".to_string(),
            MetadataValue::FloatArray(vec![numbers.next() as f64, numbers.next() as f64]),
        ),
        (
            "tags".to_string(),
            MetadataValue::StringArray(vec![format!("t{}", i % 4), format!("u{}", i % 6)]),
        ),
    ]
    .into_iter()
    .collect()
}

// The same, for an upsert.
fn update_metadata_of(i: usize, numbers: &mut Numbers) -> UpdateMetadata {
    [
        (
            "group".to_string(),
            UpdateMetadataValue::Int((i % 5) as i64),
        ),
        (
            "kind".to_string(),
            UpdateMetadataValue::Str(["a", "b", "c"][i % 3].to_string()),
        ),
        (
            SPARSE_KEY.to_string(),
            UpdateMetadataValue::SparseVector(numbers.sparse()),
        ),
        (
            "even".to_string(),
            UpdateMetadataValue::Bool(i.is_multiple_of(2)),
        ),
        (
            "weight".to_string(),
            UpdateMetadataValue::Float(numbers.next() as f64),
        ),
        (
            "flags".to_string(),
            UpdateMetadataValue::BoolArray(vec![i.is_multiple_of(2), i.is_multiple_of(3)]),
        ),
        (
            "counts".to_string(),
            UpdateMetadataValue::IntArray(vec![i as i64, (i * 7 % 11) as i64]),
        ),
        (
            "weights".to_string(),
            UpdateMetadataValue::FloatArray(vec![numbers.next() as f64, numbers.next() as f64]),
        ),
        (
            "tags".to_string(),
            UpdateMetadataValue::StringArray(vec![format!("t{}", i % 4), format!("u{}", i % 6)]),
        ),
    ]
    .into_iter()
    .collect()
}

// A SPANN collection with a sparse index on SPARSE_KEY and the records given with a document and metadata, added in
// four writes, each with its flush; then a delete and an upsert, each with its flush too, so that the offsets of the
// record segment are not the rows of SQLite. With in_the_log, the last add, the delete and the upsert stay in the log
// after the last flush.
async fn collection_to_search(
    frontend: &mut ServiceBasedFrontend,
    numbers: &mut Numbers,
    records: usize,
    in_the_log: bool,
) -> CollectionUuid {
    let schema = Schema::new_default(KnnIndex::Spann)
        .create_index(
            Some(SPARSE_KEY),
            IndexConfig::SparseVector(SparseVectorIndexConfig {
                embedding_function: None,
                source_key: None,
                bm25: None,
                algorithm: SparseIndexAlgorithm::default(),
            }),
        )
        .expect("a sparse index on the key sparse");
    let collection_id = frontend
        .create_collection(
            CreateCollectionRequest::try_new(
                TENANT.to_string(),
                DatabaseName::new(DATABASE).unwrap(),
                "two-moments".to_string(),
                None,
                None,
                Some(schema),
                false,
            )
            .unwrap(),
        )
        .await
        .unwrap()
        .collection_id;
    let numbers_of = |range: std::ops::Range<usize>| range.collect::<Vec<_>>();
    let chunks = numbers_of(0..records);
    let chunks = chunks.chunks(records / 4).collect::<Vec<_>>();
    for (at, chunk) in chunks.iter().enumerate() {
        frontend
            .add(
                AddCollectionRecordsRequest::try_new(
                    TENANT.to_string(),
                    DATABASE.to_string(),
                    collection_id,
                    chunk.iter().map(|i| format!("r{i}")).collect(),
                    chunk.iter().map(|_| numbers.dense()).collect(),
                    Some(
                        chunk
                            .iter()
                            .map(|i| Some(format!("document r{i}")))
                            .collect(),
                    ),
                    None,
                    Some(
                        chunk
                            .iter()
                            .map(|&i| Some(metadata_of(i, numbers)))
                            .collect(),
                    ),
                )
                .unwrap(),
            )
            .await
            .unwrap();
        if !(in_the_log && at + 1 == chunks.len()) {
            flush_spann(frontend, collection_id).await;
        }
    }
    frontend
        .delete(
            DeleteCollectionRecordsRequest::try_new(
                TENANT.to_string(),
                DATABASE.to_string(),
                collection_id,
                Some(vec!["r3".to_string(), "r42".to_string()]),
                None,
                None,
            )
            .unwrap(),
            String::new(),
        )
        .await
        .unwrap();
    if !in_the_log {
        flush_spann(frontend, collection_id).await;
    }
    frontend
        .upsert(
            UpsertCollectionRecordsRequest::try_new(
                TENANT.to_string(),
                DATABASE.to_string(),
                collection_id,
                vec!["r7".to_string(), "r3".to_string()],
                vec![numbers.dense(), numbers.dense()],
                Some(vec![
                    Some("document r7 changed".to_string()),
                    Some("document r3 again".to_string()),
                ]),
                None,
                Some(vec![
                    Some(update_metadata_of(7, numbers)),
                    Some(update_metadata_of(3, numbers)),
                ]),
            )
            .unwrap(),
        )
        .await
        .unwrap();
    if !in_the_log {
        flush_spann(frontend, collection_id).await;
    }
    collection_id
}

fn knn(query: QueryVector, key: Key, limit: u32, return_rank: bool) -> RankExpr {
    RankExpr::Knn {
        query,
        key,
        limit,
        default: if return_rank {
            Some(limit as f32)
        } else {
            None
        },
        return_rank,
    }
}

fn group_is(group: i64) -> Where {
    Where::Metadata(MetadataExpression {
        key: "group".to_string(),
        comparison: MetadataComparison::Primitive(
            PrimitiveOperator::Equal,
            MetadataValue::Int(group),
        ),
    })
}

fn select(keys: &[Key]) -> Select {
    Select {
        keys: keys.iter().cloned().collect(),
    }
}

// The searches to compare, by name: dense, sparse and hybrid ranks, with a filter by metadata, by ids and by both, with
// limit and offset, with group_by, with each key of the selection, and without a rank.
fn searches(numbers: &mut Numbers) -> Vec<(&'static str, SearchPayload)> {
    let all = [Key::Document, Key::Embedding, Key::Metadata, Key::Score];
    let dense = QueryVector::Dense(numbers.dense());
    let sparse = QueryVector::Sparse(numbers.sparse());
    let sparse_key = Key::MetadataField(SPARSE_KEY.to_string());
    let some_ids = (0..RECORDS)
        .step_by(3)
        .map(|i| format!("r{i}"))
        .collect::<Vec<_>>();
    let ranked =
        |expr: RankExpr, filter: Filter, offset: u32, limit: u32, keys: &[Key]| SearchPayload {
            filter,
            rank: Rank { expr: Some(expr) },
            limit: Limit {
                offset,
                limit: Some(limit),
            },
            select: select(keys),
            ..Default::default()
        };
    let no_filter = || Filter {
        query_ids: None,
        where_clause: None,
    };
    // Reciprocal rank fusion of the dense and the sparse rank.
    let hybrid = RankExpr::Summation(
        [
            knn(dense.clone(), Key::Embedding, 60, true),
            knn(sparse.clone(), sparse_key.clone(), 60, true),
        ]
        .into_iter()
        .map(|rank| RankExpr::Division {
            left: Box::new(RankExpr::Value(-1.0)),
            right: Box::new(RankExpr::Summation(vec![RankExpr::Value(60.0), rank])),
        })
        .collect(),
    );
    vec![
        (
            "dense",
            ranked(
                knn(dense.clone(), Key::Embedding, 20, false),
                no_filter(),
                0,
                10,
                &all,
            ),
        ),
        (
            "dense, where",
            ranked(
                knn(dense.clone(), Key::Embedding, 20, false),
                Filter {
                    query_ids: None,
                    where_clause: Some(group_is(2)),
                },
                0,
                10,
                &all,
            ),
        ),
        (
            "dense, ids",
            ranked(
                knn(dense.clone(), Key::Embedding, 20, false),
                Filter {
                    query_ids: Some(some_ids.clone()),
                    where_clause: None,
                },
                0,
                10,
                &all,
            ),
        ),
        (
            "dense, where and ids",
            ranked(
                knn(dense.clone(), Key::Embedding, 20, false),
                Filter {
                    query_ids: Some(some_ids.clone()),
                    where_clause: Some(group_is(1)),
                },
                0,
                10,
                &all,
            ),
        ),
        (
            "dense, offset",
            ranked(
                knn(dense.clone(), Key::Embedding, 20, false),
                no_filter(),
                3,
                5,
                &all,
            ),
        ),
        (
            "sparse",
            ranked(
                knn(sparse.clone(), sparse_key.clone(), 20, false),
                no_filter(),
                0,
                10,
                &all,
            ),
        ),
        (
            "sparse, where",
            ranked(
                knn(sparse.clone(), sparse_key.clone(), 20, false),
                Filter {
                    query_ids: None,
                    where_clause: Some(group_is(4)),
                },
                0,
                10,
                &all,
            ),
        ),
        ("hybrid", ranked(hybrid.clone(), no_filter(), 0, 10, &all)),
        (
            "hybrid, where and offset",
            ranked(
                hybrid,
                Filter {
                    query_ids: None,
                    where_clause: Some(group_is(3)),
                },
                2,
                6,
                &all,
            ),
        ),
        (
            "dense, group_by",
            SearchPayload {
                group_by: GroupBy {
                    keys: vec![Key::MetadataField("kind".to_string())],
                    aggregate: Some(Aggregate::MinK {
                        keys: vec![Key::Score],
                        k: 2,
                    }),
                },
                ..ranked(
                    knn(dense.clone(), Key::Embedding, 50, false),
                    no_filter(),
                    0,
                    6,
                    &all,
                )
            },
        ),
        (
            "dense, document only",
            ranked(
                knn(dense.clone(), Key::Embedding, 20, false),
                no_filter(),
                0,
                10,
                &[Key::Document],
            ),
        ),
        (
            "dense, metadata only",
            ranked(
                knn(dense.clone(), Key::Embedding, 20, false),
                no_filter(),
                0,
                10,
                &[Key::Metadata],
            ),
        ),
        (
            "dense, embedding only",
            ranked(
                knn(dense.clone(), Key::Embedding, 20, false),
                no_filter(),
                0,
                10,
                &[Key::Embedding],
            ),
        ),
        (
            "dense, score only",
            ranked(
                knn(dense, Key::Embedding, 20, false),
                no_filter(),
                0,
                10,
                &[Key::Score],
            ),
        ),
        (
            "no rank, where and offset",
            SearchPayload {
                filter: Filter {
                    query_ids: None,
                    where_clause: Some(group_is(1)),
                },
                rank: Rank { expr: None },
                limit: Limit {
                    offset: 2,
                    limit: Some(7),
                },
                select: select(&[Key::Document, Key::Metadata]),
                ..Default::default()
            },
        ),
        (
            "no rank, ids",
            SearchPayload {
                filter: Filter {
                    query_ids: Some(some_ids),
                    where_clause: None,
                },
                rank: Rank { expr: None },
                limit: Limit {
                    offset: 0,
                    limit: Some(500),
                },
                select: select(&[Key::Document, Key::Embedding]),
                ..Default::default()
            },
        ),
    ]
}

// One search of the collection, with the search in one snapshot or in two moments.
async fn search_with(
    frontend: &mut ServiceBasedFrontend,
    collection_id: CollectionUuid,
    payload: SearchPayload,
    in_one_snapshot: bool,
) -> Result<SearchResponse, String> {
    local_executor(frontend)
        .search_in_one_snapshot
        .store(in_one_snapshot, Ordering::SeqCst);
    frontend
        .search(
            SearchRequest::try_new(
                TENANT.to_string(),
                DATABASE.to_string(),
                collection_id,
                vec![payload],
                chroma_types::plan::ReadLevel::default(),
            )
            .map_err(|err| format!("request: {err}"))?,
        )
        .await
        .map_err(|err| format!("search: {err}"))
}

// What differs between the answers of the two searches.
fn differences(
    name: &str,
    one_snapshot: &SearchResponse,
    two_moments: &SearchResponse,
) -> Vec<String> {
    let mut wrong = Vec::new();
    let mut compare = |part: &str, same: bool, both: String| {
        if !same {
            wrong.push(format!("{name}: the {part} differ: {both}"));
        }
    };
    compare(
        "ids",
        one_snapshot.ids == two_moments.ids,
        format!("{:?} against {:?}", one_snapshot.ids, two_moments.ids),
    );
    compare(
        "documents",
        one_snapshot.documents == two_moments.documents,
        format!(
            "{:?} against {:?}",
            one_snapshot.documents, two_moments.documents
        ),
    );
    compare(
        "embeddings",
        one_snapshot.embeddings == two_moments.embeddings,
        format!(
            "{:?} against {:?}",
            one_snapshot.embeddings, two_moments.embeddings
        ),
    );
    compare(
        "metadata",
        one_snapshot.metadatas == two_moments.metadatas,
        format!(
            "{:?} against {:?}",
            one_snapshot.metadatas, two_moments.metadatas
        ),
    );
    compare(
        "scores",
        one_snapshot.scores == two_moments.scores,
        format!("{:?} against {:?}", one_snapshot.scores, two_moments.scores),
    );
    wrong
}

// The same searches on the same SPANN collection, in one snapshot and in two moments, answer the same, and none of them
// answers nothing: two empty answers would prove nothing.
#[test]
fn a_spann_search_in_two_moments_answers_as_in_one_snapshot() {
    on_a_large_stack(
        TestRuntime::FourWorkers,
        a_spann_search_in_two_moments_answers_as_in_one_snapshot_impl,
    )
}

async fn a_spann_search_in_two_moments_answers_as_in_one_snapshot_impl() {
    let root = tempfile::tempdir().unwrap();
    let mut frontend = frontend_with_spann(root.path(), true).await;
    let mut numbers = Numbers(0x5eed_1234_abcd_ef01);
    let collection_id = collection_to_search(&mut frontend, &mut numbers, RECORDS, false).await;
    let mut wrong = Vec::new();
    for (name, payload) in searches(&mut numbers) {
        let one_snapshot = search_with(&mut frontend, collection_id, payload.clone(), true).await;
        let two_moments = search_with(&mut frontend, collection_id, payload, false).await;
        match (one_snapshot, two_moments) {
            (Ok(one_snapshot), Ok(two_moments)) => {
                if one_snapshot.ids.iter().all(|ids| ids.is_empty()) {
                    wrong.push(format!("{name}: no records"));
                }
                wrong.extend(differences(name, &one_snapshot, &two_moments));
            }
            (one_snapshot, two_moments) => wrong.push(format!(
                "{name}: in one snapshot {:?}, in two moments {:?}",
                one_snapshot.err(),
                two_moments.err()
            )),
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

// A SPANN collection with its dimension but no files yet, as after a first write that failed once the frontend gave the
// collection its dimension: a search answers none, as a query and a get do, in two moments as in one snapshot.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_spann_search_of_a_collection_with_a_dimension_and_no_files_answers_none() {
    let root = tempfile::tempdir().unwrap();
    let mut frontend = frontend_with_spann(root.path(), true).await;
    let collection_id = frontend
        .create_collection(
            CreateCollectionRequest::try_new(
                TENANT.to_string(),
                DatabaseName::new(DATABASE).unwrap(),
                "dimension-only".to_string(),
                None,
                None,
                Some(Schema::new_default(KnnIndex::Spann)),
                false,
            )
            .unwrap(),
        )
        .await
        .unwrap()
        .collection_id;
    frontend
        .set_collection_dimension(DatabaseName::new(DATABASE).unwrap(), collection_id, 2)
        .await
        .unwrap();
    let payloads = [
        SearchPayload {
            rank: Rank {
                expr: Some(knn(
                    QueryVector::Dense(vec![1.0, 0.5]),
                    Key::Embedding,
                    10,
                    false,
                )),
            },
            select: select(&[Key::Document, Key::Score]),
            ..Default::default()
        },
        SearchPayload::default(),
    ];
    for in_one_snapshot in [false, true] {
        for payload in payloads.clone() {
            match search_with(&mut frontend, collection_id, payload, in_one_snapshot).await {
                Ok(response) => assert!(
                    response.ids.iter().all(|ids| ids.is_empty()),
                    "in one snapshot {in_one_snapshot}: {:?}",
                    response.ids
                ),
                Err(err) => panic!("in one snapshot {in_one_snapshot}: {err}"),
            }
        }
    }
    let query = frontend
        .query(
            QueryRequest::try_new(
                TENANT.to_string(),
                DATABASE.to_string(),
                collection_id,
                None,
                None,
                vec![vec![1.0, 0.5]],
                10,
                chroma_types::IncludeList::default_query(),
            )
            .unwrap(),
        )
        .await
        .unwrap();
    assert!(query.ids.iter().all(|ids| ids.is_empty()));
    match spann_read(&mut frontend, collection_id, SpannRead::Get).await {
        Ok(ReadAnswer::Records(records)) => assert!(records[0].is_empty()),
        other => panic!("the get answered {other:?}"),
    }
}

// The time of the searches in two moments and in one snapshot, on the same collection of 2000 records: run by hand, in
// release (cargo test --release ... -- --ignored --nocapture). For each search, 20 rounds of one run of each, the
// first of the two in turn; it prints the median, the lowest and the highest of each, in ms, and in how many rounds the
// search in two moments was faster.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "a measure of the time of the searches, run by hand in release"]
async fn spann_search_times_in_two_moments_and_in_one_snapshot() {
    let root = tempfile::tempdir().unwrap();
    let mut frontend = frontend_with_spann(root.path(), true).await;
    let mut numbers = Numbers(0x5eed_1234_abcd_ef01);
    let collection_id = collection_to_search(&mut frontend, &mut numbers, 2000, false).await;
    for (name, payload) in searches(&mut numbers) {
        let mut two_moments = Vec::new();
        let mut one_snapshot = Vec::new();
        let mut faster = 0;
        for round in 0..20 {
            // The time of the search in two moments, then of the search in one snapshot.
            let mut took = [0.0; 2];
            let order = if round % 2 == 0 {
                [false, true]
            } else {
                [true, false]
            };
            for in_one_snapshot in order {
                let start = std::time::Instant::now();
                search_with(
                    &mut frontend,
                    collection_id,
                    payload.clone(),
                    in_one_snapshot,
                )
                .await
                .unwrap();
                took[in_one_snapshot as usize] = start.elapsed().as_secs_f64() * 1000.0;
            }
            if took[0] < took[1] {
                faster += 1;
            }
            two_moments.push(took[0]);
            one_snapshot.push(took[1]);
        }
        let spread = |mut times: Vec<f64>| {
            times.sort_by(|a, b| a.total_cmp(b));
            (times[times.len() / 2], times[0], times[times.len() - 1])
        };
        let (two, two_lowest, two_highest) = spread(two_moments);
        let (one, one_lowest, one_highest) = spread(one_snapshot);
        let two = format!("in two moments {two:.2} ms ({two_lowest:.2}-{two_highest:.2})");
        let one = format!("in one snapshot {one:.2} ms ({one_lowest:.2}-{one_highest:.2})");
        println!("{name}: {two}, {one}, the two moments faster in {faster} of 20 rounds");
    }
}

// The same searches on a SPANN collection whose last add, delete and upsert are in the log after its last flush answer
// the same in one snapshot as in two moments, and the same before the flush of that log as after it: the reads merge the
// log as the files hold it once flushed. None of them answers nothing.
#[test]
fn a_spann_search_with_a_log_answers_as_after_its_flush() {
    on_a_large_stack(
        TestRuntime::FourWorkers,
        a_spann_search_with_a_log_answers_as_after_its_flush_impl,
    )
}

async fn a_spann_search_with_a_log_answers_as_after_its_flush_impl() {
    let root = tempfile::tempdir().unwrap();
    let mut frontend = frontend_with_spann(root.path(), true).await;
    let mut numbers = Numbers(0x5eed_1234_abcd_ef01);
    let collection_id = collection_to_search(&mut frontend, &mut numbers, RECORDS, true).await;
    let payloads = searches(&mut numbers);
    let mut wrong = Vec::new();
    let mut with_the_log = Vec::new();
    for (name, payload) in &payloads {
        let one_snapshot = search_with(&mut frontend, collection_id, payload.clone(), true).await;
        let two_moments = search_with(&mut frontend, collection_id, payload.clone(), false).await;
        match (one_snapshot, two_moments) {
            (Ok(one_snapshot), Ok(two_moments)) => {
                if two_moments.ids.iter().all(|ids| ids.is_empty()) {
                    wrong.push(format!("{name}: no records"));
                }
                wrong.extend(differences(
                    &format!("{name}, with the log, in one snapshot against two moments"),
                    &one_snapshot,
                    &two_moments,
                ));
                with_the_log.push(Some(two_moments));
            }
            (one_snapshot, two_moments) => {
                wrong.push(format!(
                    "{name}, with the log: in one snapshot {:?}, in two moments {:?}",
                    one_snapshot.err(),
                    two_moments.err()
                ));
                with_the_log.push(None);
            }
        }
    }
    flush_spann(&frontend, collection_id).await;
    for ((name, payload), before) in payloads.into_iter().zip(with_the_log) {
        match (
            before,
            search_with(&mut frontend, collection_id, payload, false).await,
        ) {
            (Some(before), Ok(after)) => wrong.extend(differences(
                &format!("{name}, with the log against after its flush"),
                &before,
                &after,
            )),
            (_, Err(err)) => wrong.push(format!("{name}, after the flush: {err}")),
            (None, Ok(_)) => {}
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

// One search at a read level, in two moments.
async fn search_at(
    frontend: &mut ServiceBasedFrontend,
    collection_id: CollectionUuid,
    payload: SearchPayload,
    read_level: chroma_types::plan::ReadLevel,
) -> Result<SearchResponse, String> {
    frontend
        .search(
            SearchRequest::try_new(
                TENANT.to_string(),
                DATABASE.to_string(),
                collection_id,
                vec![payload],
                read_level,
            )
            .map_err(|err| format!("request: {err}"))?,
        )
        .await
        .map_err(|err| format!("search: {err}"))
}

async fn add_to_the_log(
    frontend: &mut ServiceBasedFrontend,
    numbers: &mut Numbers,
    collection_id: CollectionUuid,
    records: std::ops::Range<usize>,
) {
    let records: Vec<usize> = records.collect();
    frontend
        .add(
            AddCollectionRecordsRequest::try_new(
                TENANT.to_string(),
                DATABASE.to_string(),
                collection_id,
                records.iter().map(|i| format!("r{i}")).collect(),
                records.iter().map(|_| numbers.dense()).collect(),
                Some(
                    records
                        .iter()
                        .map(|i| Some(format!("document r{i}")))
                        .collect(),
                ),
                None,
                Some(
                    records
                        .iter()
                        .map(|&i| Some(metadata_of(i, numbers)))
                        .collect(),
                ),
            )
            .unwrap(),
        )
        .await
        .unwrap();
}

// As distributed Chroma, a search reads the log as its read level asks: every search of the collection, with a dense, sparse or
// hybrid rank, a filter, a group by or no rank, at IndexOnly answers as before the records of the log were written, and at
// IndexAndBoundedWal as when the log held only the records of its bound; at IndexAndWal it sees them all.
#[test]
fn a_spann_search_reads_the_log_as_its_read_level_asks() {
    on_a_large_stack(
        TestRuntime::FourWorkers,
        a_spann_search_reads_the_log_as_its_read_level_asks_impl,
    )
}

async fn a_spann_search_reads_the_log_as_its_read_level_asks_impl() {
    use chroma_types::plan::ReadLevel;
    const BOUND: usize = 30;
    let root = tempfile::tempdir().unwrap();
    let executor = crate::executor::config::LocalExecutorConfig {
        spann: true,
        bounded_wal_limit: BOUND as u32,
        ..Default::default()
    };
    let mut frontend = frontend_with_local_executor(root.path(), executor, &Registry::new()).await;
    let mut numbers = Numbers(0x5eed_1234_abcd_ef01);
    let collection_id = collection_to_search(&mut frontend, &mut numbers, RECORDS, false).await;
    let payloads = searches(&mut numbers);
    let mut flushed = Vec::new();
    for (_, payload) in &payloads {
        flushed.push(
            search_at(
                &mut frontend,
                collection_id,
                payload.clone(),
                ReadLevel::IndexAndWal,
            )
            .await
            .unwrap(),
        );
    }
    add_to_the_log(
        &mut frontend,
        &mut numbers,
        collection_id,
        RECORDS..RECORDS + BOUND,
    )
    .await;
    let mut within_the_bound = Vec::new();
    for (_, payload) in &payloads {
        within_the_bound.push(
            search_at(
                &mut frontend,
                collection_id,
                payload.clone(),
                ReadLevel::IndexAndWal,
            )
            .await
            .unwrap(),
        );
    }
    add_to_the_log(
        &mut frontend,
        &mut numbers,
        collection_id,
        RECORDS + BOUND..RECORDS + 2 * BOUND,
    )
    .await;
    let mut wrong = Vec::new();
    let mut sees_the_log = false;
    for (((name, payload), flushed), within_the_bound) in
        payloads.into_iter().zip(flushed).zip(within_the_bound)
    {
        match search_at(
            &mut frontend,
            collection_id,
            payload.clone(),
            ReadLevel::IndexOnly,
        )
        .await
        {
            Ok(answer) => wrong.extend(differences(
                &format!("{name}, IndexOnly"),
                &flushed,
                &answer,
            )),
            Err(err) => wrong.push(format!("{name}, IndexOnly: {err}")),
        }
        match search_at(
            &mut frontend,
            collection_id,
            payload.clone(),
            ReadLevel::IndexAndBoundedWal,
        )
        .await
        {
            Ok(answer) => wrong.extend(differences(
                &format!("{name}, IndexAndBoundedWal"),
                &within_the_bound,
                &answer,
            )),
            Err(err) => wrong.push(format!("{name}, IndexAndBoundedWal: {err}")),
        }
        let whole = search_at(
            &mut frontend,
            collection_id,
            payload,
            ReadLevel::IndexAndWal,
        )
        .await
        .unwrap();
        sees_the_log |= !differences("", &flushed, &whole).is_empty();
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
    assert!(sees_the_log, "no search at IndexAndWal saw the log");
}

// Below IndexAndWal a sparse leaf asks SQLite for more rows than its limit, as those of the log that the read does not see are left
// out, and for no more than one for each record after the flush; at IndexAndWal, for its limit.
#[test]
fn the_extra_rows_of_a_sparse_leaf_stop_at_the_records_after_the_flush() {
    on_a_large_stack(
        TestRuntime::FourWorkers,
        the_extra_rows_of_a_sparse_leaf_stop_at_the_records_after_the_flush_impl,
    )
}

async fn the_extra_rows_of_a_sparse_leaf_stop_at_the_records_after_the_flush_impl() {
    use chroma_types::plan::ReadLevel;
    const AFTER_THE_FLUSH: usize = 60;
    const LIMIT: u32 = 5;
    let root = tempfile::tempdir().unwrap();
    let mut frontend = frontend_with_spann(root.path(), true).await;
    let mut numbers = Numbers(0x5eed_1234_abcd_ef01);
    let collection_id = collection_to_search(&mut frontend, &mut numbers, RECORDS, false).await;
    // Every record has some of the 40 dimensions of the query, so that SQLite has more rows than any limit.
    let query = SparseVector::from_pairs((0..40).map(|index| (index, 1.0)));
    let payload = SearchPayload {
        rank: Rank {
            expr: Some(knn(
                QueryVector::Sparse(query),
                Key::MetadataField(SPARSE_KEY.to_string()),
                LIMIT,
                false,
            )),
        },
        // A page larger than the limit of the leaf: the leaf alone cuts the answer to its limit.
        limit: Limit {
            offset: 0,
            limit: Some(4 * LIMIT),
        },
        select: select(&[Key::Score]),
        ..Default::default()
    };
    let flushed = search_at(
        &mut frontend,
        collection_id,
        payload.clone(),
        ReadLevel::IndexAndWal,
    )
    .await
    .unwrap();
    add_to_the_log(
        &mut frontend,
        &mut numbers,
        collection_id,
        RECORDS..RECORDS + AFTER_THE_FLUSH,
    )
    .await;
    let rows = |frontend: &ServiceBasedFrontend| {
        local_executor(frontend)
            .search_sparse_rows
            .load(Ordering::SeqCst)
    };
    for (level, expected) in [
        (ReadLevel::IndexAndWal, LIMIT as usize),
        (ReadLevel::IndexOnly, LIMIT as usize + AFTER_THE_FLUSH),
        (
            ReadLevel::IndexAndBoundedWal,
            LIMIT as usize + AFTER_THE_FLUSH,
        ),
    ] {
        let answer = search_at(&mut frontend, collection_id, payload.clone(), level)
            .await
            .unwrap();
        assert_eq!(answer.ids[0].len(), LIMIT as usize, "{level:?}");
        assert_eq!(rows(&frontend), expected, "{level:?}");
        if level == ReadLevel::IndexOnly {
            assert_eq!(answer.ids, flushed.ids, "the answer of before the log");
        }
    }
}

// At IndexOnly a search answers what the last flush holds: the old version of a record updated after it, and a record deleted after
// it. One difference from distributed Chroma, whose metadata stops at its last compaction: a filter reads the current data of
// the records in SQLite, so it judges an updated record by its new metadata, and leaves a deleted record out.
#[test]
fn a_spann_search_at_index_only_answers_what_the_last_flush_holds() {
    on_a_large_stack(
        TestRuntime::FourWorkers,
        a_spann_search_at_index_only_answers_what_the_last_flush_holds_impl,
    )
}

async fn a_spann_search_at_index_only_answers_what_the_last_flush_holds_impl() {
    use chroma_types::plan::ReadLevel;
    const NEW_GROUP: i64 = 7;
    let root = tempfile::tempdir().unwrap();
    let mut frontend = frontend_with_spann(root.path(), true).await;
    let mut numbers = Numbers(0x5eed_1234_abcd_ef01);
    let collection_id = collection_to_search(&mut frontend, &mut numbers, RECORDS, false).await;
    let no_rank = |filter: Filter| SearchPayload {
        filter,
        limit: Limit {
            offset: 0,
            limit: Some(RECORDS as u32),
        },
        select: select(&[Key::Document, Key::Embedding, Key::Metadata]),
        ..Default::default()
    };
    let by_id = |id: &str| {
        no_rank(Filter {
            query_ids: Some(vec![id.to_string()]),
            where_clause: None,
        })
    };
    let by_group = |group: i64| {
        no_rank(Filter {
            query_ids: None,
            where_clause: Some(group_is(group)),
        })
    };
    let nearest = |vector: Vec<f32>| SearchPayload {
        rank: Rank {
            expr: Some(knn(QueryVector::Dense(vector), Key::Embedding, 5, false)),
        },
        limit: Limit {
            offset: 0,
            limit: Some(5),
        },
        select: select(&[Key::Score]),
        ..Default::default()
    };
    let deleted_vector = search_at(
        &mut frontend,
        collection_id,
        by_id("r20"),
        ReadLevel::IndexAndWal,
    )
    .await
    .unwrap()
    .embeddings[0]
        .as_ref()
        .unwrap()[0]
        .clone()
        .unwrap();
    let mut update = update_metadata_of(10, &mut numbers);
    update.insert("group".to_string(), UpdateMetadataValue::Int(NEW_GROUP));
    frontend
        .upsert(
            UpsertCollectionRecordsRequest::try_new(
                TENANT.to_string(),
                DATABASE.to_string(),
                collection_id,
                vec!["r10".to_string()],
                vec![numbers.dense()],
                Some(vec![Some("document r10 changed".to_string())]),
                None,
                Some(vec![Some(update)]),
            )
            .unwrap(),
        )
        .await
        .unwrap();
    frontend
        .delete(
            DeleteCollectionRecordsRequest::try_new(
                TENANT.to_string(),
                DATABASE.to_string(),
                collection_id,
                Some(vec!["r20".to_string()]),
                None,
                None,
            )
            .unwrap(),
            String::new(),
        )
        .await
        .unwrap();
    let document = |answer: &SearchResponse| answer.documents[0].as_ref().unwrap()[0].clone();
    // The updated record: its old version at IndexOnly, its new one at IndexAndWal.
    let flushed = search_at(
        &mut frontend,
        collection_id,
        by_id("r10"),
        ReadLevel::IndexOnly,
    )
    .await
    .unwrap();
    assert_eq!(document(&flushed).as_deref(), Some("document r10"));
    let current = search_at(
        &mut frontend,
        collection_id,
        by_id("r10"),
        ReadLevel::IndexAndWal,
    )
    .await
    .unwrap();
    assert_eq!(document(&current).as_deref(), Some("document r10 changed"));
    // The filter reads the current metadata, and the record answers with the metadata of the flush.
    let moved = search_at(
        &mut frontend,
        collection_id,
        by_group(NEW_GROUP),
        ReadLevel::IndexOnly,
    )
    .await
    .unwrap();
    assert_eq!(moved.ids[0], ["r10"]);
    assert_eq!(
        moved.metadatas[0].as_ref().unwrap()[0]
            .as_ref()
            .unwrap()
            .get("group"),
        Some(&MetadataValue::Int(0))
    );
    let old_group = search_at(
        &mut frontend,
        collection_id,
        by_group(0),
        ReadLevel::IndexOnly,
    )
    .await
    .unwrap();
    assert!(!old_group.ids[0].iter().any(|id| id == "r10"));
    // The deleted record: found without a filter at IndexOnly, not at IndexAndWal, not through a filter.
    let found = search_at(
        &mut frontend,
        collection_id,
        nearest(deleted_vector.clone()),
        ReadLevel::IndexOnly,
    )
    .await
    .unwrap();
    assert_eq!(found.ids[0][0], "r20");
    let gone = search_at(
        &mut frontend,
        collection_id,
        nearest(deleted_vector),
        ReadLevel::IndexAndWal,
    )
    .await
    .unwrap();
    assert!(!gone.ids[0].iter().any(|id| id == "r20"));
    let filtered = search_at(
        &mut frontend,
        collection_id,
        by_id("r20"),
        ReadLevel::IndexOnly,
    )
    .await
    .unwrap();
    assert!(filtered.ids[0].is_empty());
}

// Before the first flush, at IndexOnly, a search answers no records and no error.
#[test]
fn a_spann_search_at_index_only_before_the_first_flush_answers_no_records() {
    on_a_large_stack(
        TestRuntime::FourWorkers,
        a_spann_search_at_index_only_before_the_first_flush_answers_no_records_impl,
    )
}

async fn a_spann_search_at_index_only_before_the_first_flush_answers_no_records_impl() {
    use chroma_types::plan::ReadLevel;
    let root = tempfile::tempdir().unwrap();
    let mut frontend = frontend_with_spann(root.path(), true).await;
    let mut numbers = Numbers(0x5eed_1234_abcd_ef01);
    let collection_id =
        super::spann_tail_tests::empty_spann_collection(&mut frontend, "no-flush").await;
    frontend
        .add(
            AddCollectionRecordsRequest::try_new(
                TENANT.to_string(),
                DATABASE.to_string(),
                collection_id,
                (0..20).map(|i| format!("r{i}")).collect(),
                (0..20).map(|_| numbers.dense()).collect(),
                None,
                None,
                None,
            )
            .unwrap(),
        )
        .await
        .unwrap();
    let dense = SearchPayload {
        rank: Rank {
            expr: Some(knn(
                QueryVector::Dense(numbers.dense()),
                Key::Embedding,
                5,
                false,
            )),
        },
        limit: Limit {
            offset: 0,
            limit: Some(5),
        },
        select: select(&[Key::Score]),
        ..Default::default()
    };
    let no_rank = SearchPayload {
        limit: Limit {
            offset: 0,
            limit: Some(5),
        },
        select: select(&[Key::Document]),
        ..Default::default()
    };
    for payload in [dense, no_rank] {
        let flushed = search_at(
            &mut frontend,
            collection_id,
            payload.clone(),
            ReadLevel::IndexOnly,
        )
        .await
        .unwrap();
        assert!(flushed.ids[0].is_empty(), "{:?}", flushed.ids);
        let whole = search_at(
            &mut frontend,
            collection_id,
            payload,
            ReadLevel::IndexAndWal,
        )
        .await
        .unwrap();
        assert_eq!(whole.ids[0].len(), 5);
    }
}
