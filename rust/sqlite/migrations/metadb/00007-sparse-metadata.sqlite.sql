-- Authoritative sparse metadata, including empty vectors and optional tokens.
-- The sparse vectors of the local collections, which the local Search reads.
CREATE TABLE embedding_metadata_sparse (
    id INTEGER NOT NULL REFERENCES embeddings(id),
    key TEXT NOT NULL,
    value TEXT NOT NULL,
    PRIMARY KEY (id, key)
);
