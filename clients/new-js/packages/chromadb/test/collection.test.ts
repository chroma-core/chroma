import { beforeEach, describe, expect, jest, test } from "@jest/globals";
import { ChromaClient } from "../src";
import { ChromaNotFoundError } from "../src/errors";
import { DefaultEmbeddingFunction } from "@chroma-core/default-embed";

describe("collections", () => {
  // connects to the unauthenticated chroma instance started in
  // the global jest setup file.
  const client = new ChromaClient({
    path: process.env.DEFAULT_CHROMA_INSTANCE_URL,
  });

  beforeEach(async () => {
    await client.reset();
  });

  test("it should modify collection", async () => {
    const collection = await client.createCollection({ name: "test" });
    expect(collection.name).toBe("test");
    expect(collection.metadata).toBeUndefined();

    await collection.modify({ name: "test2" });
    expect(collection.name).toBe("test2");
    expect(collection.metadata).toBeUndefined();

    const collection2 = await client.getCollection({
      name: "test2",
      embeddingFunction: new DefaultEmbeddingFunction(),
    });
    expect(collection2.name).toBe("test2");
    expect(collection2.metadata).toBeUndefined();

    // test changing name and metadata independently
    // and verify there are no side effects
    const original_name = "test3";
    const new_name = "test4";
    const original_metadata = { test: "test" };
    const new_metadata = { test: "test2" };

    const collection3 = await client.createCollection({
      name: original_name,
      metadata: original_metadata,
    });
    expect(collection3.name).toBe(original_name);
    expect(collection3.metadata).toEqual(original_metadata);

    await collection3.modify({ name: new_name });
    expect(collection3.name).toBe(new_name);
    expect(collection3.metadata).toEqual(original_metadata);

    const collection4 = await client.getCollection({
      name: new_name,
      embeddingFunction: new DefaultEmbeddingFunction(),
    });
    expect(collection4.name).toBe(new_name);
    expect(collection4.metadata).toEqual(original_metadata);

    collection3.metadata = new_metadata;
    await collection3.modify({ metadata: new_metadata });
    expect(collection3.name).toBe(new_name);
    expect(collection3.metadata).toEqual(new_metadata);

    const collection5 = await client.getCollection({
      name: new_name,
      embeddingFunction: new DefaultEmbeddingFunction(),
    });
    expect(collection5.name).toBe(new_name);
    expect(collection5.metadata).toEqual(new_metadata);
  });

  test("keeps collection fields unchanged when a modification is rejected", async () => {
    const currentEmbeddingFunction = new DefaultEmbeddingFunction();
    const collection = await client.createCollection({
      name: "original",
      metadata: { stage: "original" },
      configuration: { hnsw: { ef_search: 10 } },
      embeddingFunction: currentEmbeddingFunction,
    });
    const occupied = await client.createCollection({ name: "occupied" });
    const metadata = { stage: "updated" };
    const hnsw = { ef_search: 20 };
    const replacementEmbeddingFunction = new DefaultEmbeddingFunction();

    await expect(
      collection.modify({
        name: occupied.name,
        metadata,
        configuration: {
          hnsw,
          embeddingFunction: replacementEmbeddingFunction,
        },
      }),
    ).rejects.toThrow(/unique|already exists/i);

    expect(collection.name).toBe("original");
    expect(collection.metadata).toEqual({ stage: "original" });
    expect(collection.configuration.hnsw?.ef_search).toBe(10);
    expect(collection.embeddingFunction).toBe(currentEmbeddingFunction);

    await collection.modify({
      name: "renamed",
      metadata,
      configuration: { hnsw, embeddingFunction: replacementEmbeddingFunction },
    });
    expect(collection.name).toBe("renamed");
    expect(collection.metadata).toEqual(metadata);
    expect(collection.configuration.hnsw?.ef_search).toBe(20);
    expect(collection.embeddingFunction).toBe(replacementEmbeddingFunction);

    const reloaded = await client.getCollection({ name: "renamed" });
    expect(reloaded.id).toBe(collection.id);
    expect(reloaded.metadata).toEqual(metadata);
    expect(reloaded.configuration.hnsw?.ef_search).toBe(20);
  });

  test("runs a queued modification after the first one is rejected", async () => {
    const collection = await client.createCollection({ name: "original" });
    await client.createCollection({ name: "occupied" });
    let receiveFirstResponse!: () => void;
    const firstResponseReceived = new Promise<void>((resolve) => {
      receiveFirstResponse = resolve;
    });
    let releaseFirstResponse!: () => void;
    const firstResponseReleased = new Promise<void>((resolve) => {
      releaseFirstResponse = resolve;
    });
    const fetch = globalThis.fetch;
    const fetchSpy = jest
      .spyOn(globalThis, "fetch")
      .mockImplementationOnce(async (...args) => {
        const response = await fetch(...args);
        receiveFirstResponse();
        await firstResponseReleased;
        return response;
      });

    const first = collection.modify({ name: "occupied" });
    const rejected = expect(first).rejects.toThrow(/unique|already exists/i);
    const pending = [first];
    try {
      await Promise.race([firstResponseReceived, first]);
      const update = { name: "second" };
      pending.push(collection.modify(update));
      update.name = "unused";
      await new Promise<void>((resolve) => setImmediate(resolve));
      expect(fetchSpy).toHaveBeenCalledTimes(1);
      releaseFirstResponse();
      await Promise.all([rejected, pending[1]]);
    } finally {
      releaseFirstResponse();
      await Promise.allSettled([...pending, rejected]);
      fetchSpy.mockRestore();
    }

    expect(collection.name).toBe("second");
    const reloaded = await client.getCollection({ name: "second" });
    expect(reloaded.id).toBe(collection.id);
  });

  test("it should store metadata", async () => {
    const collection = await client.createCollection({
      name: "test",
      metadata: { test: "test" },
    });
    expect(collection.metadata).toEqual({ test: "test" });

    // get the collection
    const collection2 = await client.getCollection({
      name: "test",
      embeddingFunction: new DefaultEmbeddingFunction(),
    });
    expect(collection2.metadata).toEqual({ test: "test" });

    // get or create the collection
    const collection3 = await client.getOrCreateCollection({ name: "test" });
    expect(collection3.metadata).toEqual({ test: "test" });

    // modify
    await collection3.modify({ metadata: { test: "test2" } });
    expect(collection3.metadata).toEqual({ test: "test2" });

    // get it again
    const collection4 = await client.getCollection({
      name: "test",
      embeddingFunction: new DefaultEmbeddingFunction(),
    });
    expect(collection4.metadata).toEqual({ test: "test2" });
  });

  test("it should get collection by id", async () => {
    const collection = await client.createCollection({
      name: "test",
      metadata: { key: "value" },
    });
    expect(collection.id).toBeDefined();

    const retrieved = await client.getCollectionById(collection.id);
    expect(retrieved.name).toBe("test");
    expect(retrieved.id).toBe(collection.id);
    expect(retrieved.metadata).toEqual({ key: "value" });
  });

  test("it should throw when getting collection by non-existent id", async () => {
    await expect(
      client.getCollectionById("00000000-0000-0000-0000-000000000000"),
    ).rejects.toThrow(ChromaNotFoundError);
  });

  // Skip: forking is only supported on Chroma Cloud, not local Chroma
  test.skip("it should fork collection", async () => {
    const collection = await client.createCollection({
      name: "original",
      embeddingFunction: new DefaultEmbeddingFunction(),
    });

    // Add some data to the original collection
    await collection.add({
      ids: ["id1", "id2"],
      documents: ["document 1", "document 2"],
    });

    // Fork the collection
    const forkedCollection = await collection.fork({ name: "forked" });
    expect(forkedCollection.name).toBe("forked");

    // Verify the forked collection has the same data
    const count = await forkedCollection.count();
    expect(count).toBe(2);

    // Verify both collections exist
    const collections = await client.listCollections();
    const names = collections.map((c) => c.name);
    expect(names).toContain("original");
    expect(names).toContain("forked");
  });

  // Skip: forking is only supported on Chroma Cloud, not local Chroma
  test.skip("it should get fork count", async () => {
    const collection = await client.createCollection({
      name: "original",
      embeddingFunction: new DefaultEmbeddingFunction(),
    });

    // Initially, fork count should be 0
    const initialForkCount = await collection.forkCount();
    expect(initialForkCount).toBe(0);

    // Fork the collection
    await collection.fork({ name: "fork1" });

    // Fork count should now be 1
    const forkCount1 = await collection.forkCount();
    expect(forkCount1).toBe(1);

    // Fork again
    await collection.fork({ name: "fork2" });

    // Fork count should now be 2
    const forkCount2 = await collection.forkCount();
    expect(forkCount2).toBe(2);
  });
});
