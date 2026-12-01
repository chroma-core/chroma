import { expect, jest, test } from "@jest/globals";
import { CollectionImpl } from "../src/collection";

test("collection modify applies changes only after the server accepts them", async () => {
  const error = new Error("Collection name already exists");
  const put = jest
    .fn<() => Promise<{ data: null }>>()
    .mockRejectedValueOnce(error)
    .mockResolvedValueOnce({ data: null });
  const collection = new CollectionImpl({
    chromaClient: {} as any,
    apiClient: { put } as any,
    id: "00000000-0000-0000-0000-000000000001",
    tenant: "tenant",
    database: "database",
    name: "original",
    metadata: { status: "original" },
    configuration: { hnsw: { ef_search: 20 } },
    embeddingFunction: { generate: async () => [] },
  });
  const update = {
    name: "updated",
    metadata: { status: "updated" },
    configuration: { hnsw: { ef_search: 50 } },
  };

  await expect(collection.modify(update)).rejects.toBe(error);
  expect(collection.name).toBe("original");
  expect(collection.metadata).toEqual({ status: "original" });
  expect(collection.configuration.hnsw?.ef_search).toBe(20);

  await collection.modify(update);
  expect(put).toHaveBeenCalledTimes(2);
  expect(collection.name).toBe("updated");
  expect(collection.metadata).toEqual({ status: "updated" });
  expect(collection.configuration.hnsw?.ef_search).toBe(50);
});
