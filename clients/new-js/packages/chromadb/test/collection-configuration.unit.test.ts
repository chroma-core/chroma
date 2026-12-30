import { describe, expect, test } from "@jest/globals";
import { processCreateCollectionConfig } from "../src/collection-configuration";
import {
  EmbeddingFunction,
  EmbeddingFunctionSpace,
} from "../src/embedding-function";

class MockEmbeddingFunction implements EmbeddingFunction {
  public readonly name = "mock-ef";
  public readonly apiKey = "secret-api-key";

  async generate(texts: string[]): Promise<number[][]> {
    return texts.map(() => [0.1, 0.2]);
  }

  defaultSpace(): EmbeddingFunctionSpace {
    return "cosine";
  }

  supportedSpaces(): EmbeddingFunctionSpace[] {
    return ["cosine", "l2", "ip"];
  }

  getConfig(): Record<string, unknown> {
    return { model_name: "mock-model" };
  }

  static buildFromConfig(): MockEmbeddingFunction {
    return new MockEmbeddingFunction();
  }
}

const createMockEmbeddingFunction = (): MockEmbeddingFunction =>
  new MockEmbeddingFunction();

describe("processCreateCollectionConfig", () => {
  test("strips raw embeddingFunction instance from returned configuration", async () => {
    const mockEf = createMockEmbeddingFunction();
    const configuration = { embeddingFunction: mockEf };

    const result = await processCreateCollectionConfig({ configuration });

    expect("embeddingFunction" in result).toBe(false);
    expect((result as Record<string, unknown>).embedding_function).toEqual({
      name: "mock-ef",
      type: "known",
      config: { model_name: "mock-model" },
    });
    expect(result.hnsw).toEqual({ space: "cosine" });
  });

  test("does not mutate caller configuration when adding default hnsw space", async () => {
    const mockEf = createMockEmbeddingFunction();
    const configuration = { embeddingFunction: mockEf };

    const result = await processCreateCollectionConfig({ configuration });

    expect("hnsw" in configuration).toBe(false);
    expect(result.hnsw).toEqual({ space: "cosine" });
  });

  test("does not mutate caller hnsw object when populating default space", async () => {
    const mockEf = createMockEmbeddingFunction();
    const hnsw = { ef_construction: 200 };
    const configuration = { embeddingFunction: mockEf, hnsw };

    const result = await processCreateCollectionConfig({ configuration });

    expect(hnsw).toEqual({ ef_construction: 200 });
    expect("space" in hnsw).toBe(false);
    expect(result.hnsw).toEqual({ ef_construction: 200, space: "cosine" });
  });

  test("does not mutate caller spann object when populating default space", async () => {
    const mockEf = createMockEmbeddingFunction();
    const spann = { search_nprobe: 10 };
    const configuration = { embeddingFunction: mockEf, spann };

    const result = await processCreateCollectionConfig({ configuration });

    expect(spann).toEqual({ search_nprobe: 10 });
    expect("space" in spann).toBe(false);
    expect(result.spann).toEqual({ search_nprobe: 10, space: "cosine" });
  });

  test("populates default hnsw space when configuration is undefined", async () => {
    const mockEf = createMockEmbeddingFunction();

    const result = await processCreateCollectionConfig({
      embeddingFunction: mockEf,
    });

    expect("embeddingFunction" in result).toBe(false);
    expect(result.hnsw).toEqual({ space: "cosine" });
  });
});
