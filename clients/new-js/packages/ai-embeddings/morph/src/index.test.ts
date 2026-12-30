import { beforeEach, describe, expect, it, jest } from "@jest/globals";
import { MorphEmbeddingFunction } from "./index";

describe("MorphEmbeddingFunction", () => {
  beforeEach(() => {
    jest.resetAllMocks();
  });

  const MODEL = "morph-embedding-v2";

  const defaultParametersTest = "should initialize with default parameters";
  if (!process.env.MORPH_API_KEY) {
    it.skip(defaultParametersTest, () => {});
  } else {
    it(defaultParametersTest, () => {
      const embedder = new MorphEmbeddingFunction();
      expect(embedder.name).toBe("morph");

      const config = embedder.getConfig();
      expect(config.model_name).toBe(MODEL);
      expect(config.api_key_env_var).toBe("MORPH_API_KEY");
      expect(config.api_base).toBe("https://api.morphllm.com/v1");
      expect(config.encoding_format).toBe("float");
    });
  }

  const customParametersTest = "should initialize with custom parameters";
  if (!process.env.MORPH_API_KEY) {
    it.skip(customParametersTest, () => {});
  } else {
    it(customParametersTest, () => {
      const embedder = new MorphEmbeddingFunction({
        model_name: "custom-model",
        api_base: "https://custom-api.com/v1",
        encoding_format: "base64",
        api_key_env_var: "MORPH_API_KEY",
      });

      const config = embedder.getConfig();
      expect(config.model_name).toBe("custom-model");
      expect(config.api_base).toBe("https://custom-api.com/v1");
      expect(config.encoding_format).toBe("base64");
      expect(config.api_key_env_var).toBe("MORPH_API_KEY");
    });
  }

  it("should initialize with custom error for a API key", () => {
    const originalEnv = process.env.MORPH_API_KEY;
    delete process.env.MORPH_API_KEY;

    try {
      expect(() => {
        new MorphEmbeddingFunction();
      }).toThrow("API key not found");
    } finally {
      if (originalEnv) {
        process.env.MORPH_API_KEY = originalEnv;
      }
    }
  });

  it("should use custom API key environment variable", () => {
    process.env.CUSTOM_MORPH_API_KEY = "test-api-key";

    try {
      const embedder = new MorphEmbeddingFunction({
        api_key_env_var: "CUSTOM_MORPH_API_KEY",
      });

      expect(embedder.getConfig().api_key_env_var).toBe("CUSTOM_MORPH_API_KEY");
    } finally {
      delete process.env.CUSTOM_MORPH_API_KEY;
    }
  });

  const buildFromConfigTest = "should build from config";
  if (!process.env.MORPH_API_KEY) {
    it.skip(buildFromConfigTest, () => {});
  } else {
    it(buildFromConfigTest, () => {
      const config = {
        api_key_env_var: "MORPH_API_KEY",
        model_name: "config-model",
        api_base: "https://config-api.com/v1",
        encoding_format: "float" as const,
      };

      const embedder = MorphEmbeddingFunction.buildFromConfig(config);

      expect(embedder.getConfig()).toEqual(config);
    });
  }

  it("should initialize with camelCase args", () => {
    const embedder = new MorphEmbeddingFunction({
      apiKey: "test-api-key",
      modelName: "custom-model",
      apiBase: "https://custom-api.com/v1",
      encodingFormat: "base64",
      apiKeyEnvVar: "CUSTOM_MORPH_API_KEY",
    });

    expect(embedder.name).toBe("morph");
    expect(embedder.getConfig()).toEqual({
      model_name: "custom-model",
      api_base: "https://custom-api.com/v1",
      encoding_format: "base64",
      api_key_env_var: "CUSTOM_MORPH_API_KEY",
    });
  });

  it("should initialize with legacy snake_case args for backwards compatibility", () => {
    const embedder = new MorphEmbeddingFunction({
      api_key: "test-api-key",
      model_name: "legacy-model",
      api_base: "https://legacy-api.com/v1",
      encoding_format: "base64",
      api_key_env_var: "LEGACY_MORPH_API_KEY",
    });

    expect(embedder.getConfig()).toEqual({
      model_name: "legacy-model",
      api_base: "https://legacy-api.com/v1",
      encoding_format: "base64",
      api_key_env_var: "LEGACY_MORPH_API_KEY",
    });
  });

  it("should prefer camelCase args when both camelCase and snake_case are provided", () => {
    const embedder = new MorphEmbeddingFunction({
      apiKey: "camel-key",
      api_key: "snake-key",
      modelName: "camel-model",
      model_name: "snake-model",
      apiBase: "https://camel-api.com/v1",
      api_base: "https://snake-api.com/v1",
      encodingFormat: "base64",
      encoding_format: "float",
      apiKeyEnvVar: "CAMEL_KEY_ENV",
      api_key_env_var: "SNAKE_KEY_ENV",
    });

    expect(embedder.getConfig()).toEqual({
      model_name: "camel-model",
      api_base: "https://camel-api.com/v1",
      encoding_format: "base64",
      api_key_env_var: "CAMEL_KEY_ENV",
    });
  });

  it("should round-trip through getConfig and buildFromConfig", () => {
    process.env.ROUNDTRIP_MORPH_API_KEY = "test-api-key";
    try {
      const original = new MorphEmbeddingFunction({
        modelName: "roundtrip-model",
        apiBase: "https://roundtrip-api.com/v1",
        encodingFormat: "base64",
        apiKeyEnvVar: "ROUNDTRIP_MORPH_API_KEY",
      });

      const rebuilt = MorphEmbeddingFunction.buildFromConfig(
        original.getConfig(),
      );
      expect(rebuilt.getConfig()).toEqual(original.getConfig());
    } finally {
      delete process.env.ROUNDTRIP_MORPH_API_KEY;
    }
  });

  const generateEmbeddingsTest = "should generate embeddings";
  if (!process.env.MORPH_API_KEY) {
    it.skip(generateEmbeddingsTest, () => {});
  } else {
    it(generateEmbeddingsTest, async () => {
      const embedder = new MorphEmbeddingFunction();
      const texts = ["Hello world", "Test text"];
      const embeddings = await embedder.generate(texts);

      expect(embeddings.length).toBe(texts.length);

      embeddings.forEach((embedding) => {
        expect(embedding.length).toBeGreaterThan(0);
      });

      expect(embeddings[0]).not.toEqual(embeddings[1]);
    });
  }
});
