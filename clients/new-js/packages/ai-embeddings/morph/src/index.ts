import {
  ChromaValueError,
  EmbeddingFunction,
  EmbeddingFunctionSpace,
  registerEmbeddingFunction,
} from "chromadb";
import { validateConfigSchema } from "@chroma-core/ai-embeddings-common";
import OpenAI from "openai";

const NAME = "morph";

export interface MorphConfig {
  api_key_env_var: string;
  model_name: string;
  api_base?: string;
  encoding_format?: "float" | "base64";
}

export interface MorphArgs {
  apiKey?: string;
  modelName?: string;
  apiBase?: string;
  encodingFormat?: "float" | "base64";
  apiKeyEnvVar?: string;
  /** @deprecated Use `apiKey` instead. */
  api_key?: string;
  /** @deprecated Use `modelName` instead. */
  model_name?: string;
  /** @deprecated Use `apiBase` instead. */
  api_base?: string;
  /** @deprecated Use `encodingFormat` instead. */
  encoding_format?: "float" | "base64";
  /** @deprecated Use `apiKeyEnvVar` instead. */
  api_key_env_var?: string;
}

export type MorphEmbeddingFunctionConfig = MorphArgs;

export class MorphEmbeddingFunction implements EmbeddingFunction {
  public readonly name = NAME;
  private readonly apiKeyEnvVar: string;
  private readonly modelName: string;
  private readonly encodingFormat: "float" | "base64";
  private readonly apiBase: string;
  private client: OpenAI;

  constructor(args: MorphArgs = {}) {
    const modelName = args.modelName ?? args.model_name ?? "morph-embedding-v2";
    const apiBase =
      args.apiBase ?? args.api_base ?? "https://api.morphllm.com/v1";
    const encodingFormat =
      args.encodingFormat ?? args.encoding_format ?? "float";
    const apiKeyEnvVar =
      args.apiKeyEnvVar ?? args.api_key_env_var ?? "MORPH_API_KEY";

    // Get API key from args or environment
    const apiKey = (args.apiKey ?? args.api_key) || process.env[apiKeyEnvVar];
    if (!apiKey) {
      throw new Error(
        `API key not found. Please set ${apiKeyEnvVar} environment variable or provide apiKey in constructor args.`,
      );
    }

    this.modelName = modelName;
    this.encodingFormat = encodingFormat;
    this.apiKeyEnvVar = apiKeyEnvVar;
    this.apiBase = apiBase;

    this.client = new OpenAI({
      apiKey,
      baseURL: apiBase,
    });
  }

  public async generate(texts: string[]): Promise<number[][]> {
    const response = await this.client.embeddings.create({
      model: this.modelName,
      input: texts,
      encoding_format: this.encodingFormat,
    });

    return response.data.map((item) => item.embedding);
  }

  public defaultSpace(): EmbeddingFunctionSpace {
    return "cosine";
  }

  public supportedSpaces(): EmbeddingFunctionSpace[] {
    return ["cosine", "l2", "ip"];
  }

  public static buildFromConfig(config: MorphConfig): MorphEmbeddingFunction {
    return new MorphEmbeddingFunction({
      modelName: config.model_name,
      apiKeyEnvVar: config.api_key_env_var,
      apiBase: config.api_base,
      encodingFormat: config.encoding_format,
    });
  }

  public getConfig(): MorphConfig {
    return {
      api_key_env_var: this.apiKeyEnvVar,
      model_name: this.modelName,
      api_base: this.apiBase,
      encoding_format: this.encodingFormat,
    };
  }

  public validateConfigUpdate(newConfig: Record<string, any>): void {
    if (this.getConfig().model_name !== newConfig.model_name) {
      throw new ChromaValueError("Model name cannot be updated");
    }
  }

  public static validateConfig(config: MorphConfig): void {
    validateConfigSchema(config, NAME);
  }
}

registerEmbeddingFunction(NAME, MorphEmbeddingFunction);
