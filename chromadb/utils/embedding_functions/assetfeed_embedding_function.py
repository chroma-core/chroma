from chromadb.api.types import EmbeddingFunction, Space, Embeddings, Documents
from chromadb.utils.embedding_functions.schemas import validate_config_schema
from typing import List, Dict, Any, Optional
import os
import numpy as np
import warnings

# The API accepts at most 64 inputs per request.
_MAX_BATCH_SIZE = 64
_API_URL = "https://api.assetfeed.com/api/v1/models/embeddings"
_SUPPORTED_DIMENSIONS = (1024, 512, 256)


class AssetFeedEmbeddingFunction(EmbeddingFunction[Documents]):
    """
    This class is used to generate embeddings for a list of texts using the AssetFeed embeddings API.
    It requires an API key. The default model is "assetfeed/assetfeed-embed-v1".
    """

    def __init__(
        self,
        api_key: Optional[str] = None,
        model_name: str = "assetfeed/assetfeed-embed-v1",
        api_key_env_var: str = "ASSETFEED_API_KEY",
        dimensions: Optional[int] = None,
    ):
        """
        Initialize the AssetFeedEmbeddingFunction.

        Args:
            api_key (str, optional): API key for the AssetFeed API. If not provided, will look for it in the environment variable.
            model_name (str, optional): The name of the model to use for text embeddings.
                Defaults to "assetfeed/assetfeed-embed-v1".
            api_key_env_var (str, optional): Environment variable name that contains your API key for the AssetFeed API.
                Defaults to "ASSETFEED_API_KEY".
            dimensions (int, optional): Output dimensions. Supported values are 1024, 512 and 256.
                If not set, the API returns 1024 dimensions.
        """
        try:
            import httpx
        except ImportError:
            raise ValueError(
                "The httpx python package is not installed. Please install it with `pip install httpx`"
            )

        if api_key is not None:
            warnings.warn(
                "Direct api_key configuration will not be persisted. "
                "Please use environment variables via api_key_env_var for persistent storage.",
                DeprecationWarning,
            )

        if dimensions is not None and dimensions not in _SUPPORTED_DIMENSIONS:
            raise ValueError(
                f"dimensions must be one of {list(_SUPPORTED_DIMENSIONS)}, got {dimensions}."
            )

        if os.getenv("ASSETFEED_API_KEY") is not None:
            self.api_key_env_var = "ASSETFEED_API_KEY"
        else:
            self.api_key_env_var = api_key_env_var

        self.api_key = api_key or os.getenv(self.api_key_env_var)
        if not self.api_key:
            raise ValueError(
                f"The {self.api_key_env_var} environment variable is not set."
            )

        self.model_name = model_name
        self.dimensions = dimensions

        self._session = httpx.Client()
        self._session.headers.update(
            {
                "Authorization": f"Bearer {self.api_key}",
                "User-Agent": "chromadb-assetfeed-embedding-function",
            }
        )

    def _embed(self, input: Documents, input_type: str) -> Embeddings:
        embeddings: Embeddings = []
        for start in range(0, len(input), _MAX_BATCH_SIZE):
            payload: Dict[str, Any] = {
                "model": self.model_name,
                "input": list(input[start : start + _MAX_BATCH_SIZE]),
                "input_type": input_type,
            }
            if self.dimensions is not None:
                payload["dimensions"] = self.dimensions

            response = self._session.post(_API_URL, json=payload, timeout=60)
            if response.status_code == 401:
                raise RuntimeError("AssetFeed rejected the API key (401).")
            if response.status_code == 402:
                raise RuntimeError("Not enough AssetFeed credits (402).")
            if response.status_code == 429:
                raise RuntimeError("AssetFeed rate limit exceeded (429).")
            response.raise_for_status()

            data = response.json().get("data")
            if data is None:
                raise RuntimeError("AssetFeed API returned an unexpected response.")
            if len(data) != len(input[start : start + _MAX_BATCH_SIZE]):
                raise RuntimeError("AssetFeed API returned an unexpected response.")
            data = sorted(data, key=lambda e: e["index"])
            embeddings.extend(
                np.array(item["embedding"], dtype=np.float32) for item in data
            )
        return embeddings

    def __call__(self, input: Documents) -> Embeddings:
        """
        Generate embeddings for the given documents.

        Args:
            input: Documents to generate embeddings for.

        Returns:
            Embeddings for the documents.
        """
        return self._embed(input, "document")

    def embed_query(self, input: Documents) -> Embeddings:
        """
        Generate embeddings for the given queries.

        Args:
            input: Queries to generate embeddings for.

        Returns:
            Embeddings for the queries.
        """
        return self._embed(input, "query")

    @staticmethod
    def name() -> str:
        return "assetfeed"

    def default_space(self) -> Space:
        return "cosine"

    def supported_spaces(self) -> List[Space]:
        return ["cosine", "l2", "ip"]

    @staticmethod
    def build_from_config(config: Dict[str, Any]) -> "EmbeddingFunction[Documents]":
        api_key_env_var = config.get("api_key_env_var")
        model_name = config.get("model_name")
        dimensions = config.get("dimensions")

        if api_key_env_var is None or model_name is None:
            assert False, "This code should not be reached"

        return AssetFeedEmbeddingFunction(
            api_key_env_var=api_key_env_var,
            model_name=model_name,
            dimensions=dimensions,
        )

    def get_config(self) -> Dict[str, Any]:
        return {
            "api_key_env_var": self.api_key_env_var,
            "model_name": self.model_name,
            "dimensions": self.dimensions,
        }

    def validate_config_update(
        self, old_config: Dict[str, Any], new_config: Dict[str, Any]
    ) -> None:
        if "model_name" in new_config:
            raise ValueError(
                "The model name cannot be changed after the embedding function has been initialized."
            )

    @staticmethod
    def validate_config(config: Dict[str, Any]) -> None:
        """
        Validate the configuration using the JSON schema.

        Args:
            config: Configuration to validate

        Raises:
            ValidationError: If the configuration does not match the schema
        """
        validate_config_schema(config, "assetfeed")
