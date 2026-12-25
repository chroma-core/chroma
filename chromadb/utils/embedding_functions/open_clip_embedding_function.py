from chromadb.api.types import EmbeddingFunction, Space
from chromadb.utils.embedding_functions.schemas import validate_config_schema
from chromadb.api.types import (
    Documents,
    Embeddings,
    Images,
    is_document,
    is_image,
    Embeddable,
)
from typing import List, Dict, Any, Union, Optional, cast
import numpy as np
import importlib
from itertools import groupby

# Number of items encoded in a single forward pass.
BATCH_SIZE = 32


class OpenCLIPEmbeddingFunction(EmbeddingFunction[Embeddable]):
    """
    This class is used to generate embeddings for a list of texts or images using the Open CLIP model.
    """

    def __init__(
        self,
        model_name: str = "ViT-B-32",
        checkpoint: str = "laion2b_s34b_b79k",
        device: Optional[str] = "cpu",
    ) -> None:
        """
        Initialize the OpenCLIPEmbeddingFunction.

        Args:
            model_name (str, optional): The name of the model to use for embeddings.
                Defaults to "ViT-B-32".
            checkpoint (str, optional): The checkpoint to use for the model.
                Defaults to "laion2b_s34b_b79k".
            device (str, optional): The device to use for computation.
                Defaults to "cpu".
        """
        try:
            import open_clip
        except ImportError:
            raise ValueError(
                "The open_clip python package is not installed. Please install it with `pip install open-clip-torch`. https://github.com/mlfoundations/open_clip"
            )

        try:
            self._torch = importlib.import_module("torch")
        except ImportError:
            raise ValueError(
                "The torch python package is not installed. Please install it with `pip install torch`"
            )

        try:
            self._PILImage = importlib.import_module("PIL.Image")
        except ImportError:
            raise ValueError(
                "The PIL python package is not installed. Please install it with `pip install pillow`"
            )

        self.model_name = model_name
        self.checkpoint = checkpoint
        self.device = device

        model, _, preprocess = open_clip.create_model_and_transforms(
            model_name=model_name, pretrained=checkpoint
        )
        self._model = model
        self._model.to(device)
        # In training mode, BatchNorm makes an embedding depend on its batch.
        self._model.eval()
        self._preprocess = preprocess
        self._tokenizer = open_clip.get_tokenizer(model_name=model_name)

    def _encode_images(self, images: Images) -> Embeddings:
        """
        Encode a batch of images using the Open CLIP model.

        Args:
            images: The images to encode.

        Returns:
            The embeddings for the images.
        """
        pixels = self._torch.stack(
            [self._preprocess(self._PILImage.fromarray(image)) for image in images]
        )
        with self._torch.no_grad():
            return self._normalize(self._model.encode_image(pixels.to(self.device)))

    def _encode_texts(self, texts: Documents) -> Embeddings:
        """
        Encode a batch of texts using the Open CLIP model.

        Args:
            texts: The texts to encode.

        Returns:
            The embeddings for the texts.
        """
        tokens = self._tokenizer(texts)
        with self._torch.no_grad():
            return self._normalize(self._model.encode_text(tokens.to(self.device)))

    @staticmethod
    def _normalize(features: Any) -> Embeddings:
        features /= features.norm(dim=-1, keepdim=True)
        return [np.array(row, dtype=np.float32) for row in features.cpu().numpy()]

    def __call__(self, input: Embeddable) -> Embeddings:
        """
        Generate embeddings for the given documents or images.

        Args:
            input: Documents or images to generate embeddings for.

        Returns:
            Embeddings for the documents or images.
        """
        embeddings: Embeddings = []
        items = [item for item in input if is_image(item) or is_document(item)]
        for are_images, group in groupby(items, key=is_image):
            run = list(group)
            for start in range(0, len(run), BATCH_SIZE):
                batch = run[start : start + BATCH_SIZE]
                if are_images:
                    embeddings.extend(self._encode_images(cast(Images, batch)))
                else:
                    embeddings.extend(self._encode_texts(cast(Documents, batch)))

        return embeddings

    @staticmethod
    def name() -> str:
        return "open_clip"

    def default_space(self) -> Space:
        return "cosine"

    def supported_spaces(self) -> List[Space]:
        return ["cosine", "l2", "ip"]

    @staticmethod
    def build_from_config(
        config: Dict[str, Any]
    ) -> "EmbeddingFunction[Union[Documents, Images]]":
        model_name = config.get("model_name")
        checkpoint = config.get("checkpoint")
        device = config.get("device")

        if model_name is None or checkpoint is None or device is None:
            assert False, "This code should not be reached"

        return OpenCLIPEmbeddingFunction(
            model_name=model_name, checkpoint=checkpoint, device=device
        )

    def get_config(self) -> Dict[str, Any]:
        return {
            "model_name": self.model_name,
            "checkpoint": self.checkpoint,
            "device": self.device,
        }

    def validate_config_update(
        self, old_config: Dict[str, Any], new_config: Dict[str, Any]
    ) -> None:
        if "model_name" in new_config:
            raise ValueError(
                "The model name cannot be changed after the embedding function has been initialized."
            )
        if "checkpoint" in new_config:
            raise ValueError(
                "The checkpoint cannot be changed after the embedding function has been initialized."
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
        validate_config_schema(config, "open_clip")
