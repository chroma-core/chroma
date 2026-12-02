from typing import Any, Dict, Optional

_UNSAFE_KWARG_KEYS = frozenset(
    {
        "trust_remote_code",
        "weights_only",
        "pickle_module",
    }
)

_DISALLOWED_CONFIG_EMBEDDING_FUNCTIONS = frozenset(
    {
        "instructor",
    }
)

_LOCAL_MODEL_LOADER_EMBEDDING_FUNCTIONS = frozenset(
    {
        "bm25",
        "fastembed_sparse",
        "huggingface_sparse",
        "sentence_transformer",
    }
)


def _find_unsafe_kwarg(value: Any) -> Optional[str]:
    if isinstance(value, dict):
        for key, nested_value in value.items():
            if key in _UNSAFE_KWARG_KEYS:
                return str(key)
            if key == "use_safetensors" and nested_value is not True:
                return "use_safetensors"
            unsafe_key = _find_unsafe_kwarg(nested_value)
            if unsafe_key is not None:
                return unsafe_key
        return None
    if isinstance(value, (list, tuple)):
        for item in value:
            unsafe_key = _find_unsafe_kwarg(item)
            if unsafe_key is not None:
                return unsafe_key
        return None
    return None


def validate_embedding_function_kwargs_are_safe(kwargs: Any) -> None:
    unsafe_key = _find_unsafe_kwarg(kwargs)
    if unsafe_key is not None:
        if unsafe_key == "use_safetensors":
            raise ValueError(
                "use_safetensors must be True when specified as a kwarg to prevent "
                "arbitrary remote code execution"
            )
        raise ValueError(
            f"{unsafe_key} is not allowed as a kwarg to prevent arbitrary "
            "remote code execution"
        )


def validate_embedding_function_config_is_safe(
    name: str, config: Dict[str, Any]
) -> None:
    if name in _DISALLOWED_CONFIG_EMBEDDING_FUNCTIONS:
        raise ValueError(
            f"Deserializing the '{name}' embedding function from configuration "
            "is not allowed to prevent arbitrary remote code execution"
        )
    if name in _LOCAL_MODEL_LOADER_EMBEDDING_FUNCTIONS:
        if isinstance(config, dict):
            validate_embedding_function_kwargs_are_safe(config.get("kwargs"))
        else:
            validate_embedding_function_kwargs_are_safe(config)
