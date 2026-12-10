from typing import Any
from uuid import UUID

from starlette.responses import JSONResponse

from chromadb.errors import ChromaError, InvalidUUIDError
from chromadb.utils import json as _json


class ChromaJSONResponse(JSONResponse):
    """JSON response serialized with the meteorjson-backed shim.

    Replaces starlette's ORJSONResponse, which imports the orjson
    package: meteorjson ships no Python 3.9 wheels, so on 3.9 the
    shim falls back to the standard library.
    """

    def render(self, content: Any) -> bytes:
        return _json.dumps(
            content,
            option=_json.OPT_SERIALIZE_NUMPY | _json.OPT_APPEND_NEWLINE,
        )


def fastapi_json_response(error: ChromaError) -> JSONResponse:
    return JSONResponse(
        content={"error": error.name(), "message": error.message()},
        status_code=error.code(),
    )


def string_to_uuid(uuid_str: str) -> UUID:
    try:
        return UUID(uuid_str)
    except ValueError:
        raise InvalidUUIDError(f"Could not parse {uuid_str} as a UUID")
