import logging
import time
from typing import Annotated, Literal

from fastapi import APIRouter, Depends, HTTPException, Query, Request
from pydantic import BaseModel, Field, StringConstraints

import app.config.trait_embeddings as config
from app.core.responses import (
    DATASET_VERSION_HEADER,
    EMBEDDING_MODEL_HEADER,
    TimedJSONResponse,
    TimedStreamingResponse,
    verified_columns_header,
)
from app.dependencies import get_trait_embeddings
from app.services.data_access_cell_type_expression import ReleaseUnavailable
from app.services.trait_embeddings import Release, TraitEmbeddingAccess, normalise

logger = logging.getLogger(__name__)

router = APIRouter()

_SEARCH_EXAMPLE = [
    {
        "resource": "finngen",
        "phenotype_code": "K11_IBD_STRICT",
        "phenotype_string": "Inflammatory bowel disease, strict (require KELA)",
        "trait_type": "binary",
        config.SIMILARITY_COLUMN: 0.8731,
    }
]
_JSON_TYPES = {str: "string", float: "number"}

_Text = Annotated[str, StringConstraints(min_length=1, max_length=config.MAX_TEXT_CHARS)]


class TraitSimilarityRequest(BaseModel):
    query: _Text = Field(description="Trait name or free text the candidates are scored against")
    candidates: list[_Text] = Field(
        min_length=1,
        max_length=config.MAX_CANDIDATES,
        description="Trait names or free text; they need not be traits this API serves",
    )


def _release(access: TraitEmbeddingAccess) -> Release:
    try:
        return access.release
    except ReleaseUnavailable as e:
        raise HTTPException(status_code=503, detail=str(e))


def _release_headers(release: Release) -> dict[str, str]:
    return {DATASET_VERSION_HEADER: release.name, EMBEDDING_MODEL_HEADER: release.model}


def _embeddable(text: str, what: str) -> str:
    if not normalise(text):
        raise HTTPException(status_code=422, detail=f"{what} has no text to embed: {text!r}")
    return text


def _tsv_value(value) -> str:
    return "" if value is None else str(value)


@router.get(
    "/trait_search",
    summary="Find the indexed traits whose names are most similar to a text or to a trait",
    responses={
        200: {
            "description": "Successful response; an empty result is a header line (TSV) or `[]` (JSON)",
            "content": {
                "text/tab-separated-values": {
                    "schema": {"type": "string"},
                    "example": "\t".join(config.search_columns)
                    + "\n"
                    + "\t".join(_tsv_value(v) for v in _SEARCH_EXAMPLE[0].values())
                    + "\n",
                },
                "application/json": {
                    "schema": {
                        "type": "array",
                        "items": {
                            "type": "object",
                            "properties": {
                                name: {"type": _JSON_TYPES[kind]}
                                for name, kind in config.search_header_schema.items()
                            },
                        },
                    },
                    "example": _SEARCH_EXAMPLE,
                },
            },
        },
        401: {"description": "Not authenticated"},
        404: {"description": "The trait given by resource and phenotype is not indexed"},
        422: {"description": "Neither or both of q and resource+phenotype, or an invalid parameter"},
        503: {"description": "No release is loaded yet"},
        500: {"description": "Internal server error"},
    },
)
async def trait_search(
    request: Request,
    q: str | None = Query(
        default=None,
        max_length=config.MAX_TEXT_CHARS,
        description="Free text to search by. Give this, or resource and phenotype",
        examples=["inflammatory bowel disease"],
    ),
    resource: str | None = Query(
        default=None, description="With phenotype: search by the name of this indexed trait"
    ),
    phenotype: str | None = Query(
        default=None, description="With resource: the trait's phenotype code"
    ),
    resources: str | None = Query(
        default=None, description="Comma-separated resources to restrict the results to"
    ),
    limit: int = Query(
        default=config.SEARCH_DEFAULT_LIMIT, ge=1, le=config.SEARCH_MAX_LIMIT, description="Maximum rows"
    ),
    min_similarity: float = Query(
        default=0.0, ge=-1.0, le=1.0, description="Drop traits whose similarity is below this"
    ),
    format: Literal["tsv", "json"] = Query(default="tsv", description="Response format"),
    access: TraitEmbeddingAccess = Depends(get_trait_embeddings),
):
    """
    Rank the traits this API serves metadata for by how similar their names are to a query.

    `similarity` is the cosine between sentence-embedding vectors of the two names, so it
    measures closeness of meaning of the NAMES, not genetic or epidemiological correlation.
    One row per indexed trait, best first: a name served by two resources is two rows with
    the same similarity. Searching by `resource` and `phenotype` uses that trait's name and
    leaves the trait itself out of the result. `X-Dataset-Version` names the release and
    `X-Embedding-Model` the model; similarities from different models are not comparable.
    """
    start_time = time.time()
    request_url = str(request.url)

    by_trait = resource is not None or phenotype is not None
    if (q is not None) == by_trait or (by_trait and (resource is None or phenotype is None)):
        raise HTTPException(
            status_code=422, detail="Give either q, or both resource and phenotype"
        )
    release = _release(access)

    resource_list = None
    if resources is not None:
        resource_list = [r.strip() for r in resources.split(",") if r.strip()]
        unknown = sorted(set(resource_list) - set(release.resources))
        if unknown or not resource_list:
            raise HTTPException(
                status_code=422,
                detail=(
                    f"No indexed traits for resource(s): {', '.join(unknown) or '(none given)'}. "
                    f"Indexed: {', '.join(sorted(release.resources))}"
                ),
            )

    try:
        exclude = None
        if by_trait:
            exclude = release.trait_row.get((resource, phenotype))
            if exclude is None:
                raise HTTPException(
                    status_code=404,
                    detail=f"Trait {phenotype} of resource {resource} is not indexed",
                    headers=verified_columns_header(config.search_columns, []),
                )
            vector = release.vectors[release.trait_name[exclude]]
        else:
            vector = (await access.vectors_for(release, [_embeddable(q, "q")]))[0]

        rows = await access.search(release, vector, resource_list, limit, min_similarity, exclude)
        headers = _release_headers(release)

        if format == "tsv":
            body = "\t".join(config.search_columns) + "\n" + "".join(
                "\t".join(_tsv_value(v) for v in row.values()) + "\n" for row in rows
            )

            async def tsv_generator():
                yield body.encode("utf-8")

            return TimedStreamingResponse(
                tsv_generator(),
                request_url,
                start_time,
                media_type="text/tab-separated-values",
                headers=headers,
            )

        return TimedJSONResponse(
            rows,
            request_url,
            start_time,
            headers=headers | verified_columns_header(config.search_columns, rows),
        )

    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"{request_url} error processing trait search: {e}")
        raise HTTPException(status_code=500, detail="Error processing trait search")


@router.post(
    "/trait_similarity",
    summary="Score candidate trait names against a query trait name",
    responses={
        200: {
            "description": "One object per candidate, in the request's order",
            "content": {
                "application/json": {
                    "example": [
                        {"candidate": "Ulcerative colitis", config.SIMILARITY_COLUMN: 0.7312},
                        {"candidate": "Height", config.SIMILARITY_COLUMN: 0.4105},
                    ]
                }
            },
        },
        401: {"description": "Not authenticated"},
        422: {
            "description": (
                f"Malformed body, more than {config.MAX_CANDIDATES} candidates, or a text that is "
                f"empty or longer than {config.MAX_TEXT_CHARS} characters"
            )
        },
        503: {"description": "No release is loaded yet"},
        500: {"description": "Internal server error"},
    },
)
async def trait_similarity(
    request: Request,
    body: TraitSimilarityRequest,
    access: TraitEmbeddingAccess = Depends(get_trait_embeddings),
):
    """
    Cosine similarity between the name embeddings of `query` and of each candidate.

    The texts are arbitrary: one that is the name of an indexed trait uses its stored vector,
    any other is embedded on request with the release's own model and cached in the process.
    Names are compared after underscores become spaces and whitespace is collapsed. The
    similarity is closeness of meaning of the names, rounded to 4 decimals; `X-Dataset-Version`
    names the release and `X-Embedding-Model` the model it was computed with.
    """
    start_time = time.time()
    request_url = str(request.url)
    release = _release(access)

    texts = [_embeddable(body.query, "query")] + [
        _embeddable(c, "a candidate") for c in body.candidates
    ]
    try:
        vectors = await access.vectors_for(release, texts)
        similarities = vectors[1:] @ vectors[0]
        rows = [
            {"candidate": c, config.SIMILARITY_COLUMN: round(float(s), config.SIMILARITY_DECIMALS)}
            for c, s in zip(body.candidates, similarities)
        ]
        return TimedJSONResponse(
            rows,
            request_url,
            start_time,
            headers=_release_headers(release)
            | verified_columns_header(config.similarity_columns, rows),
        )
    except Exception as e:
        logger.error(f"{request_url} error processing trait similarity: {e}")
        raise HTTPException(status_code=500, detail="Error processing trait similarity")
