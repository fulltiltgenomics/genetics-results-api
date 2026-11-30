import logging
import time
from typing import Literal

from fastapi import APIRouter, Depends, HTTPException, Path, Query, Request

import app.config.gene_constraint as config
from app.core.responses import (
    TimedJSONResponse,
    TimedStreamingResponse,
    verified_columns_header,
)
from app.dependencies import get_gene_constraint_data
from app.services.gene_constraint_data import GeneConstraintData

logger = logging.getLogger(__name__)

router = APIRouter()

_EXAMPLE = {
    "gene": "PCSK9",
    "gene_id": "ENSG00000169174",
    "transcript": "ENST00000302118",
    "mane_select": True,
    "canonical": True,
    "lof_obs": 59,
    "lof_exp": 58.606,
    "lof_oe": 1.0067,
    "lof_oe_ci_lower": 0.816,
    "loeuf": 1.25,
    "loeuf_decile": 7,
    "pli": 1.1172e-20,
    "mis_obs": 870,
    "mis_exp": 918.72,
    "mis_oe": 0.94697,
    "mis_z": 0.58699,
    "syn_z": 0.12791,
    "constraint_flags": None,
}
_JSON_TYPES = {str: "string", int: "integer", float: "number", bool: "boolean"}


@router.get(
    "/gene_constraint/{gene}",
    summary="Get gnomAD constraint metrics for a gene",
    responses={
        200: {
            "description": "Successful response",
            "content": {
                "text/tab-separated-values": {
                    "schema": {"type": "string"},
                    "example": "\t".join(config.output_columns)
                    + "\n"
                    + "\t".join(
                        "" if v is None else str(v).lower() if isinstance(v, bool) else str(v)
                        for v in _EXAMPLE.values()
                    )
                    + "\n",
                },
                "application/json": {
                    "schema": {
                        "type": "array",
                        "items": {
                            "type": "object",
                            "properties": {
                                name: {"type": _JSON_TYPES[kind]}
                                for name, kind in config.COLUMN_TYPES.items()
                            },
                        },
                    },
                    "example": [_EXAMPLE],
                },
            },
        },
        401: {"description": "Not authenticated"},
        404: {"description": "Gene not in the constraint table"},
        500: {"description": "Internal server error"},
    },
)
async def get_gene_constraint(
    request: Request,
    gene: str = Path(
        ...,
        description="Gene symbol (case-insensitive) or Ensembl gene id, with or without version",
        examples=["PCSK9"],
    ),
    format: Literal["tsv", "json"] = Query(default="tsv", description="Response format"),
    gene_constraint_data: GeneConstraintData = Depends(get_gene_constraint_data),
):
    """
    Get gnomAD loss-of-function and missense constraint for a gene.

    One row per Ensembl gene, from its MANE Select transcript or, where it has none, its
    canonical transcript (`mane_select` says which). `loeuf` is the upper bound of the 90%
    confidence interval of the pLoF observed/expected ratio and `loeuf_decile` its decile,
    0 the most constrained. A metric gnomAD did not compute is empty (null in JSON), and
    `constraint_flags` then names the reason; it is empty for a gene with no flag. The
    table covers autosomal genes only, so a 404 does not mean a gene is unconstrained. A
    few symbols name two Ensembl genes and return a row for each.
    """
    start_time = time.time()
    request_url = str(request.url)

    try:
        rows = gene_constraint_data.get(gene)

        # the service selects exactly this list, so it is the schema rather than a copy of it
        columns = config.output_columns

        if rows.is_empty():
            # the schema has to survive the 404: a client turns it into an empty frame
            raise HTTPException(
                status_code=404,
                detail=f"No constraint metrics found for gene {gene}",
                headers=verified_columns_header(columns, []),
            )

        if format == "tsv":
            tsv_string = rows.write_csv(separator="\t")

            async def tsv_generator():
                yield tsv_string.encode("utf-8")

            return TimedStreamingResponse(
                tsv_generator(),
                request_url,
                start_time,
                media_type="text/tab-separated-values",
            )

        records = rows.to_dicts()
        return TimedJSONResponse(
            records,
            request_url,
            start_time,
            headers=verified_columns_header(columns, records),
        )

    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"{request_url} error processing gene constraint query: {e}")
        raise HTTPException(status_code=500, detail="Error processing gene constraint query")
