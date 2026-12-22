import json
import logging
from typing import Literal

from fastapi import APIRouter, Depends, HTTPException, Path, Query, Request, Response
from fastapi.responses import JSONResponse, StreamingResponse

from app.dependencies import get_data_access
from app.services import config_util
from app.services.data_access import DataAccess

logger = logging.getLogger(__name__)

router = APIRouter()


def _tsv_cell(value) -> str:
    """One /resource_metadata TSV cell: lists `;`-joined, dicts as compact JSON, whose
    escaping keeps a nested value on one line."""
    if isinstance(value, list):
        return ";".join(map(str, value))
    if isinstance(value, dict):
        return json.dumps(value, separators=(",", ":"))
    return str(value)


@router.get(
    "/resource_metadata/{resource}",
    summary="Get harmonized phenotype metadata for a resource. Returns metadata in unified format across all resources: "
    + ", ".join(config_util.get_resources_with_metadata()),
    responses={
        200: {
            "description": "Successful response with harmonized metadata",
            "content": {
                "text/tab-separated-values": {
                    "schema": {"type": "string"},
                    "example": "phenotype_code\tphenotype_string\tn_samples\tn_cases\tn_controls\ttrait_type\tauthor\tdate\tresource\tversion\nI9_HYPERLIPID\tHyperlipidaemia\t156438\t78219\t78219\tbinary\tFinnGen\t2025-09-01\tfinngen\tR13\n",
                },
                "application/json": {
                    "schema": {
                        "type": "array",
                        "items": {
                            "type": "object",
                            "properties": {
                                "phenotype_code": {"type": "string"},
                                "phenotype_string": {"type": "string"},
                                "n_samples": {"type": "integer"},
                                "n_cases": {"type": "integer"},
                                "n_controls": {"type": "integer"},
                                "trait_type": {
                                    "type": "string",
                                    "enum": ["binary", "quantitative"],
                                },
                                "author": {"type": "string"},
                                "date": {"type": "string", "format": "date"},
                                "resource": {"type": "string"},
                                "version": {"type": "string"},
                            },
                        },
                    },
                    "example": [
                        {
                            "phenotype_code": "I9_HYPERLIPID",
                            "phenotype_string": "Hyperlipidaemia",
                            "n_samples": 156438,
                            "n_cases": 78219,
                            "n_controls": 78219,
                            "trait_type": "binary",
                            "author": "FinnGen",
                            "date": "2025-09-01",
                            "resource": "finngen",
                            "version": "R13",
                        },
                        {
                            "phenotype_code": "QTD000001",
                            "phenotype_string": "Alasoo_2018 - macrophage - naive",
                            "n_samples": 84,
                            "n_cases": 84,
                            "n_controls": 0,
                            "trait_type": "quantitative",
                            "author": "Alasoo_2018",
                            "date": "2020-01-01",
                            "resource": "eqtl_catalogue",
                            "version": "R8_pre",
                        },
                    ],
                },
            },
        },
        401: {"description": "Not authenticated"},
        404: {"description": "Resource not found"},
        422: {"description": "Invalid format parameter"},
        500: {"description": "Internal server error"},
    },
)
async def resource_metadata(
    resource: str = Path(..., description="Data resource", examples=["finngen"]),
    format: Literal["tsv", "json"] = Query(
        default="tsv", description="Response format"
    ),
    phenotypes: str | None = Query(
        default=None,
        description="Optional comma-separated phenotype codes: only their rows are returned "
        "(404 when none of them is in the resource)",
        examples=["I9_CHD,T2D"],
    ),
    data_access: DataAccess = Depends(get_data_access),
) -> Response:
    """
    Get harmonized phenotype metadata for a resource in unified format.

    All resources return data with the same schema:
    - phenotype_code: Phenotype or study identifier
    - phenotype_string: Human-readable phenotype name
    - n_samples: Total number of samples
    - n_cases: Number of cases (equals n_samples for quantitative traits)
    - n_controls: Number of controls (0 for quantitative traits)
    - trait_type: "binary" or "quantitative"
    - author: Study author or consortium name
    - date: Publication or release date (YYYY-MM-DD)
    - resource: Resource name
    - version: Resource version

    A multi-cohort meta-analysis adds contributing_cohorts, cohort_families and
    n_by_cohort; in TSV the lists are `;`-joined, n_by_cohort is compact JSON, and rows
    without them read NA.

    A custom GWAS resource adds has_credible_sets and has_hla, which are per run: a run
    that was not fine-mapped or not HLA-tested is false there even though the resource
    serves those products for its other runs.
    """
    from app.services.config_util import get_resources, get_resources_with_metadata

    # a resource serving nothing but summary statistics (the R12 sex-specific and
    # recessive GWAS) has no product data file, so get_resources() does not know it
    if resource not in get_resources() and resource not in get_resources_with_metadata():
        raise HTTPException(status_code=404, detail=f"Resource {resource} not found")
    try:
        meta = data_access.get_harmonized_metadata(
            resource, include_coloc_partners=True
        )
        if not meta:
            raise HTTPException(
                status_code=404,
                detail=f"No metadata available for resource {resource}",
            )
        if phenotypes:
            wanted = {p.strip() for p in phenotypes.split(",") if p.strip()}
            meta = [row for row in meta if row.get("phenotype_code") in wanted]
            if not meta:
                raise HTTPException(
                    status_code=404,
                    detail=f"None of the requested phenotypes is in resource {resource}",
                )

        if format == "tsv":

            # rows of one resource can come from several metadata files, and only some
            # harmonizers emit the optional cohort fields, so the header is the union
            columns = list(dict.fromkeys(key for row in meta for key in row))

            def generate_tsv():
                yield "\t".join(columns) + "\n"
                for row in meta:
                    yield "\t".join(
                        _tsv_cell(row[col]) if col in row else "NA" for col in columns
                    ) + "\n"

            return StreamingResponse(
                generate_tsv(), media_type="text/tab-separated-values"
            )
        elif format == "json":
            return JSONResponse(meta)
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error reading harmonized metadata for {resource}: {e}")
        raise HTTPException(
            status_code=500,
            detail=f"Error reading harmonized metadata for {resource}",
        )


def _trait_map_tsv(trait_map: dict) -> str:
    """Two columns, one row per trait; a tab or newline inside a name would break the row."""
    clean = str.maketrans("\t\r\n", "   ")
    rows = (f"{str(k).translate(clean)}\t{str(v).translate(clean)}" for k, v in trait_map.items())
    return "\n".join(["trait\tname", *rows]) + "\n"


@router.get(
    "/trait_name_mapping",
    summary="Get trait name mapping",
    responses={
        200: {
            "description": "Successful response",
            "content": {
                "application/json": {"schema": {"type": "object"}},
                "text/tab-separated-values": {
                    "schema": {"type": "string"},
                    "example": "trait\tname\nI9_HYPERLIPID\tHyperlipidaemia\n",
                },
            },
        },
        401: {"description": "Not authenticated"},
        404: {"description": "Trait name mapping not found"},
        422: {"description": "Invalid format parameter"},
        500: {"description": "Internal server error"},
    },
)
async def trait_name_mapping(
    request: Request,
    format: Literal["tsv", "json"] = Query(
        default="tsv", description="Response format"
    ),
    data_access: DataAccess = Depends(get_data_access),
) -> Response:
    """
    Get trait name mapping: trait code -> display name, across every resource with metadata.

    TSV (the default) is two columns, `trait` and `name`; JSON is the same pairs as one
    object keyed by trait code.
    """
    resources = config_util.get_resources_with_metadata()
    trait_map = {}
    metadata = []
    for resource in resources:
        meta = data_access.get_resource_metadata(resource)
        if resource == "finngen":
            # finngen includes multiple data files (R14 + R12 core, kanta, drugs, ...) with
            # overlapping phenocodes. the older R12 core file lists some codes (CURRENT_SMOKER,
            # EVER_SMOKER) with an empty phenostring and is processed AFTER R14, so an unguarded
            # overwrite let the blank clobber R14's good name. guard it: keep the first non-empty
            # name per code and never store an empty one.
            for row in meta:
                key = row.get("phenocode") or row.get("OMOPID")
                name = (row.get("phenostring") or "").strip()
                if key and name and not trait_map.get(key):
                    trait_map[key] = name
        elif resource == "open_targets":
            for row in meta:
                trait_map[row["studyId"]] = row["traitFromSource"]
        elif resource == "eqtl_catalogue":
            # eqtl_catalogue might have dataset_id field
            for row in meta:
                if "dataset_id" in row and "sample_group" in row:
                    trait_map[row["dataset_id"]] = row["sample_group"]
        elif resource == "genebass":
            # genebass trait names are: trait_type_phenocode_pheno_sex_coding_modifier
            for row in meta:
                trait_id = "_".join([
                    str(row.get("trait_type", "")),
                    str(row.get("phenocode", "")),
                    str(row.get("pheno_sex", "")),
                    str(row.get("coding", "")),
                    str(row.get("modifier", "")),
                ])
                description = row.get("description", "")
                coding_description = row.get("coding_description", "")
                if not description or description == "NA":
                    trait_map[trait_id] = str(row.get("phenocode", ""))
                elif coding_description and coding_description != "NA":
                    trait_map[trait_id] = f"{description}: {coding_description}"
                else:
                    trait_map[trait_id] = description
        elif "pheweb" in config_util.get_harmonizer_types_for_resource(resource):
            # covers datasets registered with the `pheweb` harmonizer specifically, not
            # every pheweb-shaped resource: quantitative_pheweb (e.g. nmr_ukbb_est) reads
            # the same phenocode/phenostring/num_samples keys but is deliberately excluded
            # here, since widening the match would add its trait names to this endpoint
            # for the first time -- a behaviour change nobody asked for. `phenocode` is
            # taken verbatim, ancestry/sex strata included ("AFib|EUR"), matching the
            # harmonized phenotype_code and the per-trait result file names.
            for row in meta:
                code = row.get("phenocode")
                name = (row.get("phenostring") or "").strip()
                if code and name:
                    trait_map[code] = name
        metadata.extend(meta)
    if format == "json":
        return JSONResponse(trait_map)
    return Response(_trait_map_tsv(trait_map), media_type="text/tab-separated-values")
