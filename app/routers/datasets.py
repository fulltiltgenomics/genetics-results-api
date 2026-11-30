"""
Router for listing datasets with descriptions, provenance, available products,
and aggregate sample-size statistics.
"""

import logging

from fastapi import APIRouter, Depends, Query
from fastapi.responses import JSONResponse

from app.config import common as common_config
from app.config.datasets import build_harmonizer_config
from app.dependencies import get_data_access
from app.services import config_util, dataset_stats
from app.services.data_access import DataAccess

logger = logging.getLogger(__name__)

router = APIRouter()


@router.get(
    "/datasets",
    summary="List all datasets with descriptions, products, and sample sizes",
    responses={
        200: {
            "description": "List of datasets",
            "content": {
                "application/json": {
                    "example": [
                        {
                            "dataset_id": "finngen_gwas",
                            "dataset": "FinnGen_R14",
                            "resource": "finngen",
                            "version": "R13",
                            "description": "FinnGen R13 core GWAS ...",
                            "author": "FinnGen Consortium",
                            "publication_date": "2025-09-01",
                            "trait_type": "binary",
                            "data_type": "gwas",
                            "products": {
                                "credible_sets": True,
                                "summary_stats": True,
                                "colocalization": {
                                    "partners": ["finngen_drugs", "finngen_gwas", "finngen_kanta"],
                                },
                            },
                            "stats": {
                                "n_phenotypes": 2408,
                                "n_samples_median": 456912,
                                "n_cases_range": [10, 82341],
                            },
                            "metadata_endpoint": "/api/v1/resource_metadata/finngen",
                        }
                    ]
                }
            },
        },
        401: {"description": "Not authenticated"},
    },
)
async def list_datasets(
    resource: str | None = Query(
        default=None,
        description="Optional: filter to datasets for a specific resource",
        examples=["finngen"],
    ),
    data_type: str | None = Query(
        default=None,
        description="Optional: filter to datasets of a specific data type (e.g. gwas, expression, gene_disease, gene_constraint)",
        examples=["gwas"],
    ),
    include_stats: bool = Query(
        default=True,
        description="Whether to include aggregate sample-size stats (may trigger metadata file loads)",
    ),
    data_access: DataAccess = Depends(get_data_access),
):
    """Return the dataset catalog from the registry, enriched with the products
    each dataset supports (one key per product config the dataset carries) and
    aggregate sample-size statistics.

    `qtl_types`, `n_phenotypes`, `n_samples`, `pseudo_credible_sets`, `cohorts` and `collection`
    are present only for datasets that define them."""
    return JSONResponse(
        content=_catalogue(resource, data_type, include_stats, False, data_access)
    )


@router.get(
    "/datasets/on_request",
    summary="The on-request datasets, whatever their resource",
    responses={
        200: {"description": "The datasets the general catalogue hides, in its item shape"},
        401: {"description": "Not authenticated"},
    },
)
async def list_on_request_datasets(
    resource: str | None = Query(
        default=None, description="Optional: filter to datasets for a specific resource"
    ),
    include_stats: bool = Query(default=False, description="Whether to include aggregate stats"),
    data_access: DataAccess = Depends(get_data_access),
):
    """Exactly the datasets `/datasets` hides unless their resource is named — for a
    deployment's chat backend to learn which such resources it serves, never a catalogue
    for the model. A route of its own rather than a flag on `/datasets`, so a caller
    reaching a results-api too old to know it gets 404 and not the whole catalogue."""
    return JSONResponse(
        content=_catalogue(resource, None, include_stats, True, data_access)
    )


def _catalogue(
    resource: str | None,
    data_type: str | None,
    include_stats: bool,
    on_request: bool,
    data_access: DataAccess,
) -> list[dict]:
    registry = config_util.get_datasets()

    results = []
    for dataset_id, entry in registry.items():
        if resource and entry.get("resource") != resource:
            continue
        # an on_request dataset (a sandbox custom GWAS release, an R12 model-specific
        # release) is listed only to a
        # request that asks for its resource by name, never in the general catalogue
        flagged = config_util.is_on_request(dataset_id)
        if on_request and not flagged:
            continue
        if not on_request and flagged and entry.get("resource") != resource:
            continue
        if data_type and entry.get("data_type") != data_type:
            continue

        products = config_util.dataset_products(dataset_id)

        item = {
            "dataset_id": dataset_id,
            "resource": entry.get("resource"),
            "version": entry.get("version"),
            "description": entry.get("description"),
            "author": entry.get("author"),
            "publication_date": entry.get("publication_date"),
            "trait_type": entry.get("trait_type"),
            "data_type": entry.get("data_type"),
            "products": products,
        }
        # derive qtl_types from data_type when not explicitly set
        qtl_type_map = {
            "eqtl": ["eQTL"],
            "pqtl": ["pQTL"],
            "caqtl": ["caQTL"],
            "sqtl": ["sQTL"],
            "metaboqtl": ["metaboQTL"],
            "asmqtl": ["asmQTL"],
        }
        qtl_types = entry.get("qtl_types") or qtl_type_map.get(entry.get("data_type", ""))
        if qtl_types:
            item["qtl_types"] = qtl_types
        # the `dataset` column value of this dataset's rows - the literal a `WHERE dataset =`
        # filter needs, which the registry id is not; a list where one entry appears under
        # two labels across views. Absent for data that carries no label
        if entry.get("dataset") is not None:
            item["dataset"] = entry["dataset"]
        if entry.get("n_samples") is not None:
            item["n_samples"] = entry["n_samples"]
        if entry.get("n_phenotypes") is not None:
            item["n_phenotypes"] = entry["n_phenotypes"]
        if entry.get("pseudo_credible_sets"):
            item["pseudo_credible_sets"] = True
        # sample collections that contributed individuals; absent means unknown, not "none"
        if entry.get("cohorts"):
            item["cohorts"] = [str(c) for c in entry["cohorts"]]
        if entry.get("collection"):
            item["collection"] = True
            item["subdataset_id_field"] = entry.get("subdataset_id_field")

        if include_stats and build_harmonizer_config(dataset_id):
            stats = dataset_stats.get_dataset_stats(dataset_id, data_access)
            if stats:
                item["stats"] = stats
            item["metadata_endpoint"] = f"/api/v1/resource_metadata/{entry.get('resource')}"

        results.append(item)

    return results


@router.get(
    "/dataset_display_names",
    summary="Display-name overrides for raw dataset column values",
    responses={
        200: {
            "description": (
                "Map from the raw `dataset` column value (as carried in credible-set "
                "and other result rows) to a preferred display name. Only datasets whose "
                "default humanized name (underscores replaced with spaces) is wrong or "
                "incomplete are listed; consumers should fall back to humanizing the raw "
                "value for datasets absent from this map."
            ),
            "content": {
                "application/json": {
                    "example": {"UKB_PPP": "UKBB PPP (Olink 3K)"}
                }
            },
        },
        401: {"description": "Not authenticated"},
    },
)
async def get_dataset_display_names():
    """Return configured display-name overrides keyed by the raw `dataset` value,
    so frontends can rename datasets centrally instead of hard-coding overrides."""
    return JSONResponse(content=dict(common_config.dataset_display_names))
