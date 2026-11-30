import logging
from contextlib import asynccontextmanager

from fastapi import APIRouter, Depends, FastAPI
from fastapi.openapi.docs import get_redoc_html, get_swagger_ui_html
from fastapi.responses import JSONResponse
from fastapi.routing import APIRoute

import app.config.cell_type_expression as cell_type_expression_config
import app.config.gene_constraint as gene_constraint_config
import app.config.gene_summary as gene_summary_config
import app.config.protein_structure as protein_structure_config
import app.config.trait_embeddings as trait_embeddings_config
from app.core.auth import warn_if_wildcard_allow_list
from app.core.logging_config import setup_logging
from app.core.query_params import reject_unknown_query_params
from app.core.sandbox_token import require_sandbox_config
from app.core.service_container import container
from app.dependencies import auth_required, is_public
from app.middleware import setup_middleware
from app.routers import (
    auth,
    cell_type_expression,
    chromatin_peaks,
    colocalization,
    credible_sets,
    datasets,
    exome_results,
    expression,
    gene_based,
    gene_constraint,
    gene_disease,
    gene_groups,
    gene_summary,
    genes,
    hla,
    ld,
    metadata,
    mpra,
    open_chromatin,
    protein_structure,
    resources,
    rsid,
    search,
    summary_stats,
    trait_embeddings,
    variant_annotation,
    variant_effect,
    variant_set,
)
from app.services import config_util

setup_logging()
logger = logging.getLogger(__name__)

# refuses to start rather than warn when the sandbox is deployed and either secret is missing
require_sandbox_config()

# warns rather than refuses: a literal "*" is still honoured on the proxied path, so the
# deployment works — it is the bearer path that will not do what the operator asked
# (genetics-results-suite-g8i)
warn_if_wildcard_allow_list()


async def _smoke_query_range():
    """Stream a fixed cross-resource range query to confirm the query path works.

    Hits chr23:1M-2M for the "cs" data type across every resource except genebass,
    the same heterogeneous-file merge that recent schema-alignment work touches.
    """
    import app.config.common as config_common

    data_access = container.get("data_access")
    resources = [r for r in config_util.get_resources() if r != "genebass"]
    stream = await data_access.stream_range(
        23,
        1_000_000,
        2_000_000,
        resources,
        "cs",
        config_common.read_chunk_size,
        config_common.response_chunk_size,
    )
    async for _chunk in stream:
        pass


@asynccontextmanager
async def lifespan(app):
    # Warm everything the request path would otherwise load lazily on first use, so no
    # request pays a blocking, network-bound GCS read (which would also wedge the worker
    # and take down /healthz). WHICH services those are is not restated here: each
    # registration in app.core.service_container declares Warm.THREAD / ASYNC / NONE and
    # warm_registered() runs exactly that, concurrently, so startup takes the slowest
    # branch rather than their sum and a service added to the registry cannot be left
    # silently cold. Failures abort startup loudly, as intended (per-tabix-file failures
    # are swallowed inside warm_all; verify_all_data_files is the authoritative
    # reachability gate — see the Warm.ASYNC declaration for why that split is deliberate).
    logger.info("Warming services declared in the container registry")
    await container.warm_registered()
    logger.info("Startup warming complete")
    # end-to-end smoke test of the multi-resource range/merge path on the serving
    # loop. warm_all only opens headers; this exercises cross-resource schema
    # alignment and the concurrent range-read path. raises to abort startup if broken.
    await _smoke_query_range()
    logger.info("Startup smoke query passed")
    yield
    # close aiohttp sessions in all GCloudTabixBase-derived services
    for name, instance in list(container._instances.items()):
        if hasattr(instance, "cleanup"):
            logger.info(f"Cleaning up service: {name}")
            await instance.cleanup()


def include_cell_type_expression(app: FastAPI) -> bool:
    """Register the cell-type expression route only where the deployment names a release.

    Absent rather than answering 404: a deployment without the data (the finngen profile, or
    a daly cluster with no pointer) must not list the route in its OpenAPI schema or the
    /api/v1 index either. The browser hides its section on the missing route, and mcp-server
    withdraws the tool on the same deployments.
    """
    if cell_type_expression_config.release_pointer is None:
        return False
    app.include_router(
        cell_type_expression.router, prefix="/api/v1", tags=["cell-type-expression"]
    )
    return True


# every protein structure router goes here, never through a bare include_router, so that a
# deployment without a pointer cannot list one
PROTEIN_STRUCTURE_ROUTERS: tuple[APIRouter, ...] = (protein_structure.router,)


def include_protein_structure(
    app: FastAPI, routers: tuple[APIRouter, ...] = PROTEIN_STRUCTURE_ROUTERS
) -> bool:
    """Register the protein structure routes only where the deployment names a release.

    Absent rather than answering 404, as for cell-type expression. A pointer that names a bad
    release still registers them: they answer 503 and the startup check says why.
    """
    if protein_structure_config.release_pointer is None:
        return False
    for router in routers:
        app.include_router(router, prefix="/api/v1", tags=["protein-structure"])
    return True


def include_gene_summary(app: FastAPI) -> bool:
    """Register the gene summary route only where the deployment names a release, for the
    reason `include_cell_type_expression` gives."""
    if gene_summary_config.prefix is None:
        return False
    app.include_router(gene_summary.router, prefix="/api/v1", tags=["gene-summary"])
    return True


def include_gene_constraint(app: FastAPI) -> bool:
    """Register the gene constraint route only where the profile names a file, for the
    reason `include_cell_type_expression` gives."""
    if gene_constraint_config.file is None:
        return False
    app.include_router(gene_constraint.router, prefix="/api/v1", tags=["gene-constraint"])
    return True


def include_trait_embeddings(app: FastAPI) -> bool:
    """Register the trait search and similarity routes only where the deployment names a
    release, for the reason `include_cell_type_expression` gives."""
    if trait_embeddings_config.release_pointer is None:
        return False
    app.include_router(trait_embeddings.router, prefix="/api/v1", tags=["trait-embeddings"])
    return True


# FastAPI registers its docs/openapi routes with Starlette's add_route, which does NOT
# apply the app-level `dependencies` below — so the built-in docs_url/redoc_url/openapi_url
# were served without auth_required. Combined with the auth-gateway's `Authorization: Bearer`
# bypass (any bearer header skips oauth2-proxy), that published the full API schema to the
# unauthenticated internet. Register them ourselves, behind the dependency, instead.
DOCS_URL = "/api/v1/docs"
REDOC_URL = "/api/v1/redoc"
OPENAPI_URL = "/api/v1/openapi.json"

app = FastAPI(
    title="Genetics Results API",
    description="API for accessing genetic association data and annotations. Available resources: "
    + ", ".join(config_util.get_resources()),
    version="0.1.0",
    docs_url=None,
    redoc_url=None,
    openapi_url=None,
    swagger_ui_parameters={"defaultModelsExpandDepth": -1},  # hide schemas by default
    dependencies=[Depends(auth_required), Depends(reject_unknown_query_params)],
    lifespan=lifespan,
)


@app.get(OPENAPI_URL, include_in_schema=False)
async def openapi_schema():
    return JSONResponse(app.openapi())


@app.get(DOCS_URL, include_in_schema=False)
async def swagger_ui():
    return get_swagger_ui_html(
        openapi_url=OPENAPI_URL,
        title=f"{app.title} - Swagger UI",
        swagger_ui_parameters=app.swagger_ui_parameters,
    )


@app.get(REDOC_URL, include_in_schema=False)
async def redoc_ui():
    return get_redoc_html(openapi_url=OPENAPI_URL, title=f"{app.title} - ReDoc")

setup_middleware(app)

app.include_router(auth.router, prefix="/api/v1", tags=["authentication"])
app.include_router(metadata.router, prefix="/api/v1", tags=["metadata"])
app.include_router(search.router, prefix="/api/v1", tags=["search"])
app.include_router(ld.router, prefix="/api/v1", tags=["ld"])
app.include_router(credible_sets.router, prefix="/api/v1", tags=["credible-sets"])
app.include_router(colocalization.router, prefix="/api/v1", tags=["colocalization"])
app.include_router(expression.router, prefix="/api/v1", tags=["expression"])
include_cell_type_expression(app)
include_protein_structure(app)
include_gene_summary(app)
include_gene_constraint(app)
include_trait_embeddings(app)
app.include_router(genes.router, prefix="/api/v1", tags=["genes"])
app.include_router(gene_groups.router, prefix="/api/v1", tags=["gene-groups"])
app.include_router(gene_disease.router, prefix="/api/v1", tags=["gene-disease"])
app.include_router(gene_based.router, prefix="/api/v1", tags=["gene-based"])
app.include_router(chromatin_peaks.router, prefix="/api/v1", tags=["chromatin-peaks"])
app.include_router(open_chromatin.router, prefix="/api/v1", tags=["open-chromatin"])
app.include_router(variant_effect.router, prefix="/api/v1", tags=["variant-effect"])
app.include_router(mpra.router, prefix="/api/v1", tags=["mpra"])
app.include_router(hla.router, prefix="/api/v1", tags=["hla"])
app.include_router(exome_results.router, prefix="/api/v1", tags=["exome-results"])
app.include_router(resources.router, prefix="/api/v1", tags=["resources"])
app.include_router(datasets.router, prefix="/api/v1", tags=["datasets"])
app.include_router(rsid.router, prefix="/api/v1", tags=["rsid"])
app.include_router(summary_stats.router, prefix="/api/v1", tags=["summary-stats"])
app.include_router(variant_annotation.router, prefix="/api/v1", tags=["variant-annotation"])
app.include_router(variant_set.router, prefix="/api/v1", tags=["variant-sets"])


def get_all_endpoints():
    """Collect all endpoints from registered routes, organized by tag."""
    endpoints = {}

    endpoints["health"] = "/healthz"
    endpoints["documentation"] = "/api/v1/docs"
    endpoints["redoc"] = "/api/v1/redoc"

    for route in app.routes:
        if not isinstance(route, APIRoute):
            continue

        if hasattr(route, "include_in_schema") and not route.include_in_schema:
            continue
        if route.path == "/api/v1":
            continue

        http_methods = sorted(
            [
                m
                for m in getattr(route, "methods", set())
                if m in {"GET", "POST", "PUT", "DELETE", "PATCH"}
            ]
        )
        if not http_methods:
            continue

        tags = getattr(route, "tags", [])
        if not tags:
            tag = "other"
        else:
            tag = tags[0]

        tag_key = tag.replace("-", "_")

        if tag_key not in endpoints:
            endpoints[tag_key] = {}

        path = route.path
        if path in endpoints[tag_key]:
            existing = set(endpoints[tag_key][path])
            existing.update(http_methods)
            endpoints[tag_key][path] = sorted(existing)
        else:
            endpoints[tag_key][path] = http_methods

    return endpoints


@app.get("/api/v1", include_in_schema=False)
@is_public
async def root():
    endpoints = get_all_endpoints()
    return JSONResponse(
        {
            "name": "Genetics Results API",
            "status": "ok",
            "endpoints": endpoints,
        }
    )


@app.get("/healthz", include_in_schema=False)
@is_public
async def healthz():
    return JSONResponse(
        content={"status": "ok!"},
        status_code=200,
        headers={
            "Content-Type": "application/json",
            "Cache-Control": "no-cache, no-store, must-revalidate",
        },
    )
