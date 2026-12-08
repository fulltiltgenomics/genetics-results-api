import asyncio
import logging
import time
from typing import AsyncGenerator, Literal

from fastapi import APIRouter, Depends, HTTPException, Path, Query, Request, Response

import app.config.common as config_common
from app.config.gene_based_results import (
    gene_based_data_files,
    gene_based_header_schema,
    resource_to_gene_based_data_file_ids,
)
from app.core.exceptions import GeneNotFoundException, NotFoundException
from app.core.limits import narrow_hint
from app.core.responses import (
    TimedJSONResponse,
    TimedStreamingResponse,
    columns_header,
    range_response,
)
from app.dependencies import ensure_gcs_token, get_data_access, get_gene_name_mapping
from app.services.data_access import DataAccess
from app.services.gcloud_tabix_base import tbi_cache_dir
from app.services.gene_name_and_position_mapping import GeneNameAndPositionMapping

logger = logging.getLogger(__name__)

router = APIRouter()

# each requested trait costs one tabix subprocess per gene-based dataset that has it,
# and genebass alone has 4.5k traits — bound the fan-out of a single request
MAX_TRAITS = 50

_EXAMPLE_TSV_HEADER = "dataset\ttrait\tgene\tgene_id\tgene_chr\tgene_start_pos\tgene_end_pos\tannotation\tmlog10p_burden\tbeta\tse\ttotal_variants\ttotal_variants_pheno\tn_cases\tn_controls\ttrait_original\tflags"
_EXAMPLE_TSV_ROW = "genebass\tOperative procedures - main OPCS4 | S06.8 Other specified other excision of skin\tNOC2L\tENSG00000188976\t1\t944203\t959309\tmissense|LC\t4.83494e+00\t5.95443e-02\t1.37380e-02\t608\t608\t195\t394646\tcategorical_41210_both_sexes_S068_\tNA"

# one value per gene_based_header_schema column, in its order
_EXAMPLE_JSON_ROW = dict(
    zip(
        gene_based_header_schema,
        (
            "genebass",
            "Operative procedures - main OPCS4 | S06.8 Other specified other excision of skin",
            "NOC2L",
            "ENSG00000188976",
            1,
            944203,
            959309,
            "missense|LC",
            4.83494,
            0.0595443,
            0.013738,
            608,
            608,
            195,
            394646,
            "categorical_41210_both_sexes_S068_",
            None,
        ),
        strict=True,
    )
)


async def _run_tabix(data_file: dict, gene_coords: list[dict], file_path: str | None = None) -> bytes:
    """Run tabix for a single data file and return the raw output.

    `file_path` overrides the data file's combined all-traits file, so the same
    query can run against one per-trait file instead.
    """
    file_path = file_path or data_file["gene_based"]["file"]
    # the files are point-indexed on gene_start, so the gene's own start is the whole query:
    # asking for start..end also returns every gene that merely STARTS inside the span
    regions = "\n".join(
        f"{c['chrom']}\t{c['gene_start']}\t{c['gene_start']}" for c in gene_coords
    )
    process = await asyncio.create_subprocess_exec(
        "tabix",
        "-h",
        "-R",
        "/dev/stdin",
        file_path,
        stdin=asyncio.subprocess.PIPE,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
        cwd=tbi_cache_dir(file_path),
    )
    stdout, stderr = await process.communicate(regions.encode())
    if process.returncode != 0:
        raise RuntimeError(
            f"Tabix failed for {data_file['id']} with return code {process.returncode}: {stderr.decode()}"
        )
    return stdout


async def _merge_results(
    data_files: list[dict], results: list[bytes], min_mlog10p: float | None = None
) -> AsyncGenerator[bytes, None]:
    """Merge tabix results from multiple data files, emitting header once.

    With `min_mlog10p`, rows whose `mlog10p_burden` is below it are left out. The column is
    found by name in each result's own header, so a file that lacks it fails the request
    instead of being filtered on whatever sits in that position.

    The burden files carry no resource column, and a merged result across datasets is
    unusable without one: `gene_burden_results_v` in BigQuery exposes `resource` and its
    schema docs tell callers to filter on it, so the sandbox SDK's frame has to carry it
    too. It is appended from each data file's config, so the header is extended only by
    the router and never by the files.
    """
    header_emitted = False
    for data_file, result in zip(data_files, results):
        if not result:
            continue
        resource = data_file["resource"].encode()
        lines = result.split(b"\n")
        mlog10p_idx = None
        for line in lines:
            if not line:
                continue
            if line.startswith(b"#"):
                if min_mlog10p:
                    mlog10p_idx = line[1:].split(b"\t").index(b"mlog10p_burden")
                if not header_emitted:
                    yield line[1:] + b"\tresource\n"
                    header_emitted = True
                continue
            if min_mlog10p and float(line.split(b"\t")[mlog10p_idx]) < min_mlog10p:
                continue
            yield line + b"\t" + resource + b"\n"


@router.get(
    "/gene_based/{gene}",
    summary="Get gene burden results for a gene across every resource",
    responses={
        200: {
            "description": "Successful response",
            "content": {
                "text/tab-separated-values": {
                    "schema": {"type": "string"},
                    "example": f"{_EXAMPLE_TSV_HEADER}\tresource\n{_EXAMPLE_TSV_ROW}\tgenebass\n...",
                },
                "application/json": {
                    "schema": {
                        "type": "array",
                        "items": {"type": "object"},
                    },
                    "example": [{**_EXAMPLE_JSON_ROW, "resource": "genebass"}],
                },
            },
        },
        401: {"description": "Not authenticated"},
        404: {"description": "Gene not found"},
        422: {"description": "Invalid format parameter"},
        500: {"description": "Internal server error"},
    },
)
async def gene_based(
    request: Request,
    gene: str = Path(..., description="Gene symbol or comma-separated list of gene symbols", examples=["BRCA1"]),
    traits: str | None = Query(
        default=None,
        description=(
            "Comma-separated trait_original values. Without it the combined per-dataset "
            "files are queried, where genebass and brava carry only their "
            "mlog10p_burden > 4 hits unless min_mlog10p is given. "
            "With it the unfiltered per-trait files are queried instead, so a gene with "
            "no significant result in a named trait still comes back."
        ),
    ),
    min_mlog10p: float | None = Query(
        default=None,
        ge=0,
        description=(
            "Return the rows with mlog10p_burden at or above this value, read from the "
            "unfiltered files of every dataset; 0 returns everything a gene has, which "
            "for genebass is about 17,000 rows per gene. Without it genebass and brava "
            "return only their mlog10p_burden > 4 hits and the other datasets every row."
        ),
    ),
    format: Literal["tsv", "json"] = Query(
        default="tsv", description="Response format"
    ),
    gene_name_and_position_mapping: GeneNameAndPositionMapping = Depends(get_gene_name_mapping),
    data_access: DataAccess = Depends(get_data_access),
    _=Depends(ensure_gcs_token),
) -> Response:
    """
    Get gene-based burden results for a specific gene or comma-separated list of genes.
    Queries all configured gene-based data sources in parallel and merges results.
    """
    start_time = time.time()
    genes = [g.strip() for g in gene.split(",") if g.strip()]
    if not genes:
        raise HTTPException(status_code=422, detail="No valid gene names provided")

    trait_list = [t.strip() for t in traits.split(",") if t.strip()] if traits else []
    if traits is not None and not trait_list:
        raise HTTPException(status_code=422, detail="No valid traits provided")
    if len(trait_list) > MAX_TRAITS:
        raise HTTPException(
            status_code=422,
            detail=f"At most {MAX_TRAITS} traits per request, got {len(trait_list)}",
        )

    # resolve gene coordinates across all gencode versions
    coords_by_version: dict[int, list[dict]] = {}
    for g in genes:
        try:
            coords = gene_name_and_position_mapping.get_coordinates_by_gene_name(g)
            for version, version_coords in coords.items():
                if version_coords:
                    if version not in coords_by_version:
                        coords_by_version[version] = []
                    coords_by_version[version].extend(version_coords)
                    logger.debug(
                        f"Gene based results for gene {g} (gencode v{version}): {version_coords}"
                    )
        except GeneNotFoundException as e:
            raise HTTPException(status_code=404, detail=str(e))

    # build tabix tasks for each data file that has matching coordinates
    tasks = []
    task_data_files = []
    seen_paths: set[str] = set()
    for data_file in gene_based_data_files:
        gencode_version = data_file["gencode_version"]
        gene_coords = coords_by_version.get(gencode_version, [])
        if not gene_coords:
            continue
        if not trait_list:
            # a threshold is a question about all of a gene's rows, so it is answered from
            # the unfiltered combined file where a dataset's default one holds only hits
            unfiltered = data_file["gene_based"].get("unfiltered_file") if min_mlog10p is not None else None
            tasks.append(_run_tabix(data_file, gene_coords, unfiltered))
            task_data_files.append(data_file)
            continue
        # one file per requested trait, from whichever resource actually has it.
        # data files of one resource can share a per-trait directory (the three
        # IBD entries do), so the same path must not be queried twice
        cfg = data_file["gene_based"]
        if "prefix" not in cfg:
            continue
        for trait in trait_list:
            path = f"{cfg['prefix']}{trait}{cfg['suffix']}"
            if path in seen_paths:
                continue
            if not await data_access.check_phenotype_exists(
                data_file["resource"], trait, None, "gene_based"
            ):
                continue
            seen_paths.add(path)
            tasks.append(_run_tabix(data_file, gene_coords, path))
            task_data_files.append(data_file)

    if not tasks:
        detail = (
            f"No gene-based data for trait(s) {', '.join(trait_list)}"
            if trait_list
            else "No gene coordinates found for the given gene(s) in any configured gencode version"
        )
        raise HTTPException(status_code=404, detail=detail)

    results = await asyncio.gather(*tasks, return_exceptions=True)

    # check for errors - fail the request if any tabix query failed
    for data_file, result in zip(task_data_files, results):
        if isinstance(result, BaseException):
            logger.error(f"Tabix query failed for {data_file['id']}: {result}")
            raise HTTPException(
                status_code=500,
                detail=f"Error querying gene-based data from {data_file['id']}",
            )

    # the merged header carries the router-appended `resource`, which the files' own
    # schema does not, so the JSON path validates against the schema plus that one column
    return await range_response(
        str(request.url),
        _merge_results(task_data_files, results, min_mlog10p),
        {**gene_based_header_schema, "resource": str},
        format,
        start_time,
    )


@router.get(
    "/gene_based_results_by_phenotype/{resource}/{phenotype_or_study}",
    summary="Get gene burden results for a phenotype or study",
    responses={
        200: {
            "description": "Successful response",
            "content": {
                "text/tab-separated-values": {
                    "schema": {"type": "string"},
                    "example": f"{_EXAMPLE_TSV_HEADER}\n{_EXAMPLE_TSV_ROW}\n...",
                },
                "application/json": {
                    "schema": {
                        "type": "array",
                        "items": {"type": "object"},
                    },
                    "example": [_EXAMPLE_JSON_ROW],
                },
            },
        },
        401: {"description": "Not authenticated"},
        404: {"description": "Resource or phenotype not found"},
        422: {"description": "Invalid format parameter"},
        500: {"description": "Internal server error"},
    },
)
@narrow_hint(
    "A whole-phenotype burden table has no smaller form; for one gene's row in this trait, "
    "significant or not, query /gene_based/{gene}?traits=<code>[,<code>...] instead."
)
async def gene_based_results_by_phenotype(
    request: Request,
    resource: str = Path(..., description="Data resource", examples=["genebass"]),
    phenotype_or_study: str = Path(
        ...,
        description="Phenotype or study code",
        examples=["categorical_41210_both_sexes_S068_"],
    ),
    format: Literal["tsv", "json"] = Query(
        default="tsv", description="Response format"
    ),
    data_access: DataAccess = Depends(get_data_access),
) -> Response:
    """
    Get every gene burden test result for one phenotype or study.

    Unlike /gene_based/{gene}, which by default returns only the significant hits
    of genebass and brava, this returns the trait's results for every gene and
    annotation without a p-value cutoff.
    """
    start_time = time.time()
    if resource not in resource_to_gene_based_data_file_ids:
        raise HTTPException(
            status_code=404,
            detail=f"Unrecognized resource {resource}. Available gene-based resources: "
            + ", ".join(resource_to_gene_based_data_file_ids.keys()),
        )

    logger.info(
        f"Getting gene burden results for phenotype or study: {phenotype_or_study} from resource: {resource}"
    )
    try:
        if not await data_access.check_phenotype_exists(
            resource, phenotype_or_study, None, "gene_based"
        ):
            # a client asking for a phenotype we don't have is a 404, not a server fault
            raise NotFoundException(f"File not found: {phenotype_or_study}")
        if format == "tsv":
            stream = await data_access.stream_phenotype(
                resource,
                phenotype_or_study,
                None,
                config_common.read_chunk_size,
                "gene_based",
            )
            return TimedStreamingResponse(
                stream, request.url, start_time, media_type="text/tab-separated-values"
            )
        # the file's own header line, not `gene_based_header_schema` (a validating
        # superset), so the advertised columns are the ones these rows are actually keyed
        # by — the same ground truth range_response uses (genetics-results-suite-8a1)
        header, rows = await data_access.json_phenotype_with_header(
            resource,
            phenotype_or_study,
            None,
            gene_based_header_schema,
            "gene_based",
            config_common.read_chunk_size,
        )
        return TimedJSONResponse(
            rows, request.url, start_time, headers=columns_header(header)
        )
    except NotFoundException as e:
        raise HTTPException(status_code=404, detail=str(e))
    except Exception as e:
        logger.error(
            f"Error getting gene burden results for {phenotype_or_study} from {resource}: {e}"
        )
        raise HTTPException(status_code=500, detail="Error streaming gene burden data")
