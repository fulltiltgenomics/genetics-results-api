"""Tests of GET /api/v1/gene_constraint/{gene}.

Two lanes. The offline tests load a small TSV in the munge's layout from a temp file and call
the handler directly. The integration tests (the ones taking `server_url`) read the real
staged file, and skip on a deployment whose profile names none: the route is absent there.
"""

import asyncio
import json
from types import SimpleNamespace

import polars as pl
import pytest
import requests
from fastapi import FastAPI, HTTPException

import app.config.gene_constraint as config
from app import server
from app.core.exceptions import DataException
from app.core.responses import COLUMNS_HEADER
from app.routers.gene_constraint import get_gene_constraint
from app.services import config_util, startup_checks
from app.services.gene_constraint_data import GeneConstraintData

ROUTE = "/api/v1/gene_constraint/{gene}"

# as genetics-results-munge scripts/munge_gene_constraint.py writes them: floats as gnomAD's
# %.4e text, booleans lowercase, missing values empty. TBCE is one of the symbols the source
# gives to two Ensembl genes; the last row has no symbol at all
ROWS = [
    "PCSK9\tENSG00000169174\tENST00000302118\ttrue\ttrue\t59\t5.8606e+01\t1.0067e+00\t8.1600e-01"
    "\t1.2500e+00\t7\t1.1172e-20\t870\t9.1872e+02\t9.4697e-01\t5.8699e-01\t1.2791e-01\t",
    "SETD2\tENSG00000181555\tENST00000409792\ttrue\ttrue\t\t\t\t\t\t\t\t1200\t1.4000e+03"
    "\t8.5714e-01\t3.1133e+00\t-2.0000e-01\tno_exp_lof,outlier_syn",
    "TBCE\tENSG00000284770\tENST00000642610\ttrue\ttrue\t20\t2.1000e+01\t9.5238e-01\t6.6000e-01"
    "\t1.3900e+00\t7\t1.0000e-09\t300\t2.9000e+02\t1.0345e+00\t-2.0000e-01\t1.0000e-01\t",
    "TBCE\tENSG00000285053\tENST00000647186\tfalse\ttrue\t22\t2.3000e+01\t9.5652e-01\t6.8000e-01"
    "\t1.3700e+00\t\t2.0000e-09\t310\t3.0000e+02\t1.0333e+00\t-2.0000e-01\t1.0000e-01\t",
    "\tENSG00000100101\tENST00000455236\tfalse\ttrue\t3\t4.0000e+00\t7.5000e-01\t3.0000e-01"
    "\t1.6000e+00\t\t1.0000e-03\t40\t4.1000e+01\t9.7561e-01\t1.0000e-01\t0.0000e+00\t",
]


def write_tsv(tmp_path, rows=ROWS, header=None):
    path = tmp_path / "constraint.tsv"
    path.write_text("\t".join(header or config.output_columns) + "\n" + "\n".join(rows) + "\n")
    return str(path)


@pytest.fixture
def data(tmp_path, monkeypatch):
    monkeypatch.setattr(config, "file", write_tsv(tmp_path))
    return GeneConstraintData()


def call(gene, data, format="json"):
    request = SimpleNamespace(url=f"http://test/api/v1/gene_constraint/{gene}")
    return asyncio.run(get_gene_constraint(request, gene, format, data))


def body(response):
    return json.loads(bytes(response.body))


def tsv(response):
    async def read():
        return b"".join([chunk async for chunk in response.body_iterator])

    return asyncio.run(read()).decode()


class TestLookup:
    @pytest.mark.parametrize(
        "gene", ["PCSK9", "pcsk9", "Pcsk9", "ENSG00000169174", "ENSG00000169174.11", "ensg00000169174"]
    )
    def test_symbol_any_case_and_ensg_with_or_without_version_find_the_gene(self, data, gene):
        rows = body(call(gene, data))
        assert [r["gene_id"] for r in rows] == ["ENSG00000169174"]

    def test_a_gene_without_a_symbol_is_found_by_its_id(self, data):
        [row] = body(call("ENSG00000100101", data))
        assert row["gene"] is None

    def test_a_symbol_shared_by_two_ensembl_genes_returns_both(self, data):
        rows = body(call("TBCE", data))
        assert [r["gene_id"] for r in rows] == ["ENSG00000284770", "ENSG00000285053"]
        assert [r["mane_select"] for r in rows] == [True, False]

    @pytest.mark.parametrize("gene", ["NOSUCHGENE", "ENSG00000000000", "ENSG", "PCSK", "ENST00000302118"])
    def test_an_unknown_gene_is_a_404_that_still_advertises_the_columns(self, data, gene):
        with pytest.raises(HTTPException) as e:
            call(gene, data)
        assert e.value.status_code == 404
        assert e.value.headers[COLUMNS_HEADER] == ",".join(config.output_columns)


class TestResponse:
    def test_json_serves_numbers_and_booleans_under_the_declared_columns(self, data):
        response = call("PCSK9", data)
        [row] = body(response)
        assert list(row) == config.output_columns
        assert response.headers[COLUMNS_HEADER] == ",".join(config.output_columns)
        assert row == {
            "gene": "PCSK9", "gene_id": "ENSG00000169174", "transcript": "ENST00000302118",
            "mane_select": True, "canonical": True,
            "lof_obs": 59, "lof_exp": 58.606, "lof_oe": 1.0067, "lof_oe_ci_lower": 0.816,
            "loeuf": 1.25, "loeuf_decile": 7, "pli": 1.1172e-20,
            "mis_obs": 870, "mis_exp": 918.72, "mis_oe": 0.94697, "mis_z": 0.58699,
            "syn_z": 0.12791, "constraint_flags": None,
        }
        for name, kind in config.COLUMN_TYPES.items():
            assert row[name] is None or type(row[name]) is kind, name

    def test_a_metric_gnomad_did_not_compute_is_null_and_the_flags_say_why(self, data):
        [row] = body(call("SETD2", data))
        assert row["loeuf"] is None and row["lof_obs"] is None and row["pli"] is None
        assert row["mis_z"] == 3.1133
        assert row["constraint_flags"] == "no_exp_lof,outlier_syn"

    def test_tsv_has_the_declared_header_and_one_line_per_gene(self, data):
        lines = tsv(call("SETD2", data, "tsv")).splitlines()
        assert lines[0].split("\t") == config.output_columns
        assert len(lines) == 2
        fields = lines[1].split("\t")
        assert len(fields) == len(config.output_columns)
        assert fields[config.output_columns.index("loeuf")] == ""
        assert fields[config.output_columns.index("mane_select")] == "true"


class TestLoad:
    def test_the_service_serves_exactly_the_declared_columns(self, data):
        assert data.data.columns == config.output_columns
        assert data.get("PCSK9").columns == config.output_columns

    def test_a_file_missing_a_declared_column_fails_the_load(self, tmp_path, monkeypatch):
        header = [c for c in config.output_columns if c != "loeuf"]
        rows = ["\t".join("1" for _ in header)]
        monkeypatch.setattr(config, "file", write_tsv(tmp_path, rows, header))
        with pytest.raises(DataException):
            GeneConstraintData()

    @pytest.mark.parametrize("column,value", [("loeuf", "high"), ("lof_obs", "5.5"), ("canonical", "True")])
    def test_a_value_that_is_not_of_its_declared_type_fails_the_load(
        self, tmp_path, monkeypatch, column, value
    ):
        fields = ROWS[0].split("\t")
        fields[config.output_columns.index(column)] = value
        monkeypatch.setattr(config, "file", write_tsv(tmp_path, ["\t".join(fields)]))
        with pytest.raises(DataException):
            GeneConstraintData()

    def test_without_a_file_the_service_is_empty_and_reads_nothing(self, monkeypatch):
        monkeypatch.setattr(config, "file", None)
        empty = GeneConstraintData()
        assert empty.data.columns == config.output_columns
        assert empty.get("PCSK9").is_empty()


class TestWiring:
    @pytest.mark.parametrize("file,registered", [(None, False), ("gs://b/constraint.tsv", True)])
    def test_the_route_exists_only_where_a_file_is_named(self, monkeypatch, file, registered):
        monkeypatch.setattr(config, "file", file)
        app = FastAPI()
        assert server.include_gene_constraint(app) is registered
        assert (ROUTE in [r.path for r in app.routes]) is registered
        assert (ROUTE in app.openapi()["paths"]) is registered

    @pytest.mark.parametrize("file", [None, "gs://b/constraint.tsv"])
    def test_startup_checks_the_file_where_one_is_named(self, monkeypatch, file):
        monkeypatch.setattr(config, "file", file)
        assert dict(startup_checks._collect_mapping_files()).get("gene_constraint:file") == file

    @pytest.mark.parametrize("file,expected", [(None, False), ("gs://b/constraint.tsv", True)])
    def test_the_registry_entry_is_given_the_product_only_where_served(self, monkeypatch, file, expected):
        monkeypatch.setattr(config_util, "_gene_constraint_file", file)
        assert ("gene_constraint" in config_util.dataset_products(config.DATASET_ID)) is expected

    def test_only_the_daly_profile_names_a_file(self):
        from app.config.profiles.daly import gene_constraint as daly
        from app.config.profiles.finngen import gene_constraint as finngen

        assert daly.file.startswith("gs://daly-genetics-results/")
        assert finngen.file is None

    def test_the_declared_types_are_ones_the_loader_can_cast(self):
        from app.services.gene_constraint_data import _typed

        frame = _typed(pl.DataFrame(schema=dict.fromkeys(config.output_columns, pl.String)))
        assert frame.columns == config.output_columns


# ------------------------------------------------------------------ integration lane


@pytest.fixture(scope="module")
def served(server_url):
    """Skip on a deployment that does not register the route (a profile with no file)."""
    schema = requests.get(f"{server_url}/api/v1/openapi.json", timeout=30)
    assert schema.status_code == 200
    if ROUTE not in schema.json()["paths"]:
        pytest.skip("this deployment's profile names no gene constraint file")
    return server_url


def fetch(served, gene, **params):
    return requests.get(f"{served}/api/v1/gene_constraint/{gene}", params=params, timeout=30)


class TestServed:
    @pytest.mark.parametrize("gene,gene_id", [("PCSK9", "ENSG00000169174"), ("NOD2", "ENSG00000167207")])
    def test_json_is_one_typed_row_per_gene(self, served, gene, gene_id):
        response = fetch(served, gene, format="json")
        assert response.status_code == 200
        assert response.headers[COLUMNS_HEADER] == ",".join(config.output_columns)
        [row] = response.json()
        assert list(row) == config.output_columns
        assert (row["gene"], row["gene_id"]) == (gene, gene_id)
        assert row["mane_select"] is True
        assert isinstance(row["lof_obs"], int) and isinstance(row["loeuf"], float)
        assert 0 <= row["loeuf_decile"] <= 9
        assert row["lof_oe_ci_lower"] <= row["lof_oe"] <= row["loeuf"]

    def test_tsv_is_the_default_format(self, served):
        response = fetch(served, "PCSK9")
        assert response.status_code == 200
        assert "text/tab-separated-values" in response.headers["content-type"]
        lines = response.text.splitlines()
        assert lines[0].split("\t") == config.output_columns
        assert len(lines) == 2
        assert lines[1].split("\t")[:3] == ["PCSK9", "ENSG00000169174", "ENST00000302118"]

    @pytest.mark.parametrize("gene", ["pcsk9", "ENSG00000169174", "ENSG00000169174.11", "ensg00000169174"])
    def test_lowercase_and_ensg_ids_resolve_to_the_same_row(self, served, gene):
        assert fetch(served, gene, format="json").json() == fetch(served, "PCSK9", format="json").json()

    @pytest.mark.parametrize("format", ["tsv", "json"])
    def test_an_unknown_gene_is_a_404_with_the_columns_header(self, served, format):
        response = fetch(served, "NOSUCHGENE", format=format)
        assert response.status_code == 404
        assert response.headers[COLUMNS_HEADER] == ",".join(config.output_columns)

    def test_an_x_linked_gene_is_absent_because_the_table_is_autosomal(self, served):
        assert fetch(served, "MECP2", format="json").status_code == 404

    def test_an_undeclared_query_param_is_rejected(self, served):
        assert fetch(served, "PCSK9", format="json", limit=1).status_code == 422

    def test_an_unsupported_format_is_rejected(self, served):
        assert fetch(served, "PCSK9", format="xml").status_code == 422

    def test_the_catalogue_lists_the_dataset_with_its_product(self, served):
        response = requests.get(
            f"{served}/api/v1/datasets",
            params={"data_type": "gene_constraint", "include_stats": "false"},
            timeout=60,
        )
        assert response.status_code == 200
        [entry] = response.json()
        assert entry["dataset_id"] == config.DATASET_ID
        assert entry["products"] == {"gene_constraint": True}
