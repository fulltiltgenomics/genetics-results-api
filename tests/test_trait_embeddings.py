"""Tests of GET /api/v1/trait_search and POST /api/v1/trait_similarity and their release handling.

Two lanes. The offline tests build a small release in a temp directory, in the layout
genetics-results-munge scripts/build_trait_embeddings.py writes, with a stand-in for the ONNX
model: a bag-of-words embedder, so that names sharing words are similar and the expected order
of a result can be read off the names. GCS reads are replaced by local ones and the handlers
are invoked directly. The integration tests (the ones taking `server_url`) run against the
real release and model, and skip on a deployment that names no release pointer.
"""

import asyncio
import hashlib
import io
import json
import threading
from pathlib import Path
from types import SimpleNamespace

import numpy as np
import pytest
import requests
from fastapi import FastAPI, HTTPException
from pydantic import ValidationError

import app.config.trait_embeddings as config
from app import server
from app.core.responses import (
    COLUMNS_HEADER,
    DATASET_VERSION_HEADER,
    EMBEDDING_MODEL_HEADER,
)
from app.routers.trait_embeddings import (
    TraitSimilarityRequest,
    trait_search,
    trait_similarity,
)
from app.services import config_util, gcloud_tabix_base
from app.services import trait_embeddings as svc
from app.services.data_access_cell_type_expression import ReleaseUnavailable
from app.services.trait_embeddings import TraitEmbeddingAccess, normalise

POINTER = "gs://test-bucket/trait_embeddings/releases/CURRENT"
SEARCH_ROUTE, SIMILARITY_ROUTE = "/api/v1/trait_search", "/api/v1/trait_similarity"
DIM = 64

TRAITS = [
    ("finngen", "K11_IBD_STRICT", "Inflammatory bowel disease, strict", "binary"),
    ("finngen", "K11_UC_STRICT", "Ulcerative colitis, strict", "binary"),
    ("finngen", "K11_CD_STRICT", "Crohn disease, strict", "binary"),
    ("finngen", "HEIGHT_IRN", "Height", "quantitative"),
    ("ukbb", "IBD", "Inflammatory bowel disease", "binary"),
    ("ukbb", "50", "Height", "quantitative"),
    ("ukbb", "LDL", "LDL_cholesterol", "quantitative"),
    ("open_targets", "GCST1", "Inflammatory bowel disease", ""),
]


class FakeEmbedder:
    """Unit vector of a text: the sum of one fixed random vector per lower-cased word."""

    def __init__(self, salt: str = ""):
        self.salt = salt
        self.calls: list[list[str]] = []
        self.threads: set[str] = set()

    def _word(self, word: str) -> np.ndarray:
        seed = int.from_bytes(hashlib.sha256((self.salt + word).encode()).digest()[:8], "big")
        return np.random.default_rng(seed).standard_normal(DIM)

    def embed(self, texts: list[str]) -> np.ndarray:
        self.calls.append(list(texts))
        self.threads.add(threading.current_thread().name)
        out = np.array([sum(self._word(w.strip(",")) for w in t.lower().split()) for t in texts])
        return (out / np.linalg.norm(out, axis=1, keepdims=True)).astype(np.float32)


def build_release(root: Path, name: str, traits=TRAITS, model: bytes = b"model-1", salt: str = "") -> str:
    """Write a release under `root/name` the way the builder does; returns its gs:// uri."""
    rel = root / name
    (rel / "model").mkdir(parents=True)
    names = sorted({normalise(t[2]) for t in traits})
    index = {n: i for i, n in enumerate(names)}
    (rel / "traits.tsv").write_text(
        "\t".join(config.traits_file_columns) + "\n"
        + "".join("\t".join([*t, str(index[normalise(t[2])])]) + "\n" for t in traits)
    )
    (rel / "names.tsv").write_text(
        "name_index\tname\n" + "".join(f"{i}\t{n}\n" for i, n in enumerate(names))
    )
    buffer = io.BytesIO()
    np.save(buffer, FakeEmbedder(salt).embed(names).astype(np.float16))
    (rel / "vectors.f16.npy").write_bytes(buffer.getvalue())
    tokenizer = b"{}"
    (rel / "model" / "model.onnx").write_bytes(model)
    (rel / "model" / "tokenizer.json").write_bytes(tokenizer)
    (rel / "manifest.json").write_text(json.dumps({
        "release": name,
        "model": {
            "id": "test/model", "revision": "abc123", "pooling": "cls", "max_tokens": 512,
            "model_sha256": hashlib.sha256(model).hexdigest(),
            "tokenizer_sha256": hashlib.sha256(tokenizer).hexdigest(),
        },
        "dim": DIM,
        "normalisation": {"version": 1},
    }))
    return f"gs://test-bucket/trait_embeddings/releases/{name}"


def pointer_bytes(name: str, uri: str) -> bytes:
    return json.dumps({"release": name, "uri": uri + "/", "written_at": "2026-11-27T00:00:00+00:00"}).encode()


class FakeGcs:
    def __init__(self, root: Path):
        self.root = root
        self.pointer: bytes | Exception = FileNotFoundError("no pointer")

    async def fetch_full(self, gs_path: str) -> bytes:
        if gs_path == POINTER:
            if isinstance(self.pointer, Exception):
                raise self.pointer
            return self.pointer
        return (self.root / gs_path.split("/releases/", 1)[1]).read_bytes()


@pytest.fixture
def embedders(monkeypatch):
    """Every embedder the service constructs, newest last; the model bytes pick the salt, so a
    release whose model file was swapped no longer reproduces its vectors."""
    made: list[FakeEmbedder] = []

    def load(model: bytes, tokenizer: bytes, max_tokens: int) -> FakeEmbedder:
        made.append(FakeEmbedder("" if model == b"model-1" else model.decode()))
        return made[-1]

    monkeypatch.setattr(svc, "load_embedder", load)
    return made


@pytest.fixture
def gcs(monkeypatch, tmp_path):
    monkeypatch.setattr(gcloud_tabix_base, "ensure_gcs_token", lambda: None)
    return FakeGcs(tmp_path)


@pytest.fixture
def access(monkeypatch, gcs, embedders):
    monkeypatch.setattr(config, "release_pointer", POINTER)
    a = TraitEmbeddingAccess()
    monkeypatch.setattr(a, "_fetch_full", gcs.fetch_full)
    return a


@pytest.fixture
def loaded(access, gcs, tmp_path):
    gcs.pointer = pointer_bytes("r1", build_release(tmp_path, "r1"))
    assert asyncio.run(access.refresh()) is True
    return access


def search(access, q=None, resource=None, phenotype=None, resources=None, limit=20,
           min_similarity=0.0, format="json"):
    request = SimpleNamespace(url="http://test/api/v1/trait_search")
    return asyncio.run(
        trait_search(request, q, resource, phenotype, resources, limit, min_similarity, format, access)
    )


def similarity(access, query, candidates):
    request = SimpleNamespace(url="http://test/api/v1/trait_similarity")
    body = TraitSimilarityRequest(query=query, candidates=candidates)
    return asyncio.run(trait_similarity(request, body, access))


def rows(response) -> list[dict]:
    return json.loads(response.body)


class TestSearch:
    def test_text_query_ranks_best_first_with_declared_columns(self, loaded):
        response = search(loaded, q="inflammatory bowel disease")
        result = rows(response)
        assert response.headers[COLUMNS_HEADER] == ",".join(config.search_columns)
        assert [list(r) for r in result] == [config.search_columns] * len(result)
        similarities = [r["similarity"] for r in result]
        assert similarities == sorted(similarities, reverse=True)
        assert all(s == round(s, 4) for s in similarities)
        # the bag-of-words stand-in ignores case, so the two traits named exactly this lead
        assert [(r["resource"], r["phenotype_code"]) for r in result[:2]] == [
            ("ukbb", "IBD"), ("open_targets", "GCST1"),
        ]
        assert result[2]["phenotype_code"] == "K11_IBD_STRICT"

    def test_a_name_served_by_two_resources_is_two_rows(self, loaded):
        result = rows(search(loaded, q="Height", min_similarity=0.99))
        assert [(r["resource"], r["phenotype_code"], r["similarity"]) for r in result] == [
            ("finngen", "HEIGHT_IRN", 1.0), ("ukbb", "50", 1.0),
        ]

    def test_response_names_the_release_and_the_model(self, loaded):
        for format in ("json", "tsv"):
            response = search(loaded, q="Height", format=format)
            assert response.headers[DATASET_VERSION_HEADER] == "r1"
            assert response.headers[EMBEDDING_MODEL_HEADER] == "test/model@abc123"

    def test_tsv_has_the_same_rows_as_json(self, loaded):
        async def body(response):
            return b"".join([chunk async for chunk in response.body_iterator]).decode()

        text = asyncio.run(body(search(loaded, q="colitis", format="tsv")))
        header, *lines = text.rstrip("\n").split("\n")
        assert header.split("\t") == config.search_columns
        expected = rows(search(loaded, q="colitis"))
        assert [l.split("\t") for l in lines] == [[str(v) for v in r.values()] for r in expected]

    def test_search_by_trait_uses_its_stored_vector_and_leaves_it_out(self, loaded, embedders):
        result = rows(search(loaded, resource="finngen", phenotype="HEIGHT_IRN"))
        assert (result[0]["resource"], result[0]["phenotype_code"], result[0]["similarity"]) == ("ukbb", "50", 1.0)
        assert ("finngen", "HEIGHT_IRN") not in {(r["resource"], r["phenotype_code"]) for r in result}
        # only the load-time self-check ever ran the model
        assert len(embedders[-1].calls) == 1

    def test_unindexed_trait_is_404_with_the_columns(self, loaded):
        with pytest.raises(HTTPException) as exc:
            search(loaded, resource="finngen", phenotype="NOPE")
        assert exc.value.status_code == 404
        assert exc.value.headers[COLUMNS_HEADER] == ",".join(config.search_columns)

    @pytest.mark.parametrize("kwargs", [
        {},
        {"q": "Height", "resource": "finngen", "phenotype": "HEIGHT_IRN"},
        {"resource": "finngen"},
        {"phenotype": "HEIGHT_IRN"},
        {"q": "Height", "phenotype": "HEIGHT_IRN"},
        {"q": " _ "},
    ])
    def test_exactly_one_kind_of_query_is_required(self, loaded, kwargs):
        with pytest.raises(HTTPException) as exc:
            search(loaded, **kwargs)
        assert exc.value.status_code == 422

    def test_resources_filter_limit_and_min_similarity(self, loaded):
        only = rows(search(loaded, q="inflammatory bowel disease", resources="finngen, open_targets"))
        assert {r["resource"] for r in only} == {"finngen", "open_targets"}
        assert len(rows(search(loaded, q="inflammatory bowel disease", limit=2))) == 2
        assert rows(search(loaded, q="inflammatory bowel disease", min_similarity=0.999)) == [
            r for r in rows(search(loaded, q="inflammatory bowel disease")) if r["similarity"] >= 0.999
        ]

    def test_no_hit_is_an_empty_200_that_still_carries_the_columns(self, loaded):
        response = search(loaded, q="zzz", min_similarity=1.0)
        assert rows(response) == []
        assert response.headers[COLUMNS_HEADER] == ",".join(config.search_columns)

    @pytest.mark.parametrize("resources", ["nosuch", "finngen,nosuch", " , "])
    def test_a_resource_with_no_indexed_traits_is_refused(self, loaded, resources):
        with pytest.raises(HTTPException) as exc:
            search(loaded, q="Height", resources=resources)
        assert exc.value.status_code == 422


class TestSimilarity:
    def test_candidates_come_back_in_order_with_declared_columns(self, loaded):
        candidates = ["Height", "Ulcerative colitis", "Inflammatory bowel disease", "Height"]
        response = similarity(loaded, "Inflammatory bowel disease, strict", candidates)
        result = rows(response)
        assert [r["candidate"] for r in result] == candidates
        assert response.headers[COLUMNS_HEADER] == ",".join(config.similarity_columns)
        assert response.headers[DATASET_VERSION_HEADER] == "r1"
        assert response.headers[EMBEDDING_MODEL_HEADER] == "test/model@abc123"
        by_name = {r["candidate"]: r["similarity"] for r in result}
        assert by_name["Inflammatory bowel disease"] > by_name["Ulcerative colitis"] > by_name["Height"]
        assert all(s == round(s, 4) for s in by_name.values())

    def test_indexed_names_are_not_embedded_and_others_only_once(self, loaded, embedders):
        embedder = embedders[-1]
        del embedder.calls[:]
        similarity(loaded, "Height", ["Inflammatory bowel disease", "LDL cholesterol", "LDL_cholesterol"])
        assert embedder.calls == []
        similarity(loaded, "Height", ["Burden of rare variants", "burden  of_rare variants", "Height"])
        assert sorted(sum(embedder.calls, [])) == ["Burden of rare variants", "burden of rare variants"]
        del embedder.calls[:]
        similarity(loaded, "Burden of rare variants", ["Height"])
        assert embedder.calls == []

    def test_inference_runs_off_the_event_loop_in_batches(self, loaded, embedders, monkeypatch):
        monkeypatch.setattr(config, "INFERENCE_BATCH_SIZE", 2)
        embedder = embedders[-1]
        embedder.threads.clear()
        del embedder.calls[:]
        similarity(loaded, "Height", [f"novel trait {i}" for i in range(5)])
        assert [len(c) for c in embedder.calls] == [2, 2, 1]
        assert all(t.startswith("trait-embed") for t in embedder.threads)

    def test_cache_is_bounded(self, loaded, monkeypatch):
        monkeypatch.setattr(config, "EMBED_CACHE_SIZE", 3)
        similarity(loaded, "Height", [f"novel trait {i}" for i in range(10)])
        assert len(loaded.release._cache) == 3

    @pytest.mark.parametrize("body", [
        {"query": "Height", "candidates": ["x"] * (config.MAX_CANDIDATES + 1)},
        {"query": "Height", "candidates": []},
        {"query": "Height", "candidates": ["x" * (config.MAX_TEXT_CHARS + 1)]},
        {"query": "x" * (config.MAX_TEXT_CHARS + 1), "candidates": ["Height"]},
        {"query": "", "candidates": ["Height"]},
        {"query": "Height", "candidates": [""]},
        {"query": "Height"},
    ])
    def test_body_bounds_are_part_of_the_request_model(self, body):
        # FastAPI answers 422 for a body the model refuses
        with pytest.raises(ValidationError):
            TraitSimilarityRequest(**body)

    def test_text_that_normalises_to_nothing_is_422(self, loaded):
        with pytest.raises(HTTPException) as exc:
            similarity(loaded, "Height", ["Height", "__ _"])
        assert exc.value.status_code == 422


class TestRelease:
    def test_no_release_is_503(self, access):
        asyncio.run(access.warm_all())
        with pytest.raises(ReleaseUnavailable):
            access.release
        with pytest.raises(HTTPException) as exc:
            search(access, q="Height")
        assert exc.value.status_code == 503
        asyncio.run(access.cleanup())

    def test_pointer_change_swaps_the_release(self, loaded, gcs, tmp_path):
        assert asyncio.run(loaded.refresh()) is False
        extra = TRAITS[:4] + [("finngen", "NEW", "A new trait", "binary")]
        gcs.pointer = pointer_bytes("r2", build_release(tmp_path, "r2", traits=extra))
        assert asyncio.run(loaded.refresh()) is True
        assert loaded.release.name == "r2"
        assert ("finngen", "NEW") in loaded.release.trait_row
        assert ("ukbb", "IBD") not in loaded.release.trait_row

    @pytest.mark.parametrize("breakage", ["pointer", "model_swapped", "vectors_short", "header", "pooling", "name_index"])
    def test_a_release_that_fails_to_load_leaves_the_old_one_serving(self, loaded, gcs, tmp_path, breakage):
        uri = build_release(tmp_path, "r2")
        rel = tmp_path / "r2"
        if breakage == "pointer":
            gcs.pointer = b"not json"
        else:
            gcs.pointer = pointer_bytes("r2", uri)
        if breakage == "model_swapped":
            # sha256 no longer the manifest's
            (rel / "model" / "model.onnx").write_bytes(b"model-2")
        elif breakage == "vectors_short":
            buffer = io.BytesIO()
            np.save(buffer, np.zeros((2, DIM), dtype=np.float16))
            (rel / "vectors.f16.npy").write_bytes(buffer.getvalue())
        elif breakage == "header":
            text = (rel / "traits.tsv").read_text()
            (rel / "traits.tsv").write_text(text.replace("phenotype_string", "phenostring", 1))
        elif breakage == "pooling":
            manifest = json.loads((rel / "manifest.json").read_text())
            manifest["model"]["pooling"] = "mean"
            (rel / "manifest.json").write_text(json.dumps(manifest))
        elif breakage == "name_index":
            text = (rel / "traits.tsv").read_text().rstrip("\n")
            (rel / "traits.tsv").write_text(text[:-1] + "99\n")
        with pytest.raises(Exception):
            asyncio.run(loaded.refresh())
        assert loaded.release.name == "r1"
        assert rows(search(loaded, q="Height"))

    def test_a_model_that_does_not_reproduce_the_vectors_is_refused(self, loaded, gcs, tmp_path):
        # manifest and model file agree, but the vectors were made by another model
        uri = build_release(tmp_path, "r2", model=b"model-2", salt="")
        gcs.pointer = pointer_bytes("r2", uri)
        with pytest.raises(ValueError, match="does not reproduce"):
            asyncio.run(loaded.refresh())
        assert loaded.release.name == "r1"

    def test_refresh_loop_survives_a_failure(self, loaded, gcs, tmp_path, monkeypatch):
        gcs.pointer = b"not json"
        loaded.refresh_seconds = 0.01

        async def run():
            task = asyncio.create_task(loaded._refresh_loop())
            await asyncio.sleep(0.05)
            gcs.pointer = pointer_bytes("r2", build_release(tmp_path, "r2"))
            for _ in range(200):
                if loaded.release.name == "r2":
                    break
                await asyncio.sleep(0.01)
            task.cancel()

        asyncio.run(run())
        assert loaded.release.name == "r2"


class TestProfiles:
    @pytest.mark.parametrize("pointer,registered", [(None, False), (POINTER, True)])
    def test_routes_exist_only_where_a_release_is_named(self, monkeypatch, pointer, registered):
        monkeypatch.setattr(config, "release_pointer", pointer)
        app = FastAPI()
        assert server.include_trait_embeddings(app) is registered
        paths = {getattr(r, "path", None) for r in app.routes}
        assert ({SEARCH_ROUTE, SIMILARITY_ROUTE} <= paths) is registered
        assert not ({SEARCH_ROUTE, SIMILARITY_ROUTE} & paths) or registered

    def test_unconfigured_deployment_neither_loads_nor_polls(self, monkeypatch):
        monkeypatch.setattr(gcloud_tabix_base, "ensure_gcs_token", lambda: None)
        monkeypatch.setattr(config, "release_pointer", None)
        a = TraitEmbeddingAccess()
        asyncio.run(a.warm_all())
        assert a._task is None

    def test_only_the_daly_profile_names_a_pointer(self):
        from app.config.profiles.daly import trait_embeddings as daly
        from app.config.profiles.finngen import trait_embeddings as finngen

        assert daly.release_pointer == "gs://daly-genetics-results/trait_embeddings/releases/CURRENT"
        assert finngen.release_pointer is None

    @pytest.mark.parametrize("profile,env,expected", [
        ("daly", "gs://b/staging/CURRENT", "gs://b/staging/CURRENT"),
        ("daly", "", "gs://daly-genetics-results/trait_embeddings/releases/CURRENT"),
        ("daly", None, "gs://daly-genetics-results/trait_embeddings/releases/CURRENT"),
        ("finngen", "gs://b/staging/CURRENT", "gs://b/staging/CURRENT"),
        ("finngen", "", None),
        ("finngen", None, None),
    ])
    def test_env_overrides_profile_pointer(self, monkeypatch, profile, env, expected):
        import importlib

        from app.config import profile as profile_loader

        monkeypatch.setattr(profile_loader, "CONFIG_PROFILE", profile)
        if env is None:
            monkeypatch.delenv("TRAIT_EMBEDDINGS_RELEASE_POINTER", raising=False)
        else:
            monkeypatch.setenv("TRAIT_EMBEDDINGS_RELEASE_POINTER", env)
        try:
            assert importlib.reload(config).release_pointer == expected
        finally:
            monkeypatch.undo()
            importlib.reload(config)

    @pytest.mark.parametrize("pointer,expected", [(None, False), (POINTER, True)])
    def test_dataset_products_follow_the_pointer(self, monkeypatch, pointer, expected):
        monkeypatch.setattr(config_util, "_trait_embeddings_pointer", pointer)
        assert ("trait_embeddings" in config_util.dataset_products(config.DATASET_ID)) is expected


# ------------------------------------------------------------------ integration lane


@pytest.fixture(scope="module")
def served(server_url):
    """Skip on a deployment that does not register the routes, or has no release loaded yet."""
    schema = requests.get(f"{server_url}/api/v1/openapi.json", timeout=30)
    assert schema.status_code == 200
    if SEARCH_ROUTE not in schema.json()["paths"]:
        pytest.skip("this deployment names no trait embedding release pointer")
    probe = requests.get(f"{server_url}{SEARCH_ROUTE}", params={"q": "height", "limit": 1}, timeout=120)
    if probe.status_code == 503:
        pytest.skip("no trait embedding release is loaded on this deployment")
    return server_url


class TestServed:
    def test_search_finds_the_disease_by_a_paraphrase(self, served):
        response = requests.get(
            f"{served}{SEARCH_ROUTE}",
            params={"q": "inflammatory bowel disease", "limit": 20, "format": "json"},
            timeout=120,
        )
        assert response.status_code == 200
        assert response.headers[COLUMNS_HEADER] == ",".join(config.search_columns)
        assert response.headers[DATASET_VERSION_HEADER]
        assert response.headers[EMBEDDING_MODEL_HEADER]
        result = response.json()
        assert len(result) == 20
        assert [r["similarity"] for r in result] == sorted((r["similarity"] for r in result), reverse=True)
        assert all("bowel" in r["phenotype_string"].lower() or "ibd" in r["phenotype_string"].lower()
                   for r in result[:5])

    def test_search_by_trait_and_tsv(self, served):
        top = requests.get(
            f"{served}{SEARCH_ROUTE}", params={"q": "LDL cholesterol", "limit": 1, "format": "json"}, timeout=120
        ).json()[0]
        response = requests.get(
            f"{served}{SEARCH_ROUTE}",
            params={"resource": top["resource"], "phenotype": top["phenotype_code"], "limit": 5},
            timeout=120,
        )
        assert response.status_code == 200
        header, *lines = response.text.rstrip("\n").split("\n")
        assert header.split("\t") == config.search_columns
        assert len(lines) == 5
        assert [top["resource"], top["phenotype_code"]] not in [l.split("\t")[:2] for l in lines]

    def test_similarity_separates_related_from_unrelated(self, served):
        candidates = ["Ulcerative colitis", "Crohn's disease", "Height", "a trait name nobody indexed 12345"]
        response = requests.post(
            f"{served}{SIMILARITY_ROUTE}",
            json={"query": "Inflammatory bowel disease", "candidates": candidates},
            timeout=120,
        )
        assert response.status_code == 200
        result = response.json()
        assert [r["candidate"] for r in result] == candidates
        score = {r["candidate"]: r["similarity"] for r in result}
        assert min(score["Ulcerative colitis"], score["Crohn's disease"]) > score["Height"]

    @pytest.mark.parametrize("body", [
        {"query": "Height", "candidates": ["x"] * (config.MAX_CANDIDATES + 1)},
        {"query": "Height", "candidates": ["x" * (config.MAX_TEXT_CHARS + 1)]},
        {"query": "Height"},
    ])
    def test_similarity_bounds_are_422(self, served, body):
        assert requests.post(f"{served}{SIMILARITY_ROUTE}", json=body, timeout=60).status_code == 422

    def test_undeclared_query_param_is_422(self, served):
        for method, url in (("get", SEARCH_ROUTE), ("post", SIMILARITY_ROUTE)):
            response = requests.request(
                method, f"{served}{url}", params={"q": "height", "nope": "1"},
                json={"query": "Height", "candidates": ["Height"]}, timeout=60,
            )
            assert response.status_code == 422
