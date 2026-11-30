"""Trait-name embeddings: a release held in memory and swapped under a running server.

The release directory is located by the same kind of JSON pointer object as the cell-type
expression release, and refreshed the same way: a background loop re-reads the pointer, a
release it newly names is loaded and checked COMPLETELY before it replaces the served one,
and an unreadable pointer or a release that fails to load leaves the old one serving.

A release carries the ONNX model and tokenizer that embedded its names, and query text is
embedded with exactly those files: vectors from two exports of "the same" model are not
comparable closely enough to rank by. Loading therefore ends by re-embedding indexed names
and refusing the release unless the stored vectors come back.

Nothing here blocks the event loop: parsing and session construction run in a worker thread,
the index scan in another, and model inference on a dedicated single-thread executor, one
batch per job so concurrent requests interleave instead of queueing behind the largest.
"""

import asyncio
import hashlib
import io
import json
import logging
import tempfile
from collections import OrderedDict
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from typing import Callable

import numpy as np

import app.config.trait_embeddings as config
from app.services.data_access_cell_type_expression import (
    Pointer,
    ReleaseUnavailable,
    parse_pointer,
)
from app.services.gcloud_tabix_base import GCloudTabixBase

logger = logging.getLogger(__name__)

# what this code can serve; a release recording anything else is refused rather than
# embedded-against under the wrong rule
_POOLING = "cls"
_NORMALISATION_VERSION = 1
# stored vectors are float16 copies of what the model returns, so a faithful model reproduces
# them to ~1e-4; a different export of the same model (int8-quantised) lands near 0.97
_SELF_CHECK_MIN_COSINE = 0.999
_SELF_CHECK_NAMES = 8


def normalise(name: str) -> str:
    """The builder's rule (manifest `normalisation.version` 1): underscores to spaces,
    whitespace collapsed, stripped, case kept."""
    return " ".join(name.replace("_", " ").split())


class Embedder:
    """ONNX Runtime session + tokenizer; `embed` returns L2-normalised float32 CLS vectors."""

    def __init__(self, model: bytes, tokenizer: bytes, max_tokens: int) -> None:
        # imported here so that importing this module (offline test collection, a profile
        # without a pointer) does not load the runtime
        import onnxruntime as ort
        from tokenizers import Tokenizer

        self._tokenizer = Tokenizer.from_str(tokenizer.decode())
        self._tokenizer.enable_truncation(max_length=max_tokens)
        self._tokenizer.enable_padding()
        options = ort.SessionOptions()
        options.intra_op_num_threads = config.INFERENCE_THREADS
        # from a file, not from the bytes: measured on the 416 MiB fp32 model, a session built
        # from bytes leaves the process ~400 MiB larger than one built from a path
        with tempfile.NamedTemporaryFile(suffix=".onnx") as file:
            file.write(model)
            file.flush()
            self._onnx = ort.InferenceSession(file.name, options, providers=["CPUExecutionProvider"])
        self._inputs = {i.name for i in self._onnx.get_inputs()}

    def embed(self, texts: list[str]) -> np.ndarray:
        encoded = self._tokenizer.encode_batch(texts)
        feed = {
            "input_ids": [e.ids for e in encoded],
            "attention_mask": [e.attention_mask for e in encoded],
            "token_type_ids": [e.type_ids for e in encoded],
        }
        feed = {k: np.array(v, dtype=np.int64) for k, v in feed.items() if k in self._inputs}
        cls = self._onnx.run(None, feed)[0][:, 0].astype(np.float32)
        return cls / np.linalg.norm(cls, axis=1, keepdims=True)


def load_embedder(model: bytes, tokenizer: bytes, max_tokens: int) -> Embedder:
    return Embedder(model, tokenizer, max_tokens)


@dataclass
class Release:
    pointer: Pointer
    model: str
    resources: tuple[str, ...]
    # one entry per indexed trait, in traits.tsv order
    trait_resource: np.ndarray  # index into `resources`
    trait_name: np.ndarray  # row of `vectors`
    phenotype_codes: list[str]
    phenotype_strings: list[str]
    trait_types: list[str]
    trait_row: dict[tuple[str, str], int]
    # normalised name -> row of `vectors`
    names: dict[str, int]
    vectors: np.ndarray  # float32, unit rows
    embed: Callable[[list[str]], np.ndarray]
    # normalised text embedded at request time -> vector; touched on the event loop only
    _cache: OrderedDict = field(default_factory=OrderedDict, repr=False)

    @property
    def name(self) -> str:
        return self.pointer.release

    def known(self, key: str) -> np.ndarray | None:
        """The vector of a normalised text if it is indexed or cached."""
        row = self.names.get(key)
        if row is not None:
            return self.vectors[row]
        vector = self._cache.get(key)
        if vector is not None:
            self._cache.move_to_end(key)
        return vector

    def remember(self, key: str, vector: np.ndarray) -> None:
        self._cache[key] = vector
        if len(self._cache) > config.EMBED_CACHE_SIZE:
            self._cache.popitem(last=False)

    def search(
        self,
        vector: np.ndarray,
        resources: list[str] | None,
        limit: int,
        min_similarity: float,
        exclude: int | None = None,
    ) -> list[dict]:
        """The `limit` most similar indexed traits, best first; ties keep traits.tsv order."""
        similarity = (self.vectors @ vector)[self.trait_name]
        keep = similarity >= min_similarity
        if resources is not None:
            wanted = [i for i, r in enumerate(self.resources) if r in set(resources)]
            keep &= np.isin(self.trait_resource, wanted)
        if exclude is not None:
            keep[exclude] = False
        rows = np.flatnonzero(keep)
        rows = rows[np.argsort(-similarity[rows], kind="stable")[:limit]]
        return [
            {
                "resource": self.resources[self.trait_resource[i]],
                "phenotype_code": self.phenotype_codes[i],
                "phenotype_string": self.phenotype_strings[i],
                "trait_type": self.trait_types[i],
                config.SIMILARITY_COLUMN: round(float(similarity[i]), config.SIMILARITY_DECIMALS),
            }
            for i in rows.tolist()
        ]


def _tsv(raw: bytes, header: list[str], what: str) -> list[list[str]]:
    lines = raw.decode().split("\n")
    if lines and lines[-1] == "":
        lines.pop()
    rows = [line.split("\t") for line in lines]
    if not rows or rows[0] != header:
        raise ValueError(f"{what}: header {rows[0] if rows else None} is not the expected {header}")
    if any(len(r) != len(header) for r in rows):
        raise ValueError(f"{what}: a row does not have {len(header)} fields")
    return rows[1:]


def build_release(pointer: Pointer, raw: dict[str, bytes]) -> Release:
    """Parse and check a release's files; raises ValueError for one that must not be served."""
    manifest = json.loads(raw[config.MANIFEST_FILE])
    model = manifest.get("model")
    if not isinstance(model, dict):
        raise ValueError("manifest.json has no 'model'")
    if model.get("pooling") != _POOLING:
        raise ValueError(f"manifest.json: pooling {model.get('pooling')!r} is not {_POOLING!r}")
    version = (manifest.get("normalisation") or {}).get("version")
    if version != _NORMALISATION_VERSION:
        raise ValueError(f"manifest.json: normalisation version {version!r} is not {_NORMALISATION_VERSION}")
    for file, key in ((config.MODEL_FILE, "model_sha256"), (config.TOKENIZER_FILE, "tokenizer_sha256")):
        digest = hashlib.sha256(raw[file]).hexdigest()
        if digest != model.get(key):
            raise ValueError(f"{file}: sha256 {digest} is not the manifest's {model.get(key)}")

    name_rows = _tsv(raw[config.NAMES_FILE], ["name_index", "name"], config.NAMES_FILE)
    if [r[0] for r in name_rows] != [str(i) for i in range(len(name_rows))]:
        raise ValueError(f"{config.NAMES_FILE}: name_index does not count from 0 in file order")
    names = {r[1]: i for i, r in enumerate(name_rows)}
    if len(names) != len(name_rows):
        raise ValueError(f"{config.NAMES_FILE}: repeated names")

    stored = np.load(io.BytesIO(raw[config.VECTORS_FILE]), allow_pickle=False)
    if stored.ndim != 2 or stored.shape != (len(names), manifest.get("dim")):
        raise ValueError(
            f"{config.VECTORS_FILE}: shape {stored.shape} is not ({len(names)} names, dim {manifest.get('dim')})"
        )
    vectors = stored.astype(np.float32)
    # float16 storage leaves norms a hair off 1; cosines are then exact dot products
    vectors /= np.linalg.norm(vectors, axis=1, keepdims=True)

    trait_rows = _tsv(raw[config.TRAITS_FILE], config.traits_file_columns, config.TRAITS_FILE)
    trait_name = np.array([int(r[4]) for r in trait_rows], dtype=np.int32)
    if len(trait_rows) == 0 or trait_name.min() < 0 or trait_name.max() >= len(names):
        raise ValueError(f"{config.TRAITS_FILE}: no traits, or a name_index outside names.tsv")
    resources = tuple(dict.fromkeys(r[0] for r in trait_rows))
    resource_row = {r: i for i, r in enumerate(resources)}
    trait_row = {(r[0], r[1]): i for i, r in enumerate(trait_rows)}
    if len(trait_row) != len(trait_rows):
        raise ValueError(f"{config.TRAITS_FILE}: repeated (resource, phenotype_code)")

    embedder = load_embedder(raw[config.MODEL_FILE], raw[config.TOKENIZER_FILE], model.get("max_tokens") or 512)
    sample = name_rows[:: max(1, len(name_rows) // _SELF_CHECK_NAMES)][:_SELF_CHECK_NAMES]
    cosine = (embedder.embed([r[1] for r in sample]) * vectors[[int(r[0]) for r in sample]]).sum(axis=1)
    if cosine.min() < _SELF_CHECK_MIN_COSINE:
        raise ValueError(
            f"the release's model does not reproduce its own vectors (cosine {cosine.min():.4f} "
            f"for one of {len(sample)} indexed names)"
        )

    return Release(
        pointer=pointer,
        model=f"{model.get('id')}@{model.get('revision')}",
        resources=resources,
        trait_resource=np.array([resource_row[r[0]] for r in trait_rows], dtype=np.int32),
        trait_name=trait_name,
        phenotype_codes=[r[1] for r in trait_rows],
        phenotype_strings=[r[2] for r in trait_rows],
        trait_types=[r[3] for r in trait_rows],
        trait_row=trait_row,
        names=names,
        vectors=vectors,
        embed=embedder.embed,
    )


class TraitEmbeddingAccess(GCloudTabixBase):
    """Serves the current release; `warm_all` loads it and starts the pointer refresh loop."""

    def __init__(self) -> None:
        super().__init__()
        self.pointer_uri: str | None = config.release_pointer
        self.refresh_seconds: int = config.refresh_seconds
        self._release: Release | None = None
        self._task: asyncio.Task | None = None
        self._inference = ThreadPoolExecutor(max_workers=1, thread_name_prefix="trait-embed")

    @property
    def configured(self) -> bool:
        return self.pointer_uri is not None

    @property
    def release(self) -> Release:
        release = self._release
        if release is None:
            raise ReleaseUnavailable("no trait embedding release is loaded")
        return release

    async def warm_all(self) -> None:
        """Load the current release, then keep re-reading the pointer.

        A failure is logged and swallowed like every warm_all, and the loop starts regardless:
        it retries every `refresh_seconds`, the routes answering 503 meanwhile.
        """
        if not self.configured:
            return
        try:
            await self.refresh()
        except Exception as e:
            logger.error(f"trait embeddings: initial release load failed: {e}")
        self._task = asyncio.create_task(self._refresh_loop(), name="trait-embeddings-refresh")

    async def _refresh_loop(self) -> None:
        while True:
            await asyncio.sleep(self.refresh_seconds)
            try:
                await self.refresh()
            except asyncio.CancelledError:
                raise
            except Exception as e:
                kept = self._release.name if self._release else "none"
                logger.error(f"trait embeddings: refresh failed, still serving {kept}: {e}")

    async def refresh(self) -> bool:
        """Switch to the release the pointer names if it is new. True when the served release changed.

        Raises when the pointer is unreadable or the new release does not load; in both cases
        `_release` is untouched. Both releases are in memory until the swap.
        """
        pointer = parse_pointer(await self._fetch_full(self.pointer_uri))
        current = self._release
        if current is not None and current.pointer == pointer:
            return False
        files = (
            config.MANIFEST_FILE, config.TRAITS_FILE, config.NAMES_FILE,
            config.VECTORS_FILE, config.MODEL_FILE, config.TOKENIZER_FILE,
        )
        fetched = await asyncio.gather(*(self._fetch_full(f"{pointer.base}/{f}") for f in files))
        candidate = await asyncio.to_thread(build_release, pointer, dict(zip(files, fetched)))
        self._release = candidate
        logger.info(
            f"trait embeddings: now serving release {pointer.release} ({pointer.uri}): "
            f"{len(candidate.phenotype_codes)} traits, {len(candidate.names)} names, model {candidate.model}"
        )
        return True

    async def vectors_for(self, release: Release, texts: list[str]) -> np.ndarray:
        """One unit vector per text, in order: stored where the normalised text is an indexed
        name, cached where it was embedded before, embedded otherwise."""
        keys = [normalise(t) for t in texts]
        found: dict[str, np.ndarray] = {}
        missing: list[str] = []
        for key in dict.fromkeys(keys):
            vector = release.known(key)
            if vector is None:
                missing.append(key)
            else:
                found[key] = vector
        # similar lengths together: a batch is padded to its longest text
        missing.sort(key=len)
        loop = asyncio.get_running_loop()
        for start in range(0, len(missing), config.INFERENCE_BATCH_SIZE):
            batch = missing[start:start + config.INFERENCE_BATCH_SIZE]
            for key, vector in zip(batch, await loop.run_in_executor(self._inference, release.embed, batch)):
                release.remember(key, vector)
                found[key] = vector
        return np.stack([found[k] for k in keys])

    async def search(
        self,
        release: Release,
        vector: np.ndarray,
        resources: list[str] | None,
        limit: int,
        min_similarity: float,
        exclude: int | None = None,
    ) -> list[dict]:
        return await asyncio.to_thread(release.search, vector, resources, limit, min_similarity, exclude)

    async def cleanup(self):
        await super().cleanup()
        self._inference.shutdown(wait=False, cancel_futures=True)
