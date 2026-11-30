"""
Trait-name embeddings: configuration.

A release (genetics-results-munge `scripts/build_trait_embeddings.py`) holds one L2-normalised
vector per distinct trait name the API serves metadata for, the trait table that points into
them, and the exact ONNX model and tokenizer that produced them. `/trait_search` ranks the
indexed traits against a query and `/trait_similarity` scores arbitrary strings against one.

The profile names only the release POINTER; the release directory it locates changes under a
running server (see app.services.trait_embeddings).
"""

import os

from app.config.profile import load_profile_module

# the entry in genetics-results-suite's configs/datasets.yaml that describes the release
DATASET_ID = "trait_name_embeddings"

TRAITS_FILE = "traits.tsv"
NAMES_FILE = "names.tsv"
VECTORS_FILE = "vectors.f16.npy"
MODEL_FILE = "model/model.onnx"
TOKENIZER_FILE = "model/tokenizer.json"
MANIFEST_FILE = "manifest.json"

# traits.tsv as the builder writes it; a release whose header differs is refused
traits_file_columns = ["resource", "phenotype_code", "phenotype_string", "trait_type", "name_index"]

SIMILARITY_COLUMN = "similarity"
SIMILARITY_DECIMALS = 4

# /trait_search: the trait columns of the file, then the cosine to the query
search_header_schema: dict[str, type] = {
    "resource": str,
    "phenotype_code": str,
    "phenotype_string": str,
    "trait_type": str,
    SIMILARITY_COLUMN: float,
}
search_columns = list(search_header_schema)

SEARCH_DEFAULT_LIMIT = 20
SEARCH_MAX_LIMIT = 1000

# /trait_similarity. Uncached candidates cost one model forward pass each (tens per second on
# one core), so the count is what bounds a request's CPU time; the length cap is far above any
# trait name served today and keeps one request from being a few hundred full-length passes
MAX_CANDIDATES = 500
MAX_TEXT_CHARS = 500

# strings embedded at request time, kept per release (a new release may carry a new model)
EMBED_CACHE_SIZE = 20_000
INFERENCE_BATCH_SIZE = 32
# intra-op threads of the one inference session. Inference runs on a single worker thread, so
# this is also the most cores embedding can take from the request path at any moment
INFERENCE_THREADS = int(os.environ.get("TRAIT_EMBEDDINGS_INFERENCE_THREADS") or 2)

_profile = load_profile_module("trait_embeddings")
# gs:// URI of the release pointer object; None where the deployment has no such data, which
# also leaves both routes unregistered (`include_trait_embeddings` in app/server.py). The env
# override lets a second cluster of the same profile read its own release; empty counts as unset.
release_pointer: str | None = os.environ.get("TRAIT_EMBEDDINGS_RELEASE_POINTER") or _profile.release_pointer
refresh_seconds: int = _profile.refresh_seconds

# /trait_similarity: one object per candidate, in the request's order
similarity_columns = ["candidate", SIMILARITY_COLUMN]
