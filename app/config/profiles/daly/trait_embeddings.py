"""Daly profile: trait-name embeddings.

`releases/CURRENT` is a small JSON object written last by genetics-results-munge
`scripts/build_trait_embeddings.sh --stage`; its `uri` locates the release directory the server
loads. TRAIT_EMBEDDINGS_RELEASE_POINTER overrides it for a cluster that reads its own release.
"""

release_pointer = "gs://daly-genetics-results/trait_embeddings/releases/CURRENT"
refresh_seconds = 900
