"""Source adapters: one module per site under ``sites/``, shared fetching in ``fetch.py``, and
``registry.source_for(url)`` to pick the adapter for a URL from config. A site without a module
falls back to the old scraper, wrapped in the server app (``apps/server/legacy_source.py``)."""
