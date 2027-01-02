# Tests

`uv run pytest` runs `tests/local`, the tests of the `rupe` package: invented pages, files and registers, no network.

`tests/test_*.py` and `tests/fixtures/` belong to the legacy `pipeline/` and are not run: `python -m unittest discover -s tests`, with `requirements.txt` installed.
