# Tests

`uv run pytest` runs `tests/local`, the tests of the `rupe` package: invented pages, files and registers, no network.

`tests/test_*.py` belong to the legacy `pipeline/` and are not run (`tests/local` uses one file of `tests/fixtures/`): `python -m unittest discover -s tests`, with `requirements.txt` installed.
