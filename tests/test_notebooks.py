import json
from pathlib import Path

import pytest

NB = Path(__file__).resolve().parent.parent / "notebooks"


@pytest.mark.parametrize("name", ["01_bronze.ipynb", "02_silver_incidents.ipynb", "03_gold.ipynb"])
def test_notebook_is_valid_and_compiles(name):
    nb = json.load(open(NB / name))
    assert nb["nbformat"] == 4
    for cell in nb["cells"]:
        if cell["cell_type"] == "code":
            compile("".join(cell["source"]), name, "exec")


def test_setup_cell_uses_delta_and_flat_names():
    nb = json.load(open(NB / "01_bronze.ipynb"))
    setup = "".join(nb["cells"][1]["source"])
    assert 'MEDALLION_FORMAT"] = "delta"' in setup and 'MEDALLION_SEP"] = "_"' in setup


def test_table_naming(monkeypatch):
    import importlib
    from medallion import config
    monkeypatch.setenv("MEDALLION_SEP", "_")
    importlib.reload(config)
    assert config.tname("bronze", "raw_alerts") == "bronze_raw_alerts"
    monkeypatch.delenv("MEDALLION_SEP")
    importlib.reload(config)
    assert config.tname("bronze", "raw_alerts") == "bronze.raw_alerts"
