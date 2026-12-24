# -----------------------------------------------------------------------------
# Copyright (c) 2012 - 2018, Anaconda, Inc. and Intake contributors
# All rights reserved.
#
# The full license is in the LICENSE file, distributed with this software.
# -----------------------------------------------------------------------------

import sys
from pathlib import Path

import pytest

from intake.catalog import default
from intake.catalog.base import Catalog


@pytest.mark.filterwarnings("error::DeprecationWarning")
def test_which():
    p = default.which("python")
    assert Path(p).resolve() == Path(sys.executable).resolve()


def test_which_missing(tmp_path, monkeypatch):
    monkeypatch.setenv("PATH", str(tmp_path))
    assert default.which("intake-nonexistent-executable") is None


@pytest.mark.skipif(sys.platform == "win32", reason="Executable bits are POSIX-specific")
def test_which_respects_executable_bit(tmp_path, monkeypatch):
    candidate = tmp_path / "intake-test-executable"
    candidate.touch()
    candidate.chmod(0o600)
    monkeypatch.setenv("PATH", str(tmp_path))
    assert default.which(candidate.name) is None
    candidate.chmod(0o700)
    assert Path(default.which(candidate.name)) == candidate


def test_global_data_dir_without_conda(tmp_path, monkeypatch):
    monkeypatch.delenv(default.VIRTUALENV_VAR, raising=False)
    monkeypatch.delenv(default.CONDA_VAR, raising=False)
    monkeypatch.setenv("PATH", str(tmp_path))
    assert default.global_data_dir() == default.platformdirs.site_data_dir(
        appname="intake", appauthor="intake"
    )


def test_load():
    cat = default.load_user_catalog()
    assert isinstance(cat, Catalog)
    cat = default.load_global_catalog()
    assert isinstance(cat, Catalog)
