import io
import tarfile
import zipfile

import pytest

import intake
from intake.readers import datatypes, readers


@pytest.mark.parametrize("archive_name", ["archive.zip", "archive.parquet"])
@pytest.mark.parametrize(
    "member, payload, expected, unexpected",
    [
        ("table.csv", b"value\n1\n2\n", datatypes.CSV, datatypes.Parquet),
        ("nested/settings.toml", b'key = "value"\n', datatypes.TOML, datatypes.Parquet),
    ],
)
def test_recommend_zip_member_filetype(
    tmp_path, archive_name, member, payload, expected, unexpected
):
    archive = tmp_path / archive_name
    with zipfile.ZipFile(archive, "w") as z:
        z.writestr(member, payload)
    url = f"zip://{member}::{archive}"

    recommended = datatypes.recommend(url, head=True)
    assert recommended[0] is expected
    assert unexpected not in recommended


@pytest.mark.parametrize("archive_name", ["archive.zip", "archive.parquet"])
def test_recommend_zip_csv_reader(tmp_path, monkeypatch, archive_name):
    pd = pytest.importorskip("pandas")
    archive = tmp_path / archive_name
    with zipfile.ZipFile(archive, "w") as z:
        z.writestr("table.csv", "value\n1\n2\n")
    url = f"zip://table.csv::{archive}"
    storage_options = {"zip": {"mode": "r"}}
    calls = []
    read_csv = pd.read_csv

    def recording_read_csv(**kwargs):
        calls.append(kwargs)
        return read_csv(**kwargs)

    monkeypatch.setattr(pd, "read_csv", recording_read_csv)
    datatype = intake.recommend(url, storage_options=storage_options)[0]
    assert datatype is datatypes.CSV
    reader = datatype(url, storage_options=storage_options).to_reader(outtype="pandas:DataFrame")
    assert isinstance(reader, readers.PandasCSV)
    assert reader.data.url == url
    assert reader.data.storage_options is storage_options
    assert reader.read()["value"].tolist() == [1, 2]
    assert calls == [{"filepath_or_buffer": url, "storage_options": storage_options}]
    assert calls[0]["storage_options"] is storage_options
    assert storage_options == {"zip": {"mode": "r"}}


def test_zip_member_does_not_match_service_url(tmp_path):
    archive = tmp_path / "archive.zip"
    member = "https://fixture.test/table.csv"
    with zipfile.ZipFile(archive, "w") as z:
        z.writestr(member, "value\n1\n2\n")

    recommended = datatypes.recommend(f"zip://{member}::{archive}")
    assert recommended[0] is datatypes.CSV
    assert datatypes.CatalogAPI not in recommended
    assert datatypes.TiledService not in recommended


def test_zip_member_failed_head_matches_leftmost_chained_component(tmp_path, monkeypatch):
    from fsspec.implementations.zip import ZipFileSystem

    archive = tmp_path / "archive.parquet"
    with zipfile.ZipFile(archive, "w") as z:
        z.writestr("table.csv", "value\n1\n2\n")

    def unavailable(*args, **kwargs):
        raise IOError("Fixture cannot read the member")

    monkeypatch.setattr(ZipFileSystem, "cat_file", unavailable)
    recommended = datatypes.recommend(f"zip://table.csv::{archive}")
    assert recommended[0] is datatypes.CSV
    assert datatypes.Parquet not in recommended


@pytest.mark.parametrize("head", [False, None, b"value\n1\n2\n"])
def test_chained_url_without_sniff_matches_leftmost_component(monkeypatch, head):
    import fsspec

    def unexpected_io(*args, **kwargs):
        pytest.fail("Filename-only inference must not construct a filesystem")

    monkeypatch.setattr(fsspec.core, "url_to_fs", unexpected_io)
    recommended = datatypes.recommend("zip://table.csv::archive.parquet", head=head)
    assert recommended[0] is datatypes.CSV
    assert datatypes.Parquet not in recommended


@pytest.mark.parametrize(
    "url, expected, unexpected",
    [
        ("zip://afile.csv::http://server.com/remote.zip", datatypes.CSV, datatypes.Parquet),
        ("zip://Supp/topo.nc::https://example.com/archive.zip", datatypes.HDF5, datatypes.CSV),
        (
            "tar://dir/table.csv::http://server.com/archive.tar.gz",
            datatypes.CSV,
            datatypes.Parquet,
        ),
        (
            "simplecache::zip://afile.csv::http://server.com/remote.zip",
            datatypes.CSV,
            datatypes.Parquet,
        ),
        ("simplecache::http://server.com/afile.csv", datatypes.CSV, datatypes.Parquet),
        ("zip::http://server.com/archive.parquet", datatypes.Parquet, datatypes.CSV),
        ("zip://::http://server.com/archive.parquet", datatypes.Parquet, datatypes.CSV),
        ("http://[::1]:8000/data.csv", datatypes.CSV, datatypes.Parquet),
        ("simplecache::http://[::1]:8000/data.csv", datatypes.CSV, datatypes.Parquet),
        (
            "zip://afile.csv::http://[::1]:8000/archive.parquet",
            datatypes.CSV,
            datatypes.Parquet,
        ),
    ],
)
def test_recommend_chained_fsspec_urls_filename_only(monkeypatch, url, expected, unexpected):
    import fsspec

    def unexpected_io(*args, **kwargs):
        pytest.fail("Filename-only inference must not construct a filesystem")

    monkeypatch.setattr(fsspec.core, "url_to_fs", unexpected_io)
    recommended = datatypes.recommend(url, head=False)
    assert expected in recommended
    assert unexpected not in recommended


def test_recommend_tar_and_cached_zip_members_with_head(tmp_path):
    tar_archive = tmp_path / "archive.parquet"
    payload = b"value\n1\n2\n"
    with tarfile.open(tar_archive, "w") as t:
        info = tarfile.TarInfo("nested/table.csv")
        info.size = len(payload)
        t.addfile(info, io.BytesIO(payload))

    recommended_tar = datatypes.recommend(f"tar://nested/table.csv::{tar_archive}", head=True)
    assert recommended_tar[0] is datatypes.CSV
    assert datatypes.Parquet not in recommended_tar

    zip_archive = tmp_path / "cached.parquet"
    with zipfile.ZipFile(zip_archive, "w") as z:
        z.writestr("table.csv", payload)

    recommended_cached = datatypes.recommend(
        f"simplecache::zip://table.csv::{zip_archive}", head=True
    )
    assert recommended_cached[0] is datatypes.CSV
    assert datatypes.Parquet not in recommended_cached


def test_recommend_chained_compressed_member_with_contents():
    recommended = datatypes.recommend(
        "zip://table.csv.gz::http://server.com/archive.parquet",
        head=False,
        contents=True,
    )
    assert datatypes.CSV in recommended
    assert datatypes.Parquet not in recommended


def test_chained_member_does_not_match_service_url_without_sniff():
    recommended = datatypes.recommend(
        "zip://https://fixture.test/table.csv::http://server.com/archive.zip",
        head=False,
    )
    assert recommended[0] is datatypes.CSV
    assert datatypes.CatalogAPI not in recommended
    assert datatypes.TiledService not in recommended
