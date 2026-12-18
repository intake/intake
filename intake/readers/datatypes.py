"""Enumerates all the sorts of data that Intake knows about"""

from __future__ import annotations

import re
from itertools import chain
from functools import lru_cache as cache
from typing import Any, Optional

import fsspec

from intake import import_name
from intake.readers.utils import Tokenizable, subclasses

# TODO: make "structure" possibilities an enum?


# https://en.wikipedia.org/wiki/List_of_file_signatures


class BaseData(Tokenizable):
    """Prototype dataset definition"""

    mimetypes: str = ""  #: regex, MIME pattern to match
    filepattern: str = ""  #: regex, file URLs to match; empty if relying on magic or contains
    structure: set[str] = set()  #: informational tags for nature of data, e.g., "array"
    magic: set[
        bytes | tuple
    ] = set()  #: binary patterns, usually at the file head; each item identifies this data type
    contains: set[
        str
    ] = set()  #: if using a directory URL, an ls() on that path will contain these things

    def __init__(self, metadata: dict[str, Any] | None = None):
        self.metadata: dict[str, Any] = metadata or {}  # arbitrary information

    @classmethod
    @cache
    def _filepattern(cls):
        return re.compile(cls.filepattern)

    @classmethod
    @cache
    def _mimetypes(cls):
        return re.compile(cls.mimetypes)

    @property
    def possible_readers(self):
        """List of reader classes for this type, grouped by importability"""
        from intake.readers.readers import recommend

        return recommend(self)

    @property
    def possible_outputs(self):
        """Map of importable readers to the expected output class of each"""
        readers = self.possible_readers["importable"]
        return {r: r.output_instance for r in readers}

    def to_reader_cls(
        self,
        type_or_reader=None,
        outtype: tuple[str] | str | None = None,
        reader: tuple[str] | str | type | None = None,
        prefer: list[str] | None = None,
        exclude: list[str] | None = None,
    ):
        """Return the reader *class* best suited for this data instance.

        Parameters
        ----------
        type_or_reader:
            Convenience argument: tried first as *outtype*, then as *reader*.
        outtype:
            Substring pattern(s) matched (case-insensitively) against each
            candidate reader's ``output_instance`` string.
        reader:
            Either a fully-qualified import string (``"pandas:read_csv"``), a
            reader class directly, or a substring pattern matched
            case-insensitively against each candidate reader's qualified name.
        prefer:
            List of substring patterns (case-insensitive).  Matching readers
            are tried *before* non-matching ones when multiple candidates
            satisfy *outtype* or *reader*.  Has no effect when a bare *reader*
            class or exact import string is given.
        exclude:
            List of substring patterns (case-insensitive).  Any reader whose
            class name matches is removed from consideration entirely.
        """
        prefer = prefer or []
        exclude = exclude or []

        def _matches_any(name, patterns):
            nl = name.lower()
            return any(p.lower() in nl for p in patterns)

        def _filter(outputs: dict) -> dict:
            """Apply exclude, then move preferred readers to the front."""
            # Remove excluded readers
            filtered = {
                cls: out for cls, out in outputs.items() if not _matches_any(cls.__name__, exclude)
            }
            if not prefer:
                return filtered
            # Sort: preferred first, then others (stable — preserves insertion order
            # within each group)
            preferred = {
                cls: out for cls, out in filtered.items() if _matches_any(cls.__name__, prefer)
            }
            others = {
                cls: out for cls, out in filtered.items() if not _matches_any(cls.__name__, prefer)
            }
            return {**preferred, **others}

        if type_or_reader:
            try:
                return self.to_reader_cls(outtype=type_or_reader, prefer=prefer, exclude=exclude)
            except ValueError:
                return self.to_reader_cls(reader=type_or_reader, prefer=prefer, exclude=exclude)
        if sum(bool(_) for _ in (type_or_reader, outtype, reader)) > 1:
            raise ValueError
        if isinstance(reader, str):
            # exact match (no lowering)
            try:
                return import_name(reader)
            except (ImportError, ModuleNotFoundError):
                reader = (reader,)
        if isinstance(reader, tuple):
            for cls, out in _filter(self.possible_outputs).items():
                # there shouldn't be many of these
                if any(re.findall(r.lower(), cls.qname().lower()) for r in reader):
                    return cls
        if isinstance(reader, type):
            return reader
        elif outtype:
            if isinstance(outtype, str):
                outtype = (outtype,)
            for reader, out in _filter(self.possible_outputs).items():
                # there shouldn't be many of these
                if out is not None and any(
                    out == _ or re.findall(_.lower(), out.lower()) for _ in outtype
                ):
                    return reader
        if type_or_reader is outtype is reader is None:
            importable = self.possible_readers["importable"]
            # Apply exclude / prefer to the plain list
            filtered = [cls for cls in importable if not _matches_any(cls.__name__, exclude)]
            if prefer:
                preferred = [cls for cls in filtered if _matches_any(cls.__name__, prefer)]
                others = [cls for cls in filtered if not _matches_any(cls.__name__, prefer)]
                filtered = preferred + others
            if not filtered:
                raise ValueError("No reader found after applying prefer/exclude filters")
            return filtered[0]
        raise ValueError("No reader found")

    def to_reader(
        self,
        type_or_reader=None,
        outtype: str | None = None,
        reader: str | None = None,
        prefer: list[str] | None = None,
        exclude: list[str] | None = None,
        **kw,
    ):
        """Find an appropriate reader for this data

        If all Nones are passed, the first importable reader
        will be picked. If there is any selection, you will get ValueError
        on failure.

        See also `.possible_outputs`

        Parameters
        ----------
        type_or_reader: matches either on type or reader name, whichever is found first
        outtype: string to match against the output classes of potential readers
        reader: string to match against the class names of the readers
        prefer:
            List of substring patterns (case-insensitive).  Matching readers
            are tried before non-matching ones when multiple candidates satisfy
            the selection criteria.  Example: ``prefer=["Polars", "Duck"]``.
        exclude:
            List of substring patterns (case-insensitive).  Any reader whose
            class name matches is removed from consideration entirely.
            Example: ``exclude=["Spark", "Ray"]``.
        """
        return self.to_reader_cls(type_or_reader, outtype, reader, prefer=prefer, exclude=exclude)(
            data=self, **kw
        )

    def to_entry(self):
        """Create DataDescription version of this, for placing in a Catalog"""
        from intake.readers.entry import DataDescription

        kw = {k: v for k, v in self.__dict__.items() if not k.startswith("_")}
        kw.pop("metadata")  # this is always passed separately
        return DataDescription(datatype=self.qname(), kwargs=kw, metadata=self.metadata)

    def __repr__(self):
        d = {k: v for k, v in self.__dict__.items() if not k.startswith("_")}
        return f"{type(self).__name__}, {d}"

    def auto_pipeline(
        self,
        outtype: str | tuple[str],
        avoid: list[str] | None = None,
        prefer: list[str] | None = None,
        exclude: list[str] | None = None,
    ):
        """Find a pipeline to transform from this to the given output type

        Parameters
        ----------
        outtype:
            Pattern matched against possible output types / converter names.
        avoid:
            Reader/converter names (substring patterns) to exclude from the
            graph search entirely.
        prefer:
            Substring patterns (case-insensitive) matched against reader class
            names.  Matching readers are tried before others when multiple
            candidates exist.
        exclude:
            Substring patterns (case-insensitive) matched against reader class
            names.  Matching readers are removed from consideration.
        """
        from intake.readers.convert import auto_pipeline

        return auto_pipeline(self, outtype, avoid=avoid, prefer=prefer, exclude=exclude)

    def describe(self):
        return {"data": str(self), "repr": self.auto_pipeline("IPythonDisplay").read()}


class FileData(BaseData):
    """Datatypes loaded from files, local or remote"""

    def __init__(self, url, storage_options: dict | None = None, metadata: dict | None = None):
        self.url = url  #: location of the file(s), should be str or list[str]
        self.storage_options = storage_options  #: kwargs for a backend storage system
        super().__init__(metadata)


class Service(BaseData):
    """Datatypes loaded from some service"""

    def __init__(self, url, options=None, metadata=None):
        self.url = url
        self.options = options or {}
        super().__init__(metadata=metadata)


class Catalog(BaseData):
    """Datatypes that are groupings of other data"""

    structure = {"catalog"}


class PMTiles(FileData):
    """single-file archive format for tiled image data"""

    filepattern = "pmtiles"
    magic = {b"PMTiles"}
    structure = {"image"}


class DuckDB(FileData):
    """Columnar table DB format used exclusively by duckdb"""

    filepattern = "(duck?)db"
    magic = {(8, b"DUCK")}
    structure = {"table"}


class Parquet(FileData):
    """Column-optimized binary format"""

    filepattern = "(parq|parquet)"
    mimetypes = "application/(vnd.apache.parquet|parquet|x-parquet)/"
    structure = {"table", "nested"}
    magic = {b"PAR1"}
    contains = {"_metadata", "parq", "parquet"}  # a directory can be a dataset


class CSV(FileData):
    """Human-readable tabular format, Comma Separated Values"""

    filepattern = "(csv$|txt$|tsv$)"
    mimetypes = "(text/csv|application/csv|application/vnd.ms-excel)"
    structure = {"table"}

    @classmethod
    def _head_ok(cls, head: bytes) -> bool:
        """Return True when *head* is consistent with delimited text.

        This veto is intentionally narrow — it only rejects clearly binary
        content (high proportion of non-printable bytes).  It does **not**
        reject bytes that look like HTML or other text formats, because a
        ``.csv`` URL is authoritative: CSV cells can legally contain ``<html``
        or any other text, and a transport layer might serve an HTML redirect
        page for a URL that is genuinely a CSV file (e.g. HuggingFace).

        The HTML / non-HTML distinction is handled by
        :class:`HTMLFile._head_ok`, which vetoes a MIME or magic match when
        the bytes do not actually look like HTML.
        """
        if not head:
            return True

        # Reject only clearly binary content
        sample = head[:512]
        non_printable = sum(1 for b in sample if b < 9 or (13 < b < 32) or b == 127)
        return non_printable / len(sample) <= 0.10


class CSVPattern(CSV):
    """Specialised version of CSV, with a path containing capturing fields

    Characteristically contains python-style format groups with {..}
    """

    filepattern = ".*[{].*[}].*(csv$|txt$|tsv$)"


class XML(FileData):
    """Extensible Markup Language file"""

    filepattern = "xml[sx]?$"
    mimetypes = "(application|text)/xml"
    structure = {"nested"}
    magic = {b"<?xml "}

    @classmethod
    def _head_ok(cls, head: bytes) -> bool:
        """Return True only when *head* looks like a genuine XML document.

        A valid XML document must start with ``<?xml`` (after stripping an
        optional UTF-8 BOM) or with a ``<`` character introducing an element.
        We additionally require that at least one closing ``>`` exists nearby
        to rule out binary files that happen to start with ``<``.
        """
        if not head:
            return False
        # Strip UTF-8 BOM if present
        stripped = head.lstrip(b"\xef\xbb\xbf").lstrip()
        if not stripped.startswith(b"<"):
            return False
        # Must contain a closing > within the first 4096 bytes — pure binary
        # files that start with < (e.g. some proprietary formats) won't have one.
        return b">" in stripped[:4096]


class THREDDSCatalog(XML):
    """Datasets on a THREDDS server

    Typically used for "environmental data sources".
    See https://www.unidata.ucar.edu/software/tds/
    """

    magic = {(None, b"<xml.*<catalog ")}
    structure = {"catalog"}

    @classmethod
    def _head_ok(cls, head: bytes) -> bool:
        """Return True only when *head* looks like a THREDDS catalog XML document.

        A THREDDS catalog must be an XML document containing a ``<catalog``
        element with the THREDDS namespace URI, or at minimum a ``<catalog``
        tag and one of the characteristic THREDDS child-element names
        (``dataset``, ``service``, ``catalogRef``).
        """
        if not head:
            return False
        if not super()._head_ok(head):
            return False
        # Must contain a <catalog element
        if not re.search(rb"<catalog[\s>]", head):
            return False
        # And at least one characteristic THREDDS child element or namespace
        thredds_markers = (
            b"unidata.ucar.edu/namespaces/thredds",
            b"<dataset",
            b"<service",
            b"<catalogRef",
        )
        return any(m in head for m in thredds_markers)


class PNG(FileData):
    """Portable Network Graphics, common image format"""

    filepattern = "png$"
    structure = {"array", "image"}
    mimetypes = "image/png"
    magic = {b"\x89PNG"}


class JPEG(FileData):
    """Image format with good compression for the internet"""

    filepattern = "jpe?g$"
    structure = {"array", "image"}
    mimetypes = "image/jpeg"
    magic = {b"\xFF\xD8\xFF"}


class WAV(FileData):
    """Waveform/sound file"""

    filepattern = "wav$"
    structure = {"array", "timeseries"}
    mimetypes = "audio/wav"
    magic = {(8, b"WAVE")}


class NetCDF3(FileData):
    """Collection of ND-arrays with coordinates, scientific file format"""

    filepattern = "(netcdf3$|nc3?$)"
    structure = {"array"}
    mimetypes = "application/x-netcdf"
    magic = {b"CDF"}


class HDF5(FileData):
    """Hierarchical tree of ND-arrays, widely used scientific file format"""

    filepattern = "(hdf5?|h4|nc4?)$"  # many others by convention
    structure = {"array", "table", "hierarchy"}
    magic = {b"\x89HDF"}
    mimetypes = "application/x-hdf5?"

    def __init__(
        self,
        url,
        storage_options: dict | None = None,
        path: str = "",
        metadata: dict | None = None,
    ):
        """
        path: if given, points to specific array/group in the hierarchy; with "group.subgroup"
            format
        """
        self.url = url
        self.storage_options = storage_options
        self.path = path
        super().__init__(url=url, storage_options=storage_options, metadata=metadata)


class Zarr(FileData):
    """Cloud optimised, chunked N-dimensional file format"""

    filepattern = "(zarr$)"  # i.e., any directory might be
    structure = {"array", "hierarchy"}
    mimetypes = "application/vnd[+.]zarr"
    contains = {".zarray", ".zgroup", "zarr.json"}

    def __init__(
        self,
        url,
        storage_options: dict | None = None,
        root: str = "",
        metadata: dict | None = None,
    ):
        """
        root: if given, points to specific array/group in the hierarchy
        """
        self.url = url
        self.storage_options = storage_options
        self.root = root
        super().__init__(url=url, storage_options=storage_options, metadata=metadata)


class IcechunkRepo(FileData):
    # NB: this can be considered a special case of zarr stores, but there are
    # more possible operations on a repo; you can also access these using zarr
    # alone and specialised URLs.

    structure = {"array", "hierarchy"}
    contains = {"snapshots"}

    def __init__(
        self,
        url,  # just the storage driver name, i.e., icechunk.*_storage
        # https://icechunk.io/en/latest/quickstart/#create-a-new-icechunk-repository
        # azure, gcs, in_memory, local_filesystem, r2, s3, tigris
        storage_options: dict | None = None,  # kwargs for the store
        root: str = "",  # location in the hierarchy
        ref: str | None = None,  # branch/tag, if not the default
        metadata: dict | None = None,
    ):
        """
        root: if given, points to specific array/group in the hierarchy
        """
        self.url = url
        self.root = root
        self.ref = ref
        self.storage_options = storage_options
        super().__init__(url=url, storage_options=storage_options, metadata=metadata)


class MatlabArray(FileData):
    """A single array in a .mat file"""

    filepattern = "mat$"
    magic = {b"MATLAB"}

    def __init__(self, path, variable=None):
        """If variable is None, takes first non-underscored variable found"""
        self.path = path
        self.variable = variable


class MatrixMarket(FileData):
    """Text format for sparse array"""

    magic = {b"%%MatrixMarket"}


class Excel(FileData):
    """The well-known spreadsheet app's file format"""

    filepattern = "xls[xmb]?"
    structure = {"tabular"}
    mimetypes = "application/.*(excel|xls)"
    magic = {b"\x50\x4B\x03\x04", b"\xD0\xCF\x11\xE0\xA1\xB1\x1A\xE1"}  # will match any office doc


class TIFF(FileData):
    """Image format commonly used for large data"""

    # includes geoTIFF/COG, or split out?
    filepattern = "(tiff?$|cog$)"
    structure = {"array", "image"}
    magic = {b"II*\x00", b"MM\x00*"}
    mimetypes = "image/(geo)?tiff"


class GRIB2(FileData):
    """ "Gridded" file format commonly used in meteo forecasting"""

    filepattern = "gri?b2?$"
    structure = {"array"}
    magic = {b"GRIB"}
    mimetypes = "application/wmo-grib"


class FITS(FileData):
    """Tabular or array data in text/binary format common in astronomy"""

    filepattern = "fits$"  # other conventions too
    structure = {"array", "table"}
    magic = {b"SIMPLE"}
    mimetypes = "(image|application)/fits"


class ASDF(FileData):
    """Advanced Scientific Data Format"""

    filepattern = "asdf$"
    structure = {"array", "table"}
    magic = {b"#ASDF"}


class DICOM(FileData):
    """Imaging data usually from medical scans"""

    filepattern = "(dicom|dcm|ct|mri|DCM)$"  # and others
    structure = {"array", "image"}
    magic = {(128, b"DICM")}
    mimetypes = "application/dicom"


class Nifti(FileData):
    """Medical imaging or volume data file"""

    # https://brainder.org/2012/09/23/the-nifti-file-format/
    filepattern = "(hdr|nii)(\\.gz)?$"
    structure = {"array", "image"}
    magic = {(344, b"\x6E\x69\x31\x00"), (344, b"\x6E\x2B\x31\x00")}


class OpenDAP(Service):
    """Earth-science oriented searchable HTTP API"""

    structure = {"array"}


class SQLQuery(BaseData):
    """Query on a database-like service"""

    structure = {"sequence", "table"}
    filepattern = "^(oracle|mssql|sqlite|mysql|postgres)"

    def __init__(self, conn, query, metadata=None):
        self.conn = conn
        self.query = query
        super().__init__(metadata)


class Prometheus(Service):
    """Monitoring metric query service"""

    structure = {"structured"}

    def __init__(
        self,
        url,
        options: Optional[dict] = None,
        metric: Optional[str] = None,
        labels: Optional[dict] = None,
        start_time=None,
        end_time=None,
        query: Optional[str] = None,
        metadata=None,
    ):
        if query:
            # this is the totally custom route
            assert metric or labels or start_time or end_time is None
        super().__init__(url, options, metadata)
        self.query = query
        self.metric = metric
        self.labels = labels
        self.start_time = start_time
        self.end_time = end_time


class LlamaCPPService(Service):
    """Simple local HTTP chat

    Also had OpenAI compatible endpoints

    https://github.com/ggerganov/llama.cpp/blob/master/examples/server/README.md
    """

    def open(self):
        """Open chat config and chat page"""
        import webbrowser

        webbrowser.open(self.url)


class OpenAIService(Service):
    """OpenAI compatible chatbot

    See https://platform.openai.com/docs/api-reference/making-requests
    """

    def __init__(
        self,
        url="https://api.openai.com/",
        key: str = "sk-no-key-required",
        options=None,
        metadata=None,
    ):
        self.key = key
        super().__init__(url, options=options, metadata=metadata)


class SQLite(FileData):
    """Database data stored in files"""

    structure = {"sequence", "table"}
    filepattern = "sqlite$|sqlitedb$|db$"
    magic = {b"SQLite format"}


class AVRO(FileData):
    """Structured record passing file format"""

    structure = {"nested"}
    filepattern = "avro$"
    magic = {b"Obj\x01"}
    mimetypes = "avro/binary"


class ORC(FileData):
    """Columnar-optimized tabular binary file format"""

    structure = {"nested", "tabular"}
    filepattern = "orc$"
    magic = {b"ORC"}


class YAMLFile(FileData):
    """Human-readable JSON/object-like format"""

    filepattern = "ya?ml$"
    mimetypes = "text/yaml"
    structure = {"nested"}


class CatalogFile(Catalog, YAMLFile):
    """Intake catalog expressed as YAML"""

    @classmethod
    def _head_ok(cls, head: bytes) -> bool:
        """Return True only when *head* looks like an Intake YAML catalog.

        An Intake catalog YAML file must contain a ``sources:`` (v1) or
        ``entries:`` (v2) top-level key.  Plain YAML files that happen to have
        a ``.yaml`` extension will not match this.
        """
        if not head:
            return False
        return b"sources:" in head or b"entries:" in head


class CatalogAPI(Catalog, Service):
    """An API endpoint capable of describing Intake catalogs"""

    filepattern = "^https?:"


class JSONFile(FileData):
    """Nested record format as readable text, very common over HTTP"""

    filepattern = "jsonl?$"
    mimetypes = "(text|application)/json"
    structure = {"nested", "table"}
    magic = {b"{", b"["}


class GeoJSON(JSONFile):
    """Geo data (position and geometries) within JSON"""

    filepattern = "(?:geo)?json$"
    magic = {(None, b'"type": "Feature')}  # not guaranteed, but good indicator

    # GeoJSON type values recognised by the spec (RFC 7946)
    _GEOJSON_TYPES = frozenset(
        {
            b"FeatureCollection",
            b"Feature",
            b"Point",
            b"MultiPoint",
            b"LineString",
            b"MultiLineString",
            b"Polygon",
            b"MultiPolygon",
            b"GeometryCollection",
        }
    )

    @classmethod
    def _head_ok(cls, head: bytes) -> bool:
        """Return True only when *head* looks like a genuine GeoJSON document.

        A genuine GeoJSON file (RFC 7946) must have a ``"type"`` key whose
        value is one of the nine recognised GeoJSON type strings *immediately
        preceded* by a ``"type"`` key.  It must also contain at least one of
        ``"coordinates"``, ``"geometry"``, ``"features"``, or ``"geometries"``
        — structural keys that are never present in plain JSON documents that
        happen to contain the word "Feature".
        """
        if not head:
            return False
        # Check that "type" key is paired with a GeoJSON type value.
        # We look for the pattern: "type"  followed (after optional
        # whitespace / colon) by one of the recognised values.
        if not re.search(
            rb'"type"\s*:\s*"(' + b"|".join(cls._GEOJSON_TYPES) + rb')"',
            head,
        ):
            return False
        # Must also carry at least one GeoJSON-specific structural key
        geojson_keys = (
            b'"coordinates"',
            b'"geometry"',
            b'"features"',
            b'"geometries"',
            b'"bbox"',
        )
        return any(k in head for k in geojson_keys)


class Shapefile(FileData):
    """Geo data (position and geometries) in a set of related binary files"""

    # this would only be found as a member of a .ZIP, since you need all three mandatory
    # files to make a dataset https://en.wikipedia.org/wiki/Shapefile#Overview
    # However, Fiona can read some .shp files with env SHAPE_RESTORE_SHX=YES
    filepattern = "shp$|shx$|dbf$"
    mimetypes = "x-gis/x-shapefile"
    magic = {b"\x00\x00\x27\x0a"}


class FlatGeoBuf(FileData):
    """Geo data in flatbuffers"""

    filepattern = "fgb$"
    magic = {b"fgb"}
    # b"fgb\x03fgb\x01" would be a full magic, encoding version number; here is 3.2


class GeoPackage(SQLite):
    """Geo data (position and geometries) in a SQLite DB file"""

    filepattern = "gpkg$"

    @classmethod
    def _head_ok(cls, head: bytes) -> bool:
        """Return True only when *head* looks like a GeoPackage SQLite file.

        A GeoPackage file is a SQLite database that must contain the
        ``gpkg_geometry_columns`` table (required by the OGC GeoPackage spec).
        The table name is written into the SQLite schema pages, so it is
        present in the first bytes of the file even without fully parsing it.
        """
        if not head:
            return False
        # Must be a SQLite file first
        if not head.startswith(b"SQLite format"):
            return False
        # The gpkg_geometry_columns table name appears in the schema area
        return b"gpkg_geometry_columns" in head or b"gpkg_contents" in head


class STACJSON(JSONFile):
    """Data assets related to geo data, either as static JSON or a searchable API"""

    magic = {(None, b'"stac_version":')}  # None means "somewhere in the file head"
    mimetypes = "(text|application)/geo\\+json"

    @classmethod
    def _head_ok(cls, head: bytes) -> bool:
        """Return True only when *head* looks like a genuine STAC JSON document.

        A STAC document must contain ``"stac_version"`` and at least one of
        the required structural keys that distinguish it from a plain GeoJSON
        or generic JSON file.
        """
        if not head:
            return False
        if b'"stac_version"' not in head:
            return False
        # A STAC document also has one of these keys
        stac_keys = (b'"stac_extensions"', b'"links"', b'"assets"', b'"collections"', b'"items"')
        return any(k in head for k in stac_keys)


class TiledService(CatalogAPI):
    magic = {(None, b"<title>Tiled</title>")}


class TiledDataset(Service):
    """Data access service for data-aware portals and data science tools"""

    structure = {"array", "table", "nested"}


class TileDB(Service):
    """Service exposing versioned, chunked and potentially sparse arrays"""

    filepattern = "tiled://"  # or a real URL, local or remote
    contains = {"__meta", "__schema"}
    structure = {"array", "table"}


class IcebergDataset(JSONFile):
    """Indexed set of parquet files with servioning and diffs"""

    structure = {"tabular"}
    magic = {(None, b'"format-version":')}

    @classmethod
    def _head_ok(cls, head: bytes) -> bool:
        """Return True only when *head* looks like an Apache Iceberg metadata file.

        An Iceberg table metadata JSON file must contain ``"format-version"``
        and at least one of the Iceberg-specific structural keys that
        distinguish it from other JSON files that might contain version fields.
        """
        if not head:
            return False
        if b'"format-version"' not in head:
            return False
        iceberg_keys = (
            b'"table-uuid"',
            b'"location"',
            b'"schemas"',
            b'"snapshots"',
            b'"current-snapshot-id"',
        )
        return any(k in head for k in iceberg_keys)


class DeltalakeTable(FileData):
    """Indexed set of parquet files with servioning and diffs"""

    # a directory by convention, but otherwise can't be distinguished
    contains = {"_delta_log"}
    structure = {"tabular"}


class NumpyFile(FileData):
    """Simple array format"""

    # will also match .npz since it will be recognised as a ZIP archive
    magic = {b"\x93NUMPY"}
    filepattern = "(npy$|text$)"
    structure = {"array"}


class RawBuffer(FileData):
    """A C or FORTRAN N-dimensional array buffer without metadata"""

    filepattern = "raw$"
    structure = {"array"}

    def __init__(
        self,
        url: str,
        dtype: str,
        storage_options: dict | None = None,
        metadata: dict | None = None,
    ):
        super().__init__(url, storage_options=storage_options, metadata=metadata)
        self.dtype = dtype  # numpy-style


class Literal(BaseData):
    """A value that can be embedded directly to YAML (text, dict, list)"""

    def __init__(self, data, metadata=None):
        self.data = data
        super().__init__(metadata=metadata)


class Handle(JSONFile):
    """An identifier registered on handle registry

    See https://handle.net/ .

    May refer to a single file or a set of files
    """

    filepattern = "hdl:"
    magic = set()  # identified by URL scheme only, not by file content


class ArrowIPC(FileData):
    """Apache Arrow IPC file format — also known as Feather v2.

    Arrow IPC files (random-access "file" format) and Feather v2 share the
    same ``ARROW1`` magic bytes and on-disk layout.  ``Feather2`` is therefore
    an alias for this type; this class supersedes it.

    Distinguishable from the Arrow IPC *stream* format, which has no magic.
    """

    structure = {"table", "nested"}
    filepattern = r"(arrow|feather)$"
    mimetypes = "application/vnd.apache.arrow.file|application/vnd.apache.arrow.stream"
    magic = {b"ARROW1"}


class Feather1(FileData):
    """Deprecated tabular format from the Arrow project (Feather v1)"""

    magic = {b"FEA1"}
    structure = {"tabular", "nested"}


class PythonSourceCode(FileData):
    """Source code file"""

    structure = {"code"}
    filepattern = "py$"


class GDALRasterFile(FileData):
    """One of the filetpes at https://gdal.org/drivers/raster/index.html

    This class overlaps with some other types, so only use when necessary.
    These must be local paths or use GDAL's own virtual file system.
    """

    structure = {"array"}


class GDALVectorFile(FileData):
    """One of the filetypes at https://gdal.org/drivers/vector/index.html

    This class overlaps with some other types, so only use when necessary.
    These must be local paths or use GDAL's own virtual file system.
    """

    structure = {
        "nested",
        "tabular",
    }  # tabular when read by geopandas, could be called a conversion


class HuggingfaceDataset(BaseData):
    """https://github.com/huggingface/datasets"""

    structure = {"nested", "text"}

    def __init__(self, name, split=None, metadata=None):
        super().__init__(metadata)
        self.name = name
        self.split = split


class TFRecord(FileData):
    """Tensorflow record file, ready for machine learning"""

    structure = {"nested"}
    filepattern = "tfrec$"


class KerasModel(FileData):
    """Keras model parameter set"""

    structure = {"model"}  # complex
    filepattern = "pb$"  # possibly protobuf


class GGUF(FileData):
    """Trained model

    (see https://github.com/ggerganov/ggml/blob/master/docs/gguf.md)"""

    structure = {"model"}
    filepattern = "gguf$"
    magic = {b"GGUF"}


class SafeTensors(FileData):
    """Trained model

    (see https://github.com/huggingface/safetensors?tab=readme-ov-file#format)
    """

    # TODO: .bin sees to be an older pytorch-specific version of this
    structure = {"model"}
    filepattern = "safetensors$"
    magic = {(8, b"{")}


class PickleFile(FileData):
    """Python pickle, arbitrary serialized object"""

    structure = set()


class ModelConfig(FileData):
    """HuggingFace-style multi-file model directory

    Looks like a catalog of related models
    """

    structure = {"model"}
    filepattern = "config.json"
    magic = {b'"model_type":'}


class SKLearnPickleModel(PickleFile):
    """Trained model made by sklearn and saved as pickle"""


# ---------------------------------------------------------------------------
# Arrow / columnar formats
# ---------------------------------------------------------------------------


class Lance(FileData):
    """Lance columnar format — used by LanceDB and as a fast alternative to Parquet

    A Lance dataset is a *directory* containing ``_latest.manifest`` and
    ``data/*.lance`` fragment files.
    """

    structure = {"table", "nested"}
    filepattern = r"lance$"
    contains = {"_latest.manifest"}


class MessagePack(FileData):
    """MessagePack binary serialisation

    The first byte of a MessagePack stream encodes the type of the root
    object.  ``0x80``–``0x8f`` are fixmap (small maps), ``0x90``–``0x9f``
    are fixarray, ``0xde``/``0xdf`` are map16/32.  Any of these are
    reasonable root containers for a dataset.
    """

    structure = {"nested"}
    filepattern = r"msgpack$|\.mp$|\.mpack$"
    mimetypes = "application/msgpack|application/x-msgpack"


# ---------------------------------------------------------------------------
# Document / text formats
# ---------------------------------------------------------------------------


class Markdown(FileData):
    """Markdown plain-text document (.md, .markdown)"""

    structure = {"text"}
    filepattern = r"\.md$|\.markdown$"
    mimetypes = "text/markdown"


class ReStructuredText(FileData):
    """reStructuredText plain-text document (.rst)"""

    structure = {"text"}
    filepattern = r"\.rst$"
    mimetypes = "text/x-rst"


class TOML(FileData):
    """TOML configuration / data file

    TOML has no magic bytes but has a distinctive filepattern and MIME type.
    """

    structure = {"nested"}
    filepattern = r"\.toml$"
    mimetypes = "application/toml|text/x-toml"

    @classmethod
    def _head_ok(cls, head: bytes) -> bool:
        """Return True only when *head* looks like a TOML document.

        TOML has no magic bytes.  We check for structural patterns that are
        characteristic of TOML and absent in, e.g., plain text or INI files:

        * A bare ``[section]`` or ``[[array-of-tables]]`` header, OR
        * A ``key = value`` assignment (with optional surrounding whitespace),
          where the key is a bare key (letters, digits, ``-``, ``_``).

        The check is intentionally permissive — any TOML file that has at
        least one key-value pair or one table header will pass.
        """
        if not head:
            return False
        try:
            text = head.decode("utf-8", errors="replace")
        except Exception:
            return False
        # [[array-of-tables]] or [section] header
        if re.search(r"^\s*\[[\w. -]+\]", text, re.MULTILINE):
            return True
        # key = value  (bare key followed by = and a TOML value start)
        if re.search(r"""^\s*[\w.-]+\s*=\s*["'\[{0-9tfn-]""", text, re.MULTILINE):
            return True
        return False


class INIFile(FileData):
    """INI / Windows .cfg configuration file

    No magic bytes; matched by extension only.
    """

    structure = {"nested"}
    filepattern = r"\.(ini|cfg|conf)$"

    @classmethod
    def _head_ok(cls, head: bytes) -> bool:
        """Return True only when *head* looks like an INI/CFG file.

        A well-formed INI file contains at least one of:

        * A ``[section]`` header on its own line, OR
        * A ``key = value`` or ``key: value`` assignment.

        We explicitly reject files that look like TOML (``[[`` double-bracket
        sections or values delimited by ``"`` immediately after ``=``) and
        files that look like XML or JSON.
        """
        if not head:
            return False
        # Reject obviously non-INI content
        stripped = head.lstrip(b"\xef\xbb\xbf").lstrip()
        if stripped.startswith((b"<", b"{", b"[")):
            # XML, JSON, or TOML array-of-tables start — but we allow [section]
            # further into the file, so only reject leading characters
            if stripped.startswith((b"<", b"{")):
                return False
        try:
            text = head.decode("utf-8", errors="replace")
        except Exception:
            return False
        # [section] header (single bracket, not [[…]])
        if re.search(r"^\s*\[(?!\[)[\w .-]+\]\s*$", text, re.MULTILINE):
            return True
        # key = value  or  key : value  (classic INI assignment)
        if re.search(r"^\s*[\w .-]+\s*[=:]\s*\S", text, re.MULTILINE):
            return True
        return False


class PDFFile(FileData):
    """PDF document

    Identified by the ``%PDF`` magic bytes at offset 0.
    """

    structure = {"text"}
    filepattern = r"\.pdf$"
    mimetypes = "application/pdf"
    magic = {b"%PDF"}


class HTMLFile(FileData):
    """HTML document or page — may contain one or more ``<table>`` elements

    Matched by the ``<!DOCTYPE html`` / ``<!doctype html`` or ``<html`` magic
    sequence anywhere near the start of the file.  A ``_head_ok`` guard ensures
    that a transport-layer ``Content-Type: text/html`` (e.g. an HF redirect
    page whose URL ends in ``.csv``) is rejected when the bytes do not actually
    look like HTML.
    """

    structure = {"text", "table"}
    filepattern = r"\.(html?|htm)$"
    mimetypes = "text/html"
    # Case-insensitive regex tuples so that both <!DOCTYPE html and
    # <!doctype html (as served by HuggingFace redirect pages) are caught.
    magic = {(None, rb"(?i)<!doctype\s+html"), (None, rb"(?i)<html[\s>]")}

    @classmethod
    def _head_ok(cls, head: bytes) -> bool:
        """Return True only when *head* actually looks like an HTML document.

        Rejects false positives from transport layers that serve an HTML error
        or redirect page with ``Content-Type: text/html`` for a URL whose path
        clearly points to a different format (e.g. ``.csv``, ``.parquet``).
        """
        import re as _re

        stripped = head.lstrip(b"\xef\xbb\xbf").lstrip()  # skip UTF-8 BOM + whitespace
        return bool(
            _re.match(rb"(?i)<!doctype\s+html", stripped) or _re.match(rb"(?i)<html[\s>]", stripped)
        )


class EPUBFile(FileData):
    """EPUB e-book archive

    An EPUB is a ZIP file whose ``mimetype`` entry (at byte 38) reads
    ``application/epub+zip``.
    """

    structure = {"text"}
    filepattern = r"\.epub$"
    mimetypes = "application/epub+zip"
    magic = {(38, b"application/epub+zip")}


class DOCXFile(FileData):
    """Microsoft Word Open XML document (.docx)

    DOCX is a ZIP archive; the ``[Content_Types].xml`` entry identifies it.
    Distinguished from bare ZIP by filepattern.
    """

    structure = {"text"}
    filepattern = r"\.(docx|odt)$"
    mimetypes = "application/vnd.openxmlformats-officedocument.wordprocessingml.document"


class SVGFile(FileData):
    """Scalable Vector Graphics image

    SVG files begin with an XML declaration or directly with ``<svg``.
    """

    structure = {"image"}
    filepattern = r"\.svgz?$"
    mimetypes = "image/svg+xml"
    magic = {(None, b"<svg")}


# ---------------------------------------------------------------------------
# Audio / video
# ---------------------------------------------------------------------------


class MP3Audio(FileData):
    """MP3 audio file

    Identified by the ``ID3`` tag header or by the ``0xff 0xfb`` sync word.
    """

    structure = {"array", "timeseries"}
    filepattern = r"\.mp3$"
    mimetypes = "audio/mpeg"
    magic = {b"ID3", b"\xff\xfb", b"\xff\xf3", b"\xff\xf2"}


class FLACAudio(FileData):
    """FLAC lossless audio

    FLAC files start with ``fLaC``.
    """

    structure = {"array", "timeseries"}
    filepattern = r"\.flac$"
    mimetypes = "audio/flac"
    magic = {b"fLaC"}


class OGGAudio(FileData):
    """OGG container (Vorbis / Opus audio)

    OGG pages start with ``OggS``.
    """

    structure = {"array", "timeseries"}
    filepattern = r"\.(ogg|oga|opus)$"
    mimetypes = "audio/ogg"
    magic = {b"OggS"}


class MP4Video(FileData):
    """MP4 / MOV video container

    The ``ftyp`` box appears at byte 4 in MP4/MOV/M4V files.
    """

    structure = {"array", "timeseries"}
    filepattern = r"\.(mp4|m4v|mov|m4a)$"
    mimetypes = "video/mp4"
    magic = {(4, b"ftyp")}


class WebMVideo(FileData):
    """WebM video (subset of Matroska)

    Matroska/WebM files begin with the EBML header ``0x1a 0x45 0xdf 0xa3``.
    """

    structure = {"array", "timeseries"}
    filepattern = r"\.(webm|mkv)$"
    mimetypes = "video/webm"
    magic = {b"\x1a\x45\xdf\xa3"}


# ---------------------------------------------------------------------------
# Image formats not yet covered
# ---------------------------------------------------------------------------


class WebPImage(FileData):
    """WebP image

    WebP files begin with ``RIFF`` at offset 0 and ``WEBP`` at offset 8.
    """

    structure = {"array", "image"}
    filepattern = r"\.webp$"
    mimetypes = "image/webp"
    magic = {(8, b"WEBP")}


class BMPImage(FileData):
    """BMP (Windows bitmap) image"""

    structure = {"array", "image"}
    filepattern = r"\.bmp$"
    mimetypes = "image/bmp"
    magic = {b"BM"}


class GIFImage(FileData):
    """GIF image (87a or 89a)"""

    structure = {"array", "image"}
    filepattern = r"\.gif$"
    mimetypes = "image/gif"
    magic = {b"GIF87a", b"GIF89a"}


class HEIFImage(FileData):
    """HEIF/HEIC image (High Efficiency Image File)

    The ``ftyp`` box appears at byte 4; the brand at byte 8 is one of
    ``heic``, ``heix``, ``mif1``, ``msf1``, ``avif``.
    """

    structure = {"array", "image"}
    filepattern = r"\.(heic|heif|avif)$"
    mimetypes = "image/heif|image/heic|image/avif"
    magic = {(8, b"heic"), (8, b"heix"), (8, b"mif1"), (8, b"avif")}


# ---------------------------------------------------------------------------
# Geospatial extras
# ---------------------------------------------------------------------------


class KMLFile(FileData):
    """KML / KMZ geospatial markup

    KML files are XML with a ``<kml`` root element.
    KMZ is a ZIP-compressed KML.
    """

    structure = {"nested", "tabular"}
    filepattern = r"\.kmz?$"
    mimetypes = "application/vnd.google-earth.kml+xml"
    magic = {(None, b"<kml")}


class GPXFile(FileData):
    """GPX GPS exchange format

    GPX files are XML with a ``<gpx`` root element.
    """

    structure = {"nested", "tabular", "timeseries"}
    filepattern = r"\.gpx$"
    mimetypes = "application/gpx+xml"
    magic = {(None, b"<gpx")}


class MBTilesFile(FileData):
    """MBTiles — tile data stored in a SQLite database

    An MBTiles file is SQLite (magic ``SQLite format 3``) whose ``metadata``
    table has a ``name`` key equal to the tileset name.
    """

    structure = {"image", "catalog"}
    filepattern = r"\.mbtiles$"
    # SQLite magic at offset 0
    magic = {b"SQLite format 3\x00"}


class OSMPBFFile(FileData):
    """OpenStreetMap PBF (Protocol Buffer) binary extract

    OSM PBF files begin with a 4-byte big-endian length followed by the
    ``OSMHeader`` blob header.
    """

    structure = {"nested", "tabular"}
    filepattern = r"\.(osm\.pbf|pbf)$"
    mimetypes = "application/x-protobuf"


class COGFile(FileData):
    """Cloud-Optimised GeoTIFF

    A COG is a valid TIFF/BigTIFF file with IFDs ordered for efficient
    range-request access.  Distinguished from plain TIFF by the
    ``GDAL_METADATA`` ghost metadata or by the ``overviews`` structure.
    At the byte level it is identical to TIFF, so we rely on filepattern.
    """

    structure = {"array", "image"}
    filepattern = r"\.cog\.tiff?$|_cog\.tiff?$"
    mimetypes = "image/tiff"


# ---------------------------------------------------------------------------
# Point cloud formats
# ---------------------------------------------------------------------------


class LASFile(FileData):
    """LAS / LAZ point cloud data

    LAS files begin with ``LASF`` (LAS File Signature) at offset 0.
    LAZ is the compressed variant.
    """

    structure = {"array", "table"}
    filepattern = r"\.(las|laz)$"
    mimetypes = "application/vnd.las"
    magic = {b"LASF"}


class E57File(FileData):
    """E57 point cloud / 3-D imaging data

    E57 files begin with the ASCII string ``ASTM-E57`` at offset 0.
    """

    structure = {"array", "table"}
    filepattern = r"\.e57$"
    magic = {b"ASTM-E57"}


# ---------------------------------------------------------------------------
# Statistical / survey data formats
# ---------------------------------------------------------------------------


class StataFile(FileData):
    """Stata .dta dataset

    Stata 117+ files begin with ``<stata_dta>``; older formats start with
    a single byte 0x72–0x79 (release number).
    """

    structure = {"table"}
    filepattern = r"\.dta$"
    magic = {b"<stata_dta>", b"\x72", b"\x73"}


class SPSSFile(FileData):
    """SPSS / PSPP .sav dataset

    SPSS system files begin with ``$FL2`` or ``$FL3``.
    """

    structure = {"table"}
    filepattern = r"\.sav$"
    magic = {b"$FL2", b"$FL3"}


class SASFile(FileData):
    """SAS dataset (.sas7bdat / .xpt)

    SAS7BDAT files begin with ``SAS`` followed by whitespace.
    SAS XPT (transport) files begin with ``HEADER RECORD**** LIBV8``.
    """

    structure = {"table"}
    filepattern = r"\.(sas7bdat|xpt)$"
    magic = {b"SAS ", b"HEADER RECORD"}


# ---------------------------------------------------------------------------
# Scientific / domain formats
# ---------------------------------------------------------------------------


class PDBFile(FileData):
    """Protein Data Bank structure file

    PDB files are plain text with lines beginning with ``ATOM``, ``HETATM``,
    ``HEADER`` etc.  The ``HEADER`` record (or ``CRYST1``) near the start
    of the file is characteristic.
    """

    structure = {"nested", "table"}
    filepattern = r"\.(pdb|ent)$"
    mimetypes = "chemical/x-pdb"
    # "CRYST1" at offset 0 is characteristic of PDB crystal structure files;
    # broader patterns like "HEADER" / "ATOM  " are too generic for magic matching.
    magic = {b"CRYST1"}


class SDFFile(FileData):
    """MDL Molfile / SDF chemical structure file

    SDF files separate records with ``$$$$`` lines.
    """

    structure = {"nested", "table"}
    filepattern = r"\.(sdf|mol|sd)$"
    mimetypes = "chemical/x-mdl-sdfile"
    # No magic: the "$$$$" record separator only appears mid-file and is
    # a regex metacharacter that cannot safely be used with re.findall.


class FASTAFile(FileData):
    """FASTA nucleotide/protein sequence file

    FASTA files begin with a ``>`` header line.
    """

    structure = {"nested", "sequence"}
    filepattern = r"\.(fasta|fa|fna|faa|ffn|frn)$"
    mimetypes = "text/x-fasta"
    # ">" at offset 0 (exact match, not regex search) is the FASTA header marker
    magic = {b">"}


class FASTQFile(FileData):
    """FASTQ sequencing read file

    FASTQ files begin with a ``@`` record header line.
    """

    structure = {"nested", "sequence"}
    filepattern = r"\.(fastq|fq)$"
    mimetypes = "text/x-fastq"
    # "@" at offset 0 (exact match) is the FASTQ read header marker
    magic = {b"@"}


class VCFFile(FileData):
    """Variant Call Format (VCF) genomics file

    VCF files begin with the meta-information line ``##fileformat=VCF``.
    """

    structure = {"table", "nested"}
    filepattern = r"\.vcf(\.gz)?$"
    mimetypes = "text/x-variant-call-format"
    magic = {b"##fileformat=VCF"}


class BigWigFile(FileData):
    """UCSC BigWig genomics coverage track

    BigWig files begin with the magic ``0x888ffc26`` (little-endian) or
    ``0x26fc8f88`` (big-endian).
    """

    structure = {"array", "timeseries"}
    filepattern = r"\.(bigwig|bw)$"
    magic = {b"\x26\xfc\x8f\x88", b"\x88\x8f\xfc\x26"}


class HDF5Group(FileData):
    """A named group or dataset within an HDF5 file, addressed as url#/path"""

    structure = {"array", "table", "hierarchy"}
    filepattern = r"\.(hdf5?|h4|nc4?)#/"


class NetCDF4File(HDF5):
    """NetCDF-4 / HDF5 hybrid

    NetCDF-4 files are valid HDF5 files, distinguished from plain HDF5 by
    the presence of the ``_NCProperties`` root attribute.  At the byte level
    they are identical to HDF5, so we rely on filepattern extension.
    """

    filepattern = r"\.nc4?$"


# ---------------------------------------------------------------------------
# Streaming / messaging services
# ---------------------------------------------------------------------------


class KafkaTopic(Service):
    """Apache Kafka topic

    Addressed as ``kafka://broker:port/topic``.
    """

    structure = {"sequence", "timeseries"}
    filepattern = r"^kafka://"


class MQTTTopic(Service):
    """MQTT message broker topic

    Addressed as ``mqtt://broker:port/topic`` or ``mqtts://…``.
    """

    structure = {"sequence", "timeseries"}
    filepattern = r"^mqtts?://"


class WebSocketStream(Service):
    """WebSocket data stream

    Addressed as ``ws://host/path`` or ``wss://host/path``.
    """

    structure = {"sequence", "timeseries"}
    filepattern = r"^wss?://"


class ArrowFlightService(Service):
    """Apache Arrow Flight RPC service

    Addressed as ``grpc://host:port`` or ``grpc+tls://…``.
    """

    structure = {"table"}
    filepattern = r"^grpc\+?.*://"


# ---------------------------------------------------------------------------
# Database / catalog services
# ---------------------------------------------------------------------------


class InfluxDBService(Service):
    """InfluxDB time-series database

    Addressed as ``influxdb://host:port``.
    """

    structure = {"table", "timeseries"}
    filepattern = r"^influxdb://"


class MongoDBService(Service):
    """MongoDB document store

    Addressed as ``mongodb://host:port/database``.
    """

    structure = {"nested", "table"}
    filepattern = r"^mongodb\+?.*://"


class ElasticsearchService(Service):
    """Elasticsearch / OpenSearch index

    Addressed as ``http://host:9200`` or ``https://host:9200``.
    """

    structure = {"nested", "table"}
    filepattern = r"^https?://.*:9200"


class RedisService(Service):
    """Redis key-value store

    Addressed as ``redis://host:port``.
    """

    structure = {"nested"}
    filepattern = r"^rediss?://"


class SocrataService(Service):
    """Socrata Open Data portal

    Addressed as ``https://data.domain.gov/resource/xxxx-xxxx.json``.
    The ``/resource/`` path segment is characteristic.
    """

    structure = {"table"}
    filepattern = r"^https?://.*data\..*/resource/"


class OGCAPIFeatures(Service):
    """OGC API – Features (WFS3) geospatial web service

    Addressed as the collection URL ending in ``/collections/{id}/items``.
    """

    structure = {"nested", "tabular"}
    filepattern = r"/collections/[^/]+/items"


# ---------------------------------------------------------------------------
# Model formats not yet covered
# ---------------------------------------------------------------------------


class ONNXModel(FileData):
    """ONNX (Open Neural Network Exchange) model

    ONNX files are protobuf; they begin with field tag 0x0a (field 1,
    wire type 2 — a length-delimited optype string).
    """

    structure = {"model"}
    filepattern = r"\.onnx$"
    mimetypes = "application/octet-stream"
    magic = {b"\x08\x07"}  # ModelProto field 1 = ir_version


class TorchScriptModel(FileData):
    """TorchScript / PyTorch saved model (.pt / .pth)

    PyTorch saves models as ZIP archives; the ZIP magic ``PK`` appears at
    offset 0.  Differentiated from bare ZIP by the filepattern.
    """

    structure = {"model"}
    filepattern = r"\.(pt|pth|torchscript)$"


class JoblibFile(FileData):
    """Joblib-serialised Python object (.joblib / .pkl.z)

    Joblib files are zlib/lzma-compressed pickle streams.  The underlying
    compression magic is used for identification.
    """

    structure = {"model"}
    filepattern = r"\.joblib$"


class NPZFile(FileData):
    """NumPy ``.npz`` archive (ZIP of ``.npy`` files)

    NPZ files are ZIP archives; the ZIP magic ``PK`` at offset 0.
    Differentiated from bare ZIP by filepattern.
    """

    structure = {"array", "nested"}
    filepattern = r"\.npz$"


# ---------------------------------------------------------------------------
# Scientific / medical imaging formats not yet covered
# ---------------------------------------------------------------------------


class NRRD(FileData):
    """NRRD (Nearly Raw Raster Data) N-dimensional array

    Both the detached header (``.nhdr``) and the combined header+data
    (``.nrrd``) variants start with the ASCII magic ``NRRD`` followed by a
    version number, e.g. ``NRRD0004``.
    """

    structure = {"array", "image"}
    filepattern = r"\.(nrrd|nhdr)$"
    mimetypes = "application/x-nrrd"
    magic = {b"NRRD"}


class MetaImage(FileData):
    """ITK MetaImage N-dimensional array

    MetaImage comes as a single ``.mha`` file or a detached ``.mhd`` header
    (with the raw data in a sibling file).  The header is plain ASCII and
    begins with one of the ``ObjectType``/``NDims``/``ObjectSubType`` tags.
    """

    structure = {"array", "image"}
    filepattern = r"\.(mha|mhd)$"
    mimetypes = "application/x-metaimage"
    # header tags can appear in any order; ObjectType/NDims are effectively
    # always present near the top of the file
    magic = {(None, b"ObjectType"), (None, b"NDims")}


class OpenEXRImage(FileData):
    """OpenEXR high-dynamic-range image

    EXR files start with the 4-byte magic ``0x76 0x2f 0x31 0x01``.
    """

    structure = {"array", "image"}
    filepattern = r"\.exr$"
    mimetypes = "image/x-exr"
    magic = {b"\x76\x2f\x31\x01"}


class WholeSlideImage(FileData):
    """Whole-slide microscopy / digital pathology image

    Covers the common vendor formats handled by OpenSlide and tifffile:
    Aperio (``.svs``), Hamamatsu (``.ndpi``), Leica (``.scn``), Zeiss
    (``.lsm``) and PerkinElmer (``.qptiff``).  These are all TIFF-based, so
    they share the TIFF magic (``II*\\x00`` / ``MM\\x00*``); the specific
    vendor is distinguished by extension.
    """

    structure = {"array", "image"}
    filepattern = r"\.(svs|ndpi|scn|lsm|qptiff)$"
    mimetypes = "image/tiff"
    magic = {b"II*\x00", b"MM\x00*"}


class AVIVideo(FileData):
    """AVI (Audio Video Interleave) video container

    AVI is a RIFF container: ``RIFF`` at offset 0 and the form-type ``AVI ``
    at offset 8.
    """

    structure = {"array", "timeseries"}
    filepattern = r"\.avi$"
    mimetypes = "video/x-msvideo|video/avi"
    magic = {(8, b"AVI ")}


comp_magic = {
    # These are a bit like datatypes making raw bytes/file object output
    (0, b"\x1f\x8b"): "gzip",
    (0, b"BZh"): "bzip2",
    (0, b"(\xc2\xb5/\xc3\xbd"): "zstd",
    (0, b"\xff\x06\x00\x00sNaPpY"): "sz",  # stream framed format
}
container_magic = {
    # these are like datatypes making filesystems
    (257, b"ustar"): "tar",
    (0, b"PK"): "zip",
}


def _split_chained_url(url: str) -> list[str]:
    """Split an fsspec chained URL on ``::`` outside bracketed IPv6 literals."""
    if "::" not in url:
        return [url]
    parts: list[str] = []
    bracket_depth = 0
    start = 0
    i = 0
    n = len(url)
    while i < n:
        ch = url[i]
        if ch == "[":
            bracket_depth += 1
        elif ch == "]" and bracket_depth > 0:
            bracket_depth -= 1
        elif bracket_depth == 0 and ch == ":" and i + 1 < n and url[i + 1] == ":":
            parts.append(url[start:i])
            i += 2
            start = i
            continue
        i += 1
    parts.append(url[start:])
    return parts


def _chained_file_url(url: str) -> str:
    """Return the leftmost path-bearing component of a chained fsspec URL.

    For chained fsspec URLs such as ``"zip://afile.ext::http://server.com/remote.zip"``
    or ``"simplecache::tar://dir/data.csv::http://server.com/archive.tar.gz"``,
    filetype matching should use the leftmost component carrying a path (skipping
    bare protocol prefixes like ``"simplecache::"`` or ``"zip::"``) rather than
    the backing archive URL.
    """
    parts = _split_chained_url(url)
    if len(parts) == 1:
        return url
    for part in parts:
        if not part:
            continue
        if "://" in part:
            _, path = part.split("://", 1)
            if path:
                return path
        elif re.search(r"[^a-zA-Z0-9_+-]", part):
            return part
    return url


def recommend(
    url: str | None = None,
    mime: str | None = None,
    head: bool = True,
    contents: bool = False,
    storage_options=None,
    ignore: set[str] | None = None,
) -> set[BaseData]:
    """Show which Intake data types can apply to the given details

    Parameters
    ----------
    url: str
        Location of data
    mime: str
        MIME type, usually "x/y" form
    head: bytes | bool | None
        A small number of bytes from the file head, for seeking magic bytes. If it is
        True, fetch these bytes from th given URL/storage_options and use them. If None,
        only fetch bytes if there is no match by mime type or path, if False, don't
        fetch at all.
    contents: bool | None
        Attempt to delve into URL to analyse constituent files. This can significantly slow
        your recommendation.
    storage_options: dict | None
        If passing a URL which might be a remote file, storage_options can be used
        by fsspec.
    ignore: set | None
        Don't include these in the output

    Returns
    -------
    set of matching datatype classes.
    """
    # TODO: more complex returns defining which type of match hit what, or some kind of score
    ignore = ignore or set()
    if isinstance(url, (list, tuple)):
        url = url[0]
    is_chained = bool(url) and len(_split_chained_url(url)) > 1
    file_url = _chained_file_url(url) if url else url
    if head is True and url:
        try:
            fs, url2 = fsspec.core.url_to_fs(url, **(storage_options or {}))
            mime = mime or fs.info(url2, refresh=True).get("ContentType", None)
        except (IOError, TypeError, AttributeError, ValueError):
            mime = mime or None
        try:
            fs, url2 = fsspec.core.url_to_fs(url, **(storage_options or {}))
            resolved_url = url2[0] if isinstance(url2, list) else url2
            head = fs.cat_file(resolved_url, end=2**20)
            if is_chained and resolved_url:
                # Match the successfully read target member, rather than the backing archive.
                file_url = resolved_url
        except (IOError, IndexError, ValueError):
            head = False
    else:
        fs = None

    # Scoring: accumulate evidence for each candidate type.
    # Each detection signal contributes a weight:
    #   magic bytes  — 1.5  (most reliable: content-level evidence)
    #   filepattern  — 1.1  (URL path names the format explicitly)
    #   MIME type    — 1.0  (transport-layer hint; can lie, e.g. HF redirects)
    #
    # A type can accumulate scores from multiple signals (e.g. a .parquet file
    # served with Content-Type application/vnd.apache.parquet scores 1.1 + 1.0
    # = 2.1).  Results are returned sorted by descending total score, so a
    # genuine magic match (1.5) always beats a filename-only match (1.1), but
    # a filename match beats a MIME-only match — which naturally handles the
    # HuggingFace case where the transport serves an HTML redirect page
    # (magic 1.5 + MIME 1.0 = 2.5 for HTMLFile) for a URL ending in .csv
    # (filepattern 1.1 for CSV).  If the redirected bytes ARE the real CSV
    # content, HTMLFile._head_ok will veto the magic/MIME signals and CSV
    # wins on filepattern alone.
    SCORE_MAGIC = 1.5
    SCORE_FILEPATTERN = 1.1
    SCORE_MIME = 1.0

    scores: dict = {}  # cls -> float

    if isinstance(head, bytes):
        for cls in subclasses(BaseData):
            for m in cls.magic:
                matched = False
                if isinstance(m, tuple):
                    off, pat = m
                    if off is None:
                        matched = bool(re.findall(pat, head))
                    else:
                        matched = head[off:].startswith(pat)
                else:
                    matched = head[0:].startswith(m)
                if matched:
                    if not getattr(cls, "_head_ok", lambda h: True)(head):
                        break
                    scores[cls] = scores.get(cls, 0) + SCORE_MAGIC
                    break

    if mime:
        mime = mime.lower()
        for cls in subclasses(BaseData):
            if cls.mimetypes and re.match(cls._mimetypes(), mime):
                if isinstance(head, bytes):
                    head_ok_fn = getattr(cls, "_head_ok", None)
                    if head_ok_fn is not None and not head_ok_fn(head):
                        continue
                scores[cls] = scores.get(cls, 0) + SCORE_MIME

    if url:
        if fs is not None and fs.isdir(url):
            try:
                allfiles = fs.ls(url, detail=False)
            except IOError:
                allfiles = None
        else:
            allfiles = None
        files = set(subclasses(FileData))
        bases = set(subclasses(BaseData)) - files
        for cls in chain(files, bases):
            if cls.filepattern:
                match_url = file_url if issubclass(cls, FileData) else url
                find = re.search(cls._filepattern(), match_url.lower())
                if find and not allfiles:
                    if isinstance(head, bytes):
                        head_ok_fn = getattr(cls, "_head_ok", None)
                        if head_ok_fn is not None and not head_ok_fn(head):
                            continue
                    # Earlier filepattern position (lower find.start()) is a
                    # tiebreaker within the same score bucket.  Encode it as a
                    # tiny fractional bonus so it doesn't exceed a full signal.
                    pos_bonus = (1000 - min(find.start(), 999)) / 1e6
                    scores[cls] = scores.get(cls, 0) + SCORE_FILEPATTERN + pos_bonus
            if cls.contains and allfiles:
                if any(re.search(c, a) for c in cls.contains for a in allfiles):
                    scores[cls] = scores.get(cls, 0) + SCORE_FILEPATTERN

    out = sorted(scores, key=lambda c: scores[c], reverse=True)
    # Filter out any types the caller asked to ignore
    out = [c for c in out if c not in ignore]
    if contents and file_url:
        for ext in {".gz", ".gzip", ".bzip2", "bz2", ".zstd", ".tar", ".tgz"}:
            if file_url.endswith(ext):
                out.extend(recommend(file_url[: -len(ext)], head=False, ignore=set(scores)))
    if out:
        return out

    if head is None and url:
        return recommend(url, mime=mime, head=True, storage_options=storage_options)

    if isinstance(head, bytes):
        for (off, mag), comp in comp_magic.items():
            if head[off:].startswith(mag):
                storage_options = (storage_options or {}).copy()
                storage_options["compression"] = comp
                out = recommend(url, storage_options=storage_options)
                if out:
                    print("Update storage_options: ", storage_options)
                    return out
        for (off, mag), comp in container_magic.items():
            if head[off:].startswith(mag):
                prot = fsspec.core.split_protocol(url)[0]
                out = recommend(f"{comp}://*::{url}", storage_options={prot: storage_options})
                if out:
                    print("Update url: ", url, "\nstorage_options: ", storage_options)
                    return out
        # TODO: if directory, look inside files?
    return []
