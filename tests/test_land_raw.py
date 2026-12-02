"""PyTest for header parsing and the landing script (stage 2). No AWS, no network."""

import json

import pytest

import solar_datasets as sd
from ingest import land_raw
from tests.sample_files import BATTERY_INSTALLS, SOLAR_CAPACITY, SOLAR_INSTALLS


def test_classify_real_header_styles():
    assert sd.classify_column("Small Unit Installation Postcode") == {"kind": "postcode"}
    assert sd.classify_column("Small unit postcode") == {"kind": "postcode"}
    assert sd.classify_column("Historic Total Installation Quantity (2001 - 2010)") == {"kind": "historic"}
    assert sd.classify_column("Total Rated Power Output In kW") == {"kind": "total"}
    assert sd.classify_column("Sep 2026 - Rated Power Output in kW") == {"kind": "month", "year": 2026, "month": 9, "unit": "kW"}
    assert sd.classify_column("Jul 2025 - Installation Quantity")["unit"] == "count"


def test_classify_crawler_style_names():
    # A Glue crawler lower-cases names and may swap spaces/punctuation for underscores.
    assert sd.classify_column("jan_2011___installation_quantity") == {"kind": "month", "year": 2011, "month": 1, "unit": "count"}
    assert sd.classify_column("small unit installation postcode") == {"kind": "postcode"}


def test_parse_header_requires_postcode_and_months():
    with pytest.raises(ValueError):
        sd.parse_header(["Jan 2011 - Installation Quantity"])
    with pytest.raises(ValueError):
        sd.parse_header(["Small unit postcode", "Total Installation Quantity"])


def test_profile_measures_rows_cells_and_published_total():
    p = land_raw.profile(SOLAR_INSTALLS.encode())
    assert p["rows"] == 4 and p["month_columns"] == 3
    assert p["first_month"] == "2011-01" and p["last_month"] == "2024-01"
    assert p["non_empty_cells"] == 12
    # Total minus Historic = 0 + 10 + 11 + 3 = 24, and the month cells add up to the same
    assert p["published_monthly_total"] == 24 == p["sum_of_month_cells"]


def test_profile_battery_file_without_historic_and_with_a_blank():
    p = land_raw.profile(BATTERY_INSTALLS.encode())
    assert p["rows"] == 3 and p["non_empty_cells"] == 5  # one blank cell
    assert p["published_monthly_total"] == 6


def test_profile_rejects_html():
    with pytest.raises(ValueError, match="HTML"):
        land_raw.profile(b"<!doctype html><html>...</html>")


def fake_fetcher(slug, source_dir=None):
    return {
        "sgu-solar-installations-2011-to-present-and-totals": SOLAR_INSTALLS,
        "sgu-solar-capacity-2011-to-present-and-totals": SOLAR_CAPACITY,
        "sgu-battery-installations-2011-to-present-and-totals": BATTERY_INSTALLS,
    }[slug].encode()


def test_land_writes_raw_bytes_unchanged_and_manifests(tmp_path):
    chosen = ["solar_pv_installations", "battery_installations"]
    results = land_raw.land("2026-10-25", local_out=tmp_path, datasets=chosen, fetcher=fake_fetcher)
    raw = tmp_path / "raw/cer/solar_pv_installations/load_date=2026-10-25/sgu-solar-installations-2011-to-present-and-totals.csv"
    assert raw.read_text() == SOLAR_INSTALLS  # byte for byte
    manifest = json.loads((tmp_path / "raw/_manifests/load_date=2026-10-25/battery_installations.json").read_text())
    assert manifest["technology"] == "battery" and manifest["published_monthly_total"] == 6
    assert set(results) == set(chosen)


def test_land_rejects_unknown_dataset(tmp_path):
    with pytest.raises(ValueError, match="Unknown"):
        land_raw.land("2026-10-25", local_out=tmp_path, datasets=["coal"], fetcher=fake_fetcher)


def test_land_uploads_with_fake_s3():
    class FakeS3:
        keys = []

        def put_object(self, Bucket, Key, Body, ContentType):
            self.keys.append(Key)

    fake = FakeS3()
    land_raw.land("2026-10-25", bucket="lake", datasets=["solar_pv_capacity"], s3_client=fake, fetcher=fake_fetcher)
    assert fake.keys == [
        "raw/cer/solar_pv_capacity/load_date=2026-10-25/sgu-solar-capacity-2011-to-present-and-totals.csv",
        "raw/_manifests/load_date=2026-10-25/solar_pv_capacity.json",
    ]


def test_local_source_dir(tmp_path):
    (tmp_path / "sgu-solar-capacity-2011-to-present-and-totals.csv").write_text(SOLAR_CAPACITY)
    out = land_raw.land("2026-10-25", local_out=tmp_path / "out", source_dir=tmp_path, datasets=["solar_pv_capacity"])
    assert out["solar_pv_capacity"]["unit"] == "kW"


def test_profile_handles_windows_1252_file():
    """One real CER file has a Windows-1252 non-breaking space (0xA0) in its header."""
    text = "Small Unit Installation Postcode,Jan 2011\u00a0- Installation Quantity,Total Installation Quantity\n0800,3\u00a0,3\n"
    p = land_raw.profile(text.encode("cp1252"))
    assert p["rows"] == 1 and p["month_columns"] == 1 and p["published_monthly_total"] == 3


def test_non_utf8_file_is_stored_as_utf8(tmp_path):
    from ingest.land_raw import to_utf8

    utf8 = "Small Unit Installation Postcode,Jan 2011 - Installation Quantity\n2000,1\n".encode()
    assert to_utf8(utf8) == (utf8, "utf-8")
    cp = "Small Unit Installation Postcode,Jan 2011 - Installation\xa0Quantity\n2000,1\n".encode("cp1252")
    stored, enc = to_utf8(cp)
    assert enc == "cp1252"
    assert stored.decode("utf-8") == cp.decode("cp1252")
