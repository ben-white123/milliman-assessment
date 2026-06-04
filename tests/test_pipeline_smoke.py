from pathlib import Path
from src.ccda_pipeline import member_id_from_filename, stable_id


def test_member_id_from_filename():
    p = Path("abc-123_documenthash_masked.xml")
    assert member_id_from_filename(p) == "abc-123"


def test_stable_id_is_deterministic():
    assert stable_id("a", "b", 1) == stable_id("a", "b", 1)
    assert stable_id("a", "b", 1) != stable_id("a", "b", 2)
