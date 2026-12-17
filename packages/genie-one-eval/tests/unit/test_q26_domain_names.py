"""A domain's name as a person reads it. A Domains list entry's ``name`` is its resource path
(``domains/<id>``), never a display name; the name is the tag key's last segment, else the subtitle. Synthetic names."""

from __future__ import annotations

from genie_one_eval.domain_names import domain_name, domain_path_text, domain_segments, entry_name, is_resource_path


def test_a_top_level_domain_is_named_by_its_tag_key():
    assert domain_name("Example Airline Commercial") == "Example Airline Commercial"


def test_a_sub_domain_is_named_by_its_tag_paths_last_segment_and_its_path_reads_with_arrows():
    assert domain_name("Example Airline Commercial/Loyalty") == "Loyalty"
    assert domain_path_text("Example Airline Commercial/Loyalty") == "Example Airline Commercial › Loyalty"
    assert domain_segments(" A / /B ") == ["A", "B"]


def test_no_segment_falls_back_to_the_subtitle_never_a_resource_path():
    assert domain_name("/", "Revenue and loyalty") == "Revenue and loyalty"
    assert domain_name("", "domains/0000") is None
    assert domain_name(None) is None
    assert is_resource_path("domains/0000") and not is_resource_path("Loyalty")


def test_an_entry_is_named_from_its_tag_key_not_its_name():
    entry = {"name": "domains/0000", "tag_key": "Example Airline Commercial/Loyalty", "subtitle": "Members"}
    assert entry_name(entry) == "Loyalty"
    assert entry_name({"name": "domains/0000", "tag_key": "", "subtitle": ""}) is None
    assert entry_name("not a dict") is None
