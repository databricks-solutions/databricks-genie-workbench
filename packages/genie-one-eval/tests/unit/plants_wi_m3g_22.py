"""F-129 AC-WI-M3G-22.3's planted faults at the resolver: an entity whose tag read failed must be excluded
with its reason, never read as untagged; an entity's tag pages must be read to the last page. AC-WI-M3G-22.3: each
plant must turn a test red. AC-WI-M3G-22.2's: a domain's members inherit a catalog's or schema's tag, each once at its
broadest level, and a container tag read or listing that fails is named, never untagged. Run by path (see plantkit)."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from plantkit import Plant, run  # noqa: E402

E = "tests/unit/test_wi_m3g_22_entities.py::"
M = "tests/unit/test_wi_m3g_22_members.py::"
SCOPE = "src/genie_one_eval/generate/scope.py"

PLANTS = [
    # 22.3: a failed tag read leaves the entity out with its reason; a plant that drops the reason lists it as untagged.
    Plant("a failed entity tag read dropped without its reason", SCOPE,
          '                    excluded.append({"kind": kind, "ref": ref, "reason": TAGS_UNREADABLE})',
          "                    pass",
          E + "test_wi_m3g_22_3_a_failed_entity_tag_read_is_excluded_with_its_reason_never_untagged"),
    # 22.3: every page of an entity's tag assignments, to the end.
    Plant("an entity's tag assignments read only up to the first", SCOPE,
          '        out.append({"tag_key": key, "tag_value": value})\n',
          '        out.append({"tag_key": key, "tag_value": value})\n        break\n',
          E + "test_wi_m3g_22_3_every_tag_assignment_the_sdk_lists_is_read"),
    # 22.2: a catalog's or schema's tag reaches its tables and metric views.
    Plant("a tagged catalog's assets not inherited", SCOPE,
          "        for m in listed:\n            add(m.ref, level, m)\n",
          "        pass\n",
          M + "test_wi_m3g_22_2_members_inherit_a_catalog_or_schema_tag_each_listed_once_with_its_level"),
    # 22.2: each asset once, at the broadest level its tag was found.
    Plant("a directly tagged table under a tagged catalog read at level table", SCOPE,
          "        if prev is None or LEVELS.index(level) < LEVELS.index(prev[0]):",
          "        if True:",
          M + "test_wi_m3g_22_2_members_inherit_a_catalog_or_schema_tag_each_listed_once_with_its_level"),
    Plant("the level left off a domain reason", SCOPE,
          '**({"level": f.levels[r]} if v == "domain" and r in f.levels else {})',
          "**{}",
          M + "test_wi_m3g_22_2_members_inherit_a_catalog_or_schema_tag_each_listed_once_with_its_level"),
    Plant("an entity's level read as table", SCOPE,
          '                reach(ref, "genie_agent", "domain", key, level="entity")',
          '                reach(ref, "genie_agent", "domain", key, level="table")',
          M + "test_wi_m3g_22_2_an_agent_tagged_as_an_entity_has_level_entity"),
    # Fail closed: an unreadable container tag read is never untagged.
    Plant("unreadable container tags read as untagged", SCOPE,
          "    except Exception:  # noqa: BLE001 -- refused, failed or incomplete: unreadable, never untagged\n"
          "        return None",
          "    except Exception:  # noqa: BLE001\n        return []",
          M + "test_wi_m3g_22_2_unreadable_container_tags_exclude_the_domain_with_tags_unreadable_never_untagged"),
    Plant("a container tag row off the shape skipped", SCOPE,
          "                or not (value is None or isinstance(value, str))):\n            return None",
          "                or not (value is None or isinstance(value, str))):\n            continue",
          M + "test_wi_m3g_22_2_a_container_tag_row_off_the_shape_is_unreadable_not_skipped"),
    Plant("a tagged catalog that can't be listed dropped without its reason", SCOPE,
          '            excluded.append({"kind": level, "ref": ref, "reason": NO_METADATA_ACCESS})\n',
          "",
          M + "test_wi_m3g_22_2_a_tagged_catalog_that_cant_be_listed_is_excluded_with_its_reason"),
    Plant("a domain whose tagged catalog can't be listed called none visible", SCOPE,
          "TAGS_UNREADABLE if unread else NO_METADATA_ACCESS if unlisted else NO_VISIBLE_TAGGED_ASSETS",
          "TAGS_UNREADABLE if unread else NO_VISIBLE_TAGGED_ASSETS",
          M + "test_wi_m3g_22_2_a_domain_whose_only_tagged_catalog_cant_be_listed_is_not_none_visible"),
    Plant("unread tags with a tagged entity not named", SCOPE,
          '        if unread and entities:  # its tagged entities',
          '        if False:  # its tagged entities',
          M + "test_wi_m3g_22_2_unreadable_tags_with_a_tagged_agent_still_name_the_domain_unreadable"),
    Plant("an incomplete container tag result counted", SCOPE,
          '        if result.incomplete is not None:\n            raise OSError(f"{table}: read incomplete")',
          "        pass",
          M + "test_wi_m3g_22_2_the_container_reader_reads_both_tables_and_fails_closed"),
]

if __name__ == "__main__":
    sys.exit(run(PLANTS))
