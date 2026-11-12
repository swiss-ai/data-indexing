#!/usr/bin/env python3
"""Build static/lang_iso.json from the SIL ISO 639-3 tables in iso639/.

The index labels languages inconsistently: ISO 639-1 in the English web data (`en`),
ISO 639-3 elsewhere (`eng`), and individual languages rather than their macrolanguage
(`cmn`, never `zh`). lang_iso.json lets the API and the web UI resolve that:

  alias_of   alternative code -> ISO 639-3 id    (en -> eng, zh -> zho, chi -> zho)
  aliases    ISO 639-3 id -> its alternative codes (eng -> [en], zho -> [zh, chi])
  members    macrolanguage id -> its active member languages (zho -> [cmn, yue, wuu, ...])
  macro_names  macrolanguage id -> reference name ("Chinese", "Arabic", ...)

Run: python build_lang_iso.py
"""

import csv
import io
import json
from pathlib import Path

HERE = Path(__file__).resolve().parent


def main() -> None:
    alias_of, aliases, macro_names = {}, {}, {}
    with io.open(HERE / "iso639" / "iso-639-3.tab", encoding="utf-8") as f:
        for row in csv.DictReader(f, delimiter="\t"):
            iso3 = row["Id"]
            alts = [c for c in (row["Part1"], row["Part2b"], row["Part2t"]) if c and c != iso3]
            alts = list(dict.fromkeys(alts))
            for c in alts:
                alias_of[c] = iso3
            if alts:
                aliases[iso3] = alts
            if row["Scope"] == "M":
                macro_names[iso3] = row["Ref_Name"].replace(" (macrolanguage)", "")

    members = {}
    with io.open(HERE / "iso639" / "iso-639-3-macrolanguages.tab", encoding="utf-8") as f:
        for row in csv.DictReader(f, delimiter="\t"):
            if row["I_Status"] == "A":  # active codes only; retired ones are never used
                members.setdefault(row["M_Id"], []).append(row["I_Id"])

    out = {
        "source": "SIL ISO 639-3 code tables (iso639/), see iso639/README.md",
        "alias_of": dict(sorted(alias_of.items())),
        "aliases": dict(sorted(aliases.items())),
        "members": {k: sorted(v) for k, v in sorted(members.items())},
        "macro_names": dict(sorted(macro_names.items())),
    }
    path = HERE / "static" / "lang_iso.json"
    path.write_text(json.dumps(out, ensure_ascii=False, separators=(",", ":")) + "\n", encoding="utf-8")
    print(f"wrote {path}: {len(alias_of)} aliases, {len(members)} macrolanguages, "
          f"{sum(len(v) for v in members.values())} members")


if __name__ == "__main__":
    main()
