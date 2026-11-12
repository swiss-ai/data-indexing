# ISO 639-3 code tables

From SIL International, the ISO 639-3 registration authority
(https://iso639-3.sil.org/code_tables/download_tables), downloaded 2026-11-12:

- `iso-639-3.tab`: every code, with its ISO 639-1 / 639-2 equivalents and scope
  (I = individual language, M = macrolanguage).
- `iso-639-3-macrolanguages.tab`: the member languages of each macrolanguage.

`../build_lang_iso.py` turns them into `../static/lang_iso.json`, which the web UI and the
API share. To update, download the two files again and rerun the script.
