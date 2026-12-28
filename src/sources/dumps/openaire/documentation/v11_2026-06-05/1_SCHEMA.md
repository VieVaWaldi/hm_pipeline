# OpenAire Dump — v11 (2026-06-05)

This document explains the source data schema as available in this dump.

- **Docs**: https://graph.openaire.eu/docs/data-model/ | https://zenodo.org/records/20428976
- **Location**: `/work/lu72hip/data/pile/openaire_2026_06_05_dump/`
- **Total size**: ~____ GB compressed
- **Format**: Each entity is a directory of `part-XXXXX.json.gz` files (newline-delimited JSON, gzip-compressed).

---

The fields and types we load are in [schema.py](../../schema.py). If the loader stops because the fields
changed, compare the fields it names with the new dump, update `schema.py` (and `staging.py` if it uses them),
then load again.
