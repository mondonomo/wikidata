# Wikidata Processing Pipeline

## Python Environment

```bash
source /data/projekti/venv/bin/activate
# or: /data/projekti/venv/bin/python script.py
```

All scripts must run from `/data/projekti/wikidata/` (working directory).

## Wikidata Label Index

### Quick Start

```python
import sys
sys.path.insert(0, '/data/projekti/wikidata')
from wiki_labels import qid_lab_get, find_qid, qid_en_desc_get
```

The index loads lazily on first call (~0.9s). All data is memory-mapped — multiple processes share the same OS page cache.

### API

#### `qid_lab_get(qid: int) -> dict`

Get all labels (names) for a Wikidata entity by its numeric QID.

```python
# Q23 = George Washington
labels = qid_lab_get(23)
# {'george washington': {'en', 'de', 'fr', ...},
#  'ジョージ・ワシントン': {'ja'},
#  'джордж вашингтон': {'uk', 'ru', 'bg', ...}, ...}
# Returns: {label_text: set_of_language_codes}
```

**Parameters:**
- `qid` — numeric Wikidata ID (e.g. 23 for Q23)
- `filter_lang="en"` — only return labels in this language
- `include_alt=True` — include aliases (not just main labels)
- `return_alt=True` — returns `{label: set of (lang, is_main_bool)}` tuples

#### `find_qid(label: str) -> list[int]`

Reverse lookup — find all QIDs that have this label. Input is case-insensitive.

```python
qids = find_qid("paris")       # [90, 877419, 2220917, ...]  (Q90 = Paris, France)
qids = find_qid("apple")       # [89, 312, ...]  (Q89 = apple fruit, Q312 = Apple Inc)
qids = find_qid("paris", lang="fr")  # filter to French labels only
```

**Parameters:**
- `l` — label string (lowercased internally)
- `lang="en"` — only match labels in this language
- `include_alt=False` — only match main labels, not aliases

#### `qid_en_desc_get(qid: int) -> str`

Get the English description for a QID.

```python
qid_en_desc_get(23)
# 'Founding Father and first U.S. president; soldier and slave owner (1732–1799)'
qid_en_desc_get(90)
# 'capital and largest city of France'
```

### Data Files

Located in `/data/projekti/wikidata/data/`:

| File | Size | Content |
|------|------|---------|
| `labels.marisa` | 2.8 GB | Marisa Trie: label text → ID (214M labels) |
| `lang_ids.marisa` | 5.3 KB | Marisa Trie: language code → ID (569 languages) |
| `qid2label_offsets.npy` | 1.1 GB | int64 array[max_qid+2]: offset into data |
| `qid2label_data.npy` | 5.9 GB | structured array: (label_id:i4, lang_id:i2, is_main:bool) |
| `label2qid_offsets.npy` | 1.6 GB | int64 array[num_labels+1]: offset into data |
| `label2qid_data.npy` | 5.9 GB | structured array: (qid:i4, lang_id:i2, is_main:bool) |
| `desc_offsets.npy` | 1.1 GB | int64 array[max_qid+2]: offset into desc bytes |
| `desc_data.npy` | 231 MB | uint8 array: UTF-8 encoded description text |

**Stats:** 214M unique labels, 569 languages, 902M index entries, max QID 138,642,501, 9.5M descriptions.

### Low-Level Access (without wiki_labels.py)

```python
import numpy as np
import marisa_trie

# Load tries
label_trie = marisa_trie.Trie()
label_trie.load('/data/projekti/wikidata/data/labels.marisa')

lang_trie = marisa_trie.Trie()
lang_trie.load('/data/projekti/wikidata/data/lang_ids.marisa')

# Memory-map arrays (no RAM cost until accessed)
q2l_offsets = np.load('/data/projekti/wikidata/data/qid2label_offsets.npy', mmap_mode='r')
q2l_data = np.load('/data/projekti/wikidata/data/qid2label_data.npy', mmap_mode='r')

# Lookup labels for QID 23 (George Washington)
qid = 23
start, end = int(q2l_offsets[qid]), int(q2l_offsets[qid + 1])
for entry in q2l_data[start:end]:
    label = label_trie.restore_key(int(entry['id']))
    lang = lang_trie.restore_key(int(entry['lang_id']))
    is_main = bool(entry['is_main'])
    print(f"  {label} [{lang}] {'main' if is_main else 'alias'}")

# Reverse: find QIDs for a label
l2q_offsets = np.load('/data/projekti/wikidata/data/label2qid_offsets.npy', mmap_mode='r')
l2q_data = np.load('/data/projekti/wikidata/data/label2qid_data.npy', mmap_mode='r')

lid = label_trie["paris"]
start, end = int(l2q_offsets[lid]), int(l2q_offsets[lid + 1])
for entry in l2q_data[start:end]:
    print(f"  Q{entry['id']}")

# Description for QID
desc_offsets = np.load('/data/projekti/wikidata/data/desc_offsets.npy', mmap_mode='r')
desc_data = np.load('/data/projekti/wikidata/data/desc_data.npy', mmap_mode='r')
start, end = int(desc_offsets[23]), int(desc_offsets[24])
desc = bytes(desc_data[start:end]).decode('utf-8')
```

### Multiprocessing

Initialize before forking to share memory-mapped pages:

```python
from wiki_labels import data_manager, qid_lab_get
from multiprocessing import Pool

# Force load in parent process
_ = data_manager.qid_lab_get(1)

# Workers share mmap'd data via OS page cache — no extra memory
with Pool(8) as pool:
    results = pool.map(qid_lab_get, [23, 90, 312, 5])
```

## Pipeline Overview

```
process_wikidata.py --stage 1     Parse latest-all.json.gz → parquet files + wikil.jsonl.gz
process_wikidata.py --stage 1.5   Enrich parquet with resolved country codes
process_wikidata.py --stage 2     wikinelma → ML training parquet (name tagging)
process_wikidata.py --stage 3     wikil.jsonl.gz → label index (Marisa Trie + NumPy)
```

### Output Parquet Files (in /data/wikidata/)

- `wikinelma_*.parquet` — all entities (person/org/loc) with labels, flat properties
- `wikiper_*.parquet` — rich person data (demographics, CC signals, career, family, external IDs)
- `wikiloc_*.parquet` — rich location data (coordinates, population, admin, geonames)
- `wikiorg_*.parquet` — rich organization data (headquarters, employees, financials, leadership)
- `wikiname_*.parquet` — first/last name and title entries with variants

### cc_finder Integration

For resolving free-text locations to country codes:

```python
sys.path.insert(0, '/data/projekti/polyglotnames')
from cc_finder import find_cc, find_cc_result

find_cc("London")          # "GB"
find_cc("東京")             # "JP"
find_cc("New York, USA")   # "US"

r = find_cc_result("München")
# CCResult(cc='DE', confidence=1.0, source='override', matched='münchen')
```
