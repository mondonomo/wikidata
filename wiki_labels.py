import numpy as np
import marisa_trie
import json
from pathlib import Path
import threading
from typing import Dict, Set, List, Optional
import os
import logging
from config import REPO_DIR, DATA_DIR

logger = logging.getLogger(__name__)


class SharedDataManager:
    _instance = None
    _lock = threading.Lock()

    def __new__(cls):
        if cls._instance is None:
            with cls._lock:
                if cls._instance is None:
                    cls._instance = super(SharedDataManager, cls).__new__(cls)
                    cls._instance._initialized = False
        return cls._instance

    def __init__(self):
        if self._initialized:
            return

    def _load(self):
        """Load data files. Called lazily on first access or explicitly before forking."""
        with self._lock:
            if self._initialized:
                return

            try:
                # Label trie
                self.label_trie = marisa_trie.Trie()
                trie_path = f'{DATA_DIR}/labels.marisa'
                if not os.path.exists(trie_path):
                    # Fallback to old format
                    trie_path = f'{DATA_DIR}/labels.trie'
                self.label_trie.load(trie_path)

                # Language trie
                self.lang_trie = marisa_trie.Trie()
                lang_trie_path = f'{DATA_DIR}/lang_ids.marisa'
                if os.path.exists(lang_trie_path):
                    self.lang_trie.load(lang_trie_path)
                    self._use_numpy = True
                else:
                    self._use_numpy = False

                if self._use_numpy:
                    # New NumPy format — memory-mapped
                    self.q2l_offsets = np.load(f'{DATA_DIR}/qid2label_offsets.npy', mmap_mode='r')
                    self.q2l_data = np.load(f'{DATA_DIR}/qid2label_data.npy', mmap_mode='r')
                    self.l2q_offsets = np.load(f'{DATA_DIR}/label2qid_offsets.npy', mmap_mode='r')
                    self.l2q_data = np.load(f'{DATA_DIR}/label2qid_data.npy', mmap_mode='r')
                    self.desc_offsets = np.load(f'{DATA_DIR}/desc_offsets.npy', mmap_mode='r')
                    self.desc_data = np.load(f'{DATA_DIR}/desc_data.npy', mmap_mode='r')
                else:
                    # Legacy scipy sparse format
                    from scipy.sparse import load_npz
                    self.qid_lab = load_npz(f'{DATA_DIR}/qidlabel.npz')
                    self.lab_qid = load_npz(f'{DATA_DIR}/labelqid.npz')
                    desc_npz = np.load(f'{DATA_DIR}/desc.npz', mmap_mode='r')
                    self.descl = desc_npz['descl']
                    self.desc_trie = marisa_trie.Trie()
                    self.desc_trie.load(f'{DATA_DIR}/desc.trie')
                    with open(f'{DATA_DIR}/label4sparse.json') as f:
                        j = json.load(f)
                    self.id2lang = {v: set(k.split(';')) for k, v in j['lang2id'].items()}

                self._initialized = True
            except FileNotFoundError as e:
                logger.warning(f"Data files not found, wiki_labels will return empty results: {e}")
                self.label_trie = marisa_trie.Trie()
                self.lang_trie = marisa_trie.Trie()
                self._use_numpy = True
                self.q2l_offsets = np.zeros(2, dtype=np.int64)
                self.q2l_data = np.zeros(0, dtype=np.dtype([('id', np.int32), ('lang_id', np.int16), ('is_main', np.bool_)]))
                self.l2q_offsets = np.zeros(1, dtype=np.int64)
                self.l2q_data = np.zeros(0, dtype=self.q2l_data.dtype)
                self.desc_offsets = np.zeros(2, dtype=np.int64)
                self.desc_data = np.zeros(0, dtype=np.uint8)
                self._initialized = True

    def _ensure_loaded(self):
        if not self._initialized:
            self._load()

    def qid_lab_get(self, qid: int, filter_lang: Optional[str] = None,
                    include_alt: bool = False, return_alt: bool = False) -> Dict:
        """Get labels for a QID.

        Returns dict: label_text → set of (lang_str, is_main) tuples  (if return_alt)
                   or label_text → lang set  (default)
        """
        self._ensure_loaded()

        if self._use_numpy:
            if qid < 0 or qid + 1 >= len(self.q2l_offsets):
                return {}
            start = int(self.q2l_offsets[qid])
            end = int(self.q2l_offsets[qid + 1])
            if start == end:
                return {}
            entries = self.q2l_data[start:end]
            rec = {}
            for entry in entries:
                lid = int(entry['id'])
                lang_id = int(entry['lang_id'])
                is_main = bool(entry['is_main'])

                if not include_alt and not is_main and not return_alt:
                    continue

                try:
                    lang_str = self.lang_trie.restore_key(lang_id)
                except KeyError:
                    continue

                if filter_lang:
                    check_lang = lang_str[:2] if len(filter_lang) == 2 else lang_str
                    if check_lang != filter_lang:
                        continue

                label = self.label_trie.restore_key(lid)

                if return_alt:
                    if label not in rec:
                        rec[label] = set()
                    if lang_str == 'sh':
                        rec[label].add(('hr', is_main))
                        rec[label].add(('sr', is_main))
                        rec[label].add(('bs', is_main))
                    else:
                        rec[label].add((lang_str, is_main))
                else:
                    if label not in rec:
                        rec[label] = set()
                    rec[label].add(lang_str)
            return rec
        else:
            return self._qid_lab_get_legacy(qid, filter_lang, include_alt, return_alt)

    def _qid_lab_get_legacy(self, qid, filter_lang, include_alt, return_alt):
        """Legacy scipy sparse implementation."""
        if self.qid_lab is None:
            return {}
        try:
            row = self.qid_lab.getrow(qid)
            ls = row.indices
            langs = row.data
        except Exception as e:
            logger.error(f"Error accessing sparse matrix for qid {qid}: {e}")
            return {}
        rec = {}
        for lid, langs_id in zip(ls, langs):
            if not return_alt:
                if langs_id > 0 or include_alt:
                    if filter_lang:
                        if len(filter_lang) == 2:
                            lang_set = {(k.split('_')[0] if '_' in k else k[:2])
                                        for k in self.id2lang[abs(langs_id)]}
                        else:
                            lang_set = self.id2lang[abs(langs_id)]
                    else:
                        lang_set = None
                    if not filter_lang or filter_lang in lang_set:
                        rec[self.label_trie.restore_key(lid)] = lang_set or self.id2lang[abs(langs_id)]
            else:
                l = self.label_trie.restore_key(lid)
                rec[l] = set()
                for lang_id in self.id2lang[abs(langs_id)]:
                    if lang_id == 'sh_Latn':
                        rec[l].add(('hr_Latn', langs_id > 0))
                        rec[l].add(('sr_Latn', langs_id > 0))
                        rec[l].add(('bs_Latn', langs_id > 0))
                    else:
                        rec[l].add((lang_id, langs_id > 0))
        return rec

    def qid_en_desc_get(self, qid: int) -> str:
        """Get English description for a QID."""
        self._ensure_loaded()

        if self._use_numpy:
            if qid < 0 or qid + 1 >= len(self.desc_offsets):
                return ''
            start = int(self.desc_offsets[qid])
            end = int(self.desc_offsets[qid + 1])
            if start == end:
                return ''
            try:
                return bytes(self.desc_data[start:end]).decode('utf-8')
            except Exception:
                return ''
        else:
            if self.descl is None:
                return ''
            try:
                did = self.descl[qid]
                if did > 0:
                    return self.desc_trie.restore_key(did - 1)
            except Exception:
                pass
            return ''

    def find_qid(self, l: str, lang: Optional[str] = None, include_alt: bool = True) -> List[int]:
        """Find QIDs matching a label string."""
        self._ensure_loaded()

        if self._use_numpy:
            label_lower = l.lower().strip()
            if label_lower not in self.label_trie:
                return []
            lid = self.label_trie[label_lower]
            if lid + 1 >= len(self.l2q_offsets):
                return []
            start = int(self.l2q_offsets[lid])
            end = int(self.l2q_offsets[lid + 1])
            if start == end:
                return []
            entries = self.l2q_data[start:end]
            results = []
            for entry in entries:
                qid = int(entry['id'])
                is_main = bool(entry['is_main'])
                if not include_alt and not is_main:
                    continue
                if lang:
                    lang_id = int(entry['lang_id'])
                    try:
                        lang_str = self.lang_trie.restore_key(lang_id)
                    except KeyError:
                        continue
                    if lang_str != lang:
                        continue
                results.append(qid)
            return results
        else:
            return self._find_qid_legacy(l, lang, include_alt)

    def _find_qid_legacy(self, l, lang, include_alt):
        """Legacy scipy sparse implementation."""
        if self.lab_qid is None:
            return []
        try:
            if l in self.label_trie:
                lid = self.label_trie[l]
                row = self.lab_qid[lid]
                _, qs = row.nonzero()
                values = row if lang else None
                rec = [a for a in qs if (not lang or self.id2lang[abs(values[0, a])])
                       and (include_alt or values[0, a] > 0)]
            else:
                return []
            return rec
        except Exception as e:
            logger.error(f"Error in find_qid for label {l}: {e}")
            return []


# Global instance — lazy initialization
data_manager = SharedDataManager()


# API functions
def qid_lab_get(qid: int, filter_lang: str = None,
                include_alt: bool = False, return_alt: bool = False) -> Dict:
    return data_manager.qid_lab_get(qid, filter_lang, include_alt, return_alt)


def qid_en_desc_get(qid: int) -> str:
    return data_manager.qid_en_desc_get(qid)


def find_qid(l: str, lang: str = None, include_alt: bool = True) -> List[int]:
    return data_manager.find_qid(l, lang, include_alt)


if __name__ == '__main__':
    import multiprocessing

    # Initialize data_manager before creating the pool
    _ = data_manager.qid_lab_get(1)  # Force initialization

    with multiprocessing.Pool(processes=4) as pool:
        results = pool.map(qid_lab_get, [901, 902, 903, 904])
        print(results)
