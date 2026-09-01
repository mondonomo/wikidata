#!/usr/bin/env python3
"""
Unified Wikidata processing pipeline.

Stage 1: Parse raw Wikidata JSON dump → extract entities, labels, names
  Outputs:
    - wikil.jsonl.gz          (all labels, intermediate for trie/sparse)
    - wikinelma_{N}.parquet   (per/org/loc entities with labels)
    - wikiname_{N}.parquet    (first/last/title name entries with labels)
    - wikiper_{N}.parquet     (rich person data for entity resolution)
    - wikiloc_{N}.parquet     (rich location data)
    - wikiorg_{N}.parquet     (rich organization data)

Stage 1.5: Enrich wikiper/wikiorg with resolved country codes
  Reads wikinelma loc/org rows → builds QID→CC lookup → fills CC fields

Stage 2: Process wikinelma parquet → ML training parquet with tags
  Outputs:
    - wiki_{N}.parquet        (name, type, cc, lang, script, tags)

Stage 3: Build label index from wikil.jsonl.gz (Marisa Trie + NumPy)
  Outputs:
    - labels.marisa, lang_ids.marisa
    - qid2label_offsets.npy, qid2label_data.npy
    - label2qid_offsets.npy, label2qid_data.npy
    - desc_offsets.npy, desc_data.npy

Usage:
    # Full pipeline from raw dump
    python process_wikidata.py --stage 1 --input /backup/wikidata/latest-all.json.gz

    # Stage 1.5: enrich person parquet with resolved CCs
    python process_wikidata.py --stage 1.5

    # Stage 2 only (from existing wikinelma parquet)
    python process_wikidata.py --stage 2 --input /backup/wikidata/wikinelma_*.parquet

    # Stage 3 only (build trie/sparse from wikil.jsonl.gz)
    python process_wikidata.py --stage 3 --input /backup/wikidata/wikil.jsonl.gz

    # All stages
    python process_wikidata.py --stage all --input /backup/wikidata/latest-all.json.gz

    # Download dump first
    python process_wikidata.py --stage all --download
"""

import argparse
import gzip
import logging
import os
import re
import subprocess
from collections import Counter, defaultdict
from datetime import datetime
from itertools import islice
from multiprocessing import Pool

import numpy as np
import orjson
import pyarrow as pa
import pyarrow.parquet as pq
from tqdm.auto import tqdm

from config import (
    BASE_DIR, DATA_DIR, DEFAULT_BATCH_SIZE, DEFAULT_NUM_PROCESSES,
    OUTPUT_DIR, WIKIDATA_DUMP_PATH, WIKIDATA_DUMP_URL,
)
from data.wiki_types import wikifn, wikiloc, wikiln, wikiorg, wiki_title
from phon_core.script import dominant_script as get_script  # was detect_script (moved → phon_core.script)
from parse_simple import parse_known_parts, spans_to_tags, tag_set, tag_to_char
from static_data import CC2LANG as cc2lang
from wiki_labels import data_manager, qid_lab_get
from wiki_location import q2cc
from wikilang2iso import cc_weights, get_wiki_cc, iso2w

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Schemas
# ---------------------------------------------------------------------------

WIKINELMA_SCHEMA = pa.schema([
    pa.field("wiki_id", pa.string()),
    pa.field("type", pa.string()),
    pa.field("labels", pa.string()),       # JSON-encoded {lang: [name, ...]}
    # person fields
    pa.field("gender", pa.string()),       # JSON list
    pa.field("fn", pa.string()),
    pa.field("ln", pa.string()),
    pa.field("pat", pa.string()),
    pa.field("nick", pa.string()),
    pa.field("title", pa.string()),
    pa.field("sufix", pa.string()),
    pa.field("positions", pa.string()),
    pa.field("educated_at", pa.string()),
    pa.field("works_at", pa.string()),
    pa.field("country", pa.string()),
    pa.field("birth_place", pa.string()),
    pa.field("death_place", pa.string()),
    pa.field("residence", pa.string()),
    pa.field("native_language", pa.string()),
    pa.field("nationality", pa.string()),
    pa.field("name_native", pa.string()),
    pa.field("name_born", pa.string()),
    pa.field("dob", pa.string()),
    pa.field("dod", pa.string()),
    pa.field("picture", pa.string()),
    pa.field("affiliation", pa.string()),
    # org fields
    pa.field("legal_form", pa.string()),
    pa.field("headquarter", pa.string()),
    pa.field("web", pa.string()),
    # loc fields
    pa.field("admin", pa.string()),
    pa.field("geonameid", pa.string()),
    pa.field("population", pa.string()),
    pa.field("dissolution", pa.string()),
    pa.field("todayin", pa.string()),
])

WIKINAME_SCHEMA = pa.schema([
    pa.field("wiki_id", pa.string()),
    pa.field("type", pa.string()),         # N.FN, N.LN, N.LN.PREF, N.TITLE
    pa.field("labels", pa.string()),       # JSON-encoded {lang: [name, ...]}
    pa.field("instance", pa.string()),
    pa.field("variants", pa.string()),
    pa.field("oposite_gender", pa.string()),
    pa.field("nickname", pa.string()),
    pa.field("soundex", pa.string()),
    pa.field("cologne", pa.string()),
    pa.field("native", pa.string()),
    pa.field("transliteration", pa.string()),
    pa.field("short_name", pa.string()),
])

ML_SCHEMA = pa.schema([
    pa.field("name", pa.string()),
    pa.field("type", pa.string()),
    pa.field("cc", pa.string()),
    pa.field("lang", pa.string()),
    pa.field("script", pa.string()),
    pa.field("tags", pa.string()),
])

WIKIPER_SCHEMA = pa.schema([
    # Identity
    pa.field("wiki_id", pa.string()),
    pa.field("labels", pa.string()),            # JSON {lang: [name, ...]}
    pa.field("descriptions", pa.string()),      # JSON {lang: text}
    pa.field("en_description", pa.string()),
    pa.field("name_native", pa.string()),       # JSON {text, lang}
    pa.field("birth_name", pa.string()),        # JSON {text, lang}
    pa.field("given_name_qids", pa.string()),   # JSON list
    pa.field("family_name_qids", pa.string()),  # JSON list
    # Demographics
    pa.field("gender", pa.string()),            # "M"/"F"/"O"
    pa.field("dob", pa.string()),               # ISO date str
    pa.field("dob_precision", pa.int32()),       # 9=year, 10=month, 11=day
    pa.field("dod", pa.string()),
    pa.field("dod_precision", pa.int32()),
    # Country signals
    # The five multi-valued cc columns are REAL LIST types as of the 2026-08-31
    # re-extract. They were previously JSON-in-a-VARCHAR, which silently broke
    # every `<>` comparison against the scalar cc columns below: `'US' <> '["US"]'`
    # is true, so "citizenship differs from birthplace" matched every row with both
    # populated and reported 2,718,582 migrants where there are 203,142.
    pa.field("citizenship_cc", pa.list_(pa.string())),
    pa.field("birthplace_qid", pa.string()),
    pa.field("birthplace_cc", pa.string()),         # scalar
    pa.field("deathplace_qid", pa.string()),
    pa.field("deathplace_cc", pa.string()),         # scalar
    pa.field("residence_qids", pa.string()),    # JSON list
    pa.field("residence_cc", pa.list_(pa.string())),
    pa.field("work_location_qids", pa.string()),
    pa.field("work_location_cc", pa.list_(pa.string())),
    pa.field("education_cc", pa.list_(pa.string())),
    pa.field("employer_cc", pa.list_(pa.string())),
    pa.field("native_language_cc", pa.string()),    # scalar
    # P172 ethnic group. The only RECORDED ethnicity signal in any of the five
    # compatriots-v2 sources; without it every ethnicity claim in that graph is
    # name-inferred, which is the weakness v2 exists to address.
    pa.field("ethnic_group_qids", pa.list_(pa.string())),
    pa.field("cc_primary", pa.string()),
    pa.field("cc_confidence", pa.float32()),
    # Career
    pa.field("occupations", pa.string()),       # JSON list of QIDs
    pa.field("positions", pa.string()),         # JSON list of {qid, start, end}
    pa.field("education", pa.string()),         # JSON list of {qid, start, end, degree_qid, major_qid}
    pa.field("employers", pa.string()),         # JSON list of {qid, start, end}
    # Family
    pa.field("father_qid", pa.string()),
    pa.field("mother_qid", pa.string()),
    pa.field("spouse_qids", pa.string()),       # JSON list
    pa.field("child_qids", pa.string()),        # JSON list
    pa.field("sibling_qids", pa.string()),      # JSON list
    # External IDs
    pa.field("viaf", pa.string()),
    pa.field("isni", pa.string()),
    pa.field("orcid", pa.string()),
    pa.field("imdb_id", pa.string()),
    # Languages
    pa.field("native_language_qids", pa.string()),  # JSON list
    pa.field("languages_spoken_qids", pa.string()), # JSON list
])

WIKILOC_SCHEMA = pa.schema([
    # Identity
    pa.field("wiki_id", pa.string()),
    pa.field("labels", pa.string()),            # JSON {lang: [name, ...]}
    pa.field("descriptions", pa.string()),      # JSON {lang: text}
    pa.field("en_description", pa.string()),
    pa.field("instance_of_qids", pa.string()),  # JSON list
    # Geography
    pa.field("country_cc", pa.string()),
    pa.field("admin_qids", pa.string()),        # JSON list — P131 chain
    pa.field("admin_cc", pa.string()),
    pa.field("coordinates_lat", pa.float32()),
    pa.field("coordinates_lon", pa.float32()),
    pa.field("elevation", pa.float32()),
    pa.field("timezone", pa.string()),
    # Demographics
    pa.field("population", pa.int64()),
    pa.field("population_year", pa.string()),
    pa.field("area_km2", pa.float32()),
    # Admin codes
    pa.field("postal_code", pa.string()),
    pa.field("iso_3166_2", pa.string()),
    pa.field("geonames_id", pa.string()),
    pa.field("osm_relation_id", pa.string()),
    # Lifecycle
    pa.field("inception", pa.string()),
    pa.field("dissolution", pa.string()),
    pa.field("replaced_by_qid", pa.string()),
    pa.field("replaces_qid", pa.string()),
    # Relations
    pa.field("part_of_qids", pa.string()),       # JSON list
    pa.field("contains_qids", pa.string()),      # JSON list (capped 20)
    pa.field("capital_of_qid", pa.string()),
    pa.field("twinned_with_qids", pa.string()),  # JSON list
    pa.field("official_language_qids", pa.string()),  # JSON list
    pa.field("demonym", pa.string()),
])

WIKIORG_SCHEMA = pa.schema([
    # Identity
    pa.field("wiki_id", pa.string()),
    pa.field("labels", pa.string()),            # JSON {lang: [name, ...]}
    pa.field("descriptions", pa.string()),      # JSON {lang: text}
    pa.field("en_description", pa.string()),
    pa.field("instance_of_qids", pa.string()),  # JSON list
    # Geography
    pa.field("country_cc", pa.string()),
    pa.field("headquarters_qid", pa.string()),
    pa.field("headquarters_cc", pa.string()),
    pa.field("formation_location_qid", pa.string()),
    pa.field("formation_location_cc", pa.string()),
    # Financials
    pa.field("employees", pa.int64()),
    pa.field("employees_year", pa.string()),
    pa.field("revenue", pa.string()),
    pa.field("stock_exchange_qid", pa.string()),
    pa.field("ticker_symbol", pa.string()),
    pa.field("isin", pa.string()),
    pa.field("lei", pa.string()),
    # Structure
    pa.field("legal_form_qid", pa.string()),
    pa.field("industry_qids", pa.string()),     # JSON list
    pa.field("parent_org_qid", pa.string()),
    pa.field("parent_org_cc", pa.string()),
    pa.field("subsidiaries_qids", pa.string()), # JSON list (capped 50)
    pa.field("owned_by_qids", pa.string()),     # JSON list
    # Leadership
    pa.field("founder_qids", pa.string()),      # JSON list
    pa.field("ceo_qid", pa.string()),
    pa.field("chairperson_qid", pa.string()),
    # Lifecycle
    pa.field("inception", pa.string()),
    pa.field("dissolution", pa.string()),
    pa.field("replaces_qid", pa.string()),
    pa.field("replaced_by_qid", pa.string()),
    # External IDs
    pa.field("website", pa.string()),
    pa.field("duns", pa.string()),
    pa.field("grid_id", pa.string()),
    pa.field("ror_id", pa.string()),
    # Languages
    pa.field("official_language_qids", pa.string()),  # JSON list
])

# Gender QID mapping
_GENDER_MAP = {
    'Q6581097': 'M',   # male
    'Q6581072': 'F',   # female
}


# ---------------------------------------------------------------------------
# Stage 1: Parse Wikidata dump
# ---------------------------------------------------------------------------

_zag = re.compile(r' ?\([^\)]*\)')
_fob = None   # bad-line log, set in main


def _cl(s):
    return _zag.sub('', s).strip()


def _extract_labels(entity):
    """Extract labels+aliases+native names from a parsed Wikidata entity."""
    labelitems = defaultdict(list)
    if 'labels' in entity:
        for k, v in entity['labels'].items():
            nl = _cl(v['value'])
            labelitems[nl].append(('l', v['language']))
    if 'aliases' in entity:
        for k, v in entity['aliases'].items():
            for v2 in v:
                nl = _cl(v2['value'])
                labelitems[nl].append(('a', v2['language']))
    if 'claims' in entity and 'P1705' in entity['claims']:
        for s in entity['claims']['P1705']:
            if 'datavalue' in s['mainsnak']:
                if s['mainsnak']['datavalue']['type'] == 'monolingualtext':
                    nl = _cl(s['mainsnak']['datavalue']['value']['text'])
                    labelitems[nl].append(('n', ''))
    return {r: list(v) for r, v in labelitems.items() if r and len(r) > 0}


def _extract_claim_values(entity, prop_ids):
    """Extract values from claims for given property IDs."""
    results = []
    for pid in prop_ids:
        if pid in entity.get('claims', {}):
            for s in entity['claims'][pid]:
                if 'datavalue' in s['mainsnak']:
                    dv = s['mainsnak']['datavalue']
                    if dv['type'] == 'monolingualtext':
                        results.append(dv['value']['text'])
                    elif dv['type'] == 'string':
                        results.append(dv['value'])
                    elif dv['type'] == 'wikibase-entityid':
                        results.append('WIKI_' + dv['value']['id'])
                    elif dv['type'] == 'time':
                        results.append(dv['value']['time'][1:11])
    return results


# Property definitions for each entity type
_PERSON_PROPS = [
    ('fn', ['P735']), ('ln', ['P734', 'P1950']), ('pat', ['P5056']),
    ('gender', ['P21']),
    ('nick', ['P1449', 'P742', 'P1787', 'P1813']),
    ('title', ['P39', 'P410', 'P511', 'P97', 'P410', 'P468', 'P512']),
    ('sufix', ['P1035']),
    ('positions', ['P39', 'P106', 'P8413']),
    ('educated_at', ['P69', 'P1066']), ('works_at', ['P108']),
    ('country', ['P27']), ('birth_place', ['P19']),
    ('death_place', ['P20', 'P119']), ('residence', ['P551']),
    ('native_language', ['P103']), ('nationality', ['P27']),
    ('name_native', ['P1559']), ('name_born', ['P1477']),
    ('dob', ['P569']), ('dod', ['P570']),
    ('picture', ['P18']),
    ('affiliation', ['P69', 'P108', 'P937']),
]

_ORG_PROPS = [
    ('country', ['P17', 'P495', 'P740']), ('legal_form', ['P1454']),
    ('headquarter', ['P159']), ('web', ['P856']),
]

_LOC_PROPS = [
    ('country', ['P17', 'P159']), ('admin', ['P131']),
    ('geonameid', ['P1566']), ('population', ['P1082']),
    ('dissolution', ['P576']), ('todayin', ['P3842']),
]

_NAME_PROPS = [
    ('instance', ['P31']), ('variants', ['P460']),
    ('oposite_gender', ['P1560']),
    ('nickname', ['P1449', 'P468', 'P512']),
    ('soundex', ['P3878']), ('cologne', ['P3879']),
    ('native', ['P1705']),
    ('transliteration', ['P2440']),
    ('short_name', ['P1813']),
]


def _extract_time(entity, prop_id):
    """Return (iso_date_str, precision_int) or (None, None)."""
    for s in entity.get('claims', {}).get(prop_id, []):
        if 'datavalue' in s['mainsnak']:
            dv = s['mainsnak']['datavalue']
            if dv['type'] == 'time':
                try:
                    return dv['value']['time'][1:11], dv['value']['precision']
                except (KeyError, IndexError):
                    pass
    return None, None


def _extract_with_qualifiers(entity, prop_id, qual_map):
    """Extract claims with specified qualifiers.

    qual_map = {'P580': 'start', 'P582': 'end', ...}
    Returns list of dicts: [{qid, start, end, ...}, ...]
    """
    results = []
    for s in entity.get('claims', {}).get(prop_id, []):
        if 'datavalue' not in s['mainsnak']:
            continue
        dv = s['mainsnak']['datavalue']
        if dv['type'] != 'wikibase-entityid':
            continue
        entry = {'qid': dv['value']['id']}
        for qual_pid, qual_key in qual_map.items():
            entry[qual_key] = None
            for q in s.get('qualifiers', {}).get(qual_pid, []):
                if 'datavalue' not in q:
                    continue
                qdv = q['datavalue']
                if qdv['type'] == 'time':
                    try:
                        entry[qual_key] = qdv['value']['time'][1:11]
                    except (KeyError, IndexError):
                        pass
                elif qdv['type'] == 'wikibase-entityid':
                    entry[qual_key] = qdv['value']['id']
                elif qdv['type'] == 'string':
                    entry[qual_key] = qdv['value']
                break  # take first qualifier value
        results.append(entry)
    return results


def _qid_first(entity, prop_id):
    """Return first QID string from a claim, or None."""
    for s in entity.get('claims', {}).get(prop_id, []):
        if 'datavalue' in s['mainsnak']:
            dv = s['mainsnak']['datavalue']
            if dv['type'] == 'wikibase-entityid':
                return dv['value']['id']
    return None


def _qid_list(entity, prop_id):
    """Return list of QID strings from a claim."""
    results = []
    for s in entity.get('claims', {}).get(prop_id, []):
        if 'datavalue' in s['mainsnak']:
            dv = s['mainsnak']['datavalue']
            if dv['type'] == 'wikibase-entityid':
                results.append(dv['value']['id'])
    return results


def _mono_text(entity, prop_id):
    """Return {text, lang} from first monolingualtext claim, or None."""
    for s in entity.get('claims', {}).get(prop_id, []):
        if 'datavalue' in s['mainsnak']:
            dv = s['mainsnak']['datavalue']
            if dv['type'] == 'monolingualtext':
                return {'text': dv['value']['text'], 'lang': dv['value']['language']}
    return None


def _str_first(entity, prop_id):
    """Return first string value from a claim, or None."""
    for s in entity.get('claims', {}).get(prop_id, []):
        if 'datavalue' in s['mainsnak']:
            dv = s['mainsnak']['datavalue']
            if dv['type'] == 'string':
                return dv['value']
    return None


def _extract_coordinates(entity, prop_id):
    """Return (lat, lon) floats from a globe-coordinate claim, or (None, None)."""
    for s in entity.get('claims', {}).get(prop_id, []):
        if 'datavalue' in s['mainsnak']:
            dv = s['mainsnak']['datavalue']
            if dv['type'] == 'globecoordinate':
                try:
                    return float(dv['value']['latitude']), float(dv['value']['longitude'])
                except (KeyError, ValueError, TypeError):
                    pass
    return None, None


def _quantity_first(entity, prop_id):
    """Return first quantity amount as float, or None."""
    for s in entity.get('claims', {}).get(prop_id, []):
        if 'datavalue' in s['mainsnak']:
            dv = s['mainsnak']['datavalue']
            if dv['type'] == 'quantity':
                try:
                    return float(dv['value']['amount'])
                except (ValueError, KeyError):
                    pass
    return None


def _extract_quantity_with_time(entity, prop_id):
    """Return (amount_int, year_str) from latest quantity claim with P585 qualifier."""
    best_amount, best_year = None, None
    for s in entity.get('claims', {}).get(prop_id, []):
        if 'datavalue' not in s['mainsnak']:
            continue
        dv = s['mainsnak']['datavalue']
        if dv['type'] != 'quantity':
            continue
        try:
            amount = int(float(dv['value']['amount']))
        except (ValueError, KeyError):
            continue
        year = None
        for q in s.get('qualifiers', {}).get('P585', []):
            if 'datavalue' in q and q['datavalue']['type'] == 'time':
                try:
                    year = q['datavalue']['value']['time'][1:5]
                except (KeyError, IndexError):
                    pass
                break
        if best_year is None or (year and year > (best_year or '')):
            best_amount, best_year = amount, year
    return best_amount, best_year


def _mono_text_lang(entity, prop_id, target_lang):
    """Return text string for a specific language from monolingualtext claims."""
    for s in entity.get('claims', {}).get(prop_id, []):
        if 'datavalue' in s['mainsnak']:
            dv = s['mainsnak']['datavalue']
            if dv['type'] == 'monolingualtext' and dv['value']['language'] == target_lang:
                return dv['value']['text']
    return None


def _extract_location_rich(entity):
    """Extract rich location data for entity resolution."""
    d = {}

    # Descriptions
    descs = {}
    for lang, val in entity.get('descriptions', {}).items():
        descs[lang] = val['value']
    d['descriptions'] = descs
    d['en_description'] = descs.get('en')

    d['instance_of_qids'] = _qid_list(entity, 'P31') or None

    # Country CC — P17 resolved inline
    country_qids = _qid_list(entity, 'P17')
    ccs = [q2cc.get(qid) for qid in country_qids]
    ccs = [('GB' if c == 'UK' else c) for c in ccs if c]
    d['country_cc'] = ccs[0] if ccs else None

    # Admin chain
    d['admin_qids'] = _qid_list(entity, 'P131') or None
    d['admin_cc'] = None  # filled Stage 1.5

    # Coordinates
    lat, lon = _extract_coordinates(entity, 'P625')
    d['coordinates_lat'] = lat
    d['coordinates_lon'] = lon

    d['elevation'] = _quantity_first(entity, 'P2044')
    d['timezone'] = _qid_first(entity, 'P421')

    # Population with year
    pop, pop_year = _extract_quantity_with_time(entity, 'P1082')
    d['population'] = pop
    d['population_year'] = pop_year
    d['area_km2'] = _quantity_first(entity, 'P2046')

    # Admin codes
    d['postal_code'] = _str_first(entity, 'P281')
    d['iso_3166_2'] = _str_first(entity, 'P300')
    d['geonames_id'] = _str_first(entity, 'P1566')
    d['osm_relation_id'] = _str_first(entity, 'P402')

    # Lifecycle
    d['inception'], _ = _extract_time(entity, 'P571')
    d['dissolution'], _ = _extract_time(entity, 'P576')
    d['replaced_by_qid'] = _qid_first(entity, 'P1366')
    d['replaces_qid'] = _qid_first(entity, 'P1365')

    # Relations
    d['part_of_qids'] = _qid_list(entity, 'P361') or None
    contains = _qid_list(entity, 'P527')
    d['contains_qids'] = contains[:20] if contains else None
    d['capital_of_qid'] = _qid_first(entity, 'P1376')
    d['twinned_with_qids'] = _qid_list(entity, 'P190') or None
    d['official_language_qids'] = _qid_list(entity, 'P37') or None
    d['demonym'] = _mono_text_lang(entity, 'P1549', 'en')

    return d


def _extract_org_rich(entity):
    """Extract rich organization data for entity resolution."""
    d = {}

    # Descriptions
    descs = {}
    for lang, val in entity.get('descriptions', {}).items():
        descs[lang] = val['value']
    d['descriptions'] = descs
    d['en_description'] = descs.get('en')

    d['instance_of_qids'] = _qid_list(entity, 'P31') or None

    # Country CC
    country_qids = _qid_list(entity, 'P17')
    ccs = [q2cc.get(qid) for qid in country_qids]
    ccs = [('GB' if c == 'UK' else c) for c in ccs if c]
    d['country_cc'] = ccs[0] if ccs else None

    d['headquarters_qid'] = _qid_first(entity, 'P159')
    d['headquarters_cc'] = None  # filled Stage 1.5
    d['formation_location_qid'] = _qid_first(entity, 'P740')
    d['formation_location_cc'] = None  # filled Stage 1.5

    # Financials
    emp, emp_year = _extract_quantity_with_time(entity, 'P1128')
    d['employees'] = emp
    d['employees_year'] = emp_year
    d['revenue'] = _str_first(entity, 'P2139')
    d['stock_exchange_qid'] = _qid_first(entity, 'P414')
    d['ticker_symbol'] = _str_first(entity, 'P249')
    d['isin'] = _str_first(entity, 'P946')
    d['lei'] = _str_first(entity, 'P1278')

    # Structure
    d['legal_form_qid'] = _qid_first(entity, 'P1454')
    d['industry_qids'] = _qid_list(entity, 'P452') or None
    d['parent_org_qid'] = _qid_first(entity, 'P749')
    d['parent_org_cc'] = None  # filled Stage 1.5
    subs = _qid_list(entity, 'P355')
    d['subsidiaries_qids'] = subs[:50] if subs else None
    d['owned_by_qids'] = _qid_list(entity, 'P127') or None

    # Leadership
    d['founder_qids'] = _qid_list(entity, 'P112') or None
    d['ceo_qid'] = _qid_first(entity, 'P169')
    d['chairperson_qid'] = _qid_first(entity, 'P488')

    # Lifecycle
    d['inception'], _ = _extract_time(entity, 'P571')
    d['dissolution'], _ = _extract_time(entity, 'P576')
    d['replaces_qid'] = _qid_first(entity, 'P1365')
    d['replaced_by_qid'] = _qid_first(entity, 'P1366')

    # External IDs
    d['website'] = _str_first(entity, 'P856')
    d['duns'] = _str_first(entity, 'P1667')
    d['grid_id'] = _str_first(entity, 'P2427')
    d['ror_id'] = _str_first(entity, 'P6782')

    # Languages
    d['official_language_qids'] = _qid_list(entity, 'P37') or None

    return d


def _extract_person_rich(entity):
    """Extract rich person data for entity resolution.

    Returns a flat dict matching WIKIPER_SCHEMA fields (excluding wiki_id/labels
    which are added by the caller).
    """
    d = {}

    # Descriptions
    descs = {}
    for lang, val in entity.get('descriptions', {}).items():
        descs[lang] = val['value']
    d['descriptions'] = descs
    d['en_description'] = descs.get('en')

    # Name variants
    d['name_native'] = _mono_text(entity, 'P1559')
    d['birth_name'] = _mono_text(entity, 'P1477')
    d['given_name_qids'] = _qid_list(entity, 'P735')
    d['family_name_qids'] = _qid_list(entity, 'P734') + _qid_list(entity, 'P1950')

    # Gender
    gender_qids = _qid_list(entity, 'P21')
    d['gender'] = _GENDER_MAP.get(gender_qids[0], 'O') if gender_qids else None

    # DOB / DOD
    d['dob'], d['dob_precision'] = _extract_time(entity, 'P569')
    d['dod'], d['dod_precision'] = _extract_time(entity, 'P570')

    # Citizenship CC — P27 points to countries, resolve inline via q2cc
    citizenship_qids = _qid_list(entity, 'P27')
    ccs = []
    for qid in citizenship_qids:
        cc = q2cc.get(qid)
        if cc:
            if cc == 'UK':
                cc = 'GB'
            if cc not in ccs:
                ccs.append(cc)
    d['citizenship_cc'] = ccs if ccs else None

    # Birthplace / deathplace — store QID, CC filled in Stage 1.5
    d['birthplace_qid'] = _qid_first(entity, 'P19')
    d['birthplace_cc'] = None
    d['deathplace_qid'] = _qid_first(entity, 'P20')
    d['deathplace_cc'] = None

    # Residence / work location
    d['residence_qids'] = _qid_list(entity, 'P551') or None
    d['residence_cc'] = None
    d['work_location_qids'] = _qid_list(entity, 'P937') or None
    d['work_location_cc'] = None

    # CC fields filled in Stage 1.5
    d['education_cc'] = None
    d['employer_cc'] = None
    d['native_language_cc'] = None
    d['cc_primary'] = None
    d['cc_confidence'] = None

    # Career
    d['occupations'] = _qid_list(entity, 'P106') or None
    d['positions'] = _extract_with_qualifiers(entity, 'P39', {'P580': 'start', 'P582': 'end'}) or None
    d['education'] = _extract_with_qualifiers(entity, 'P69', {
        'P580': 'start', 'P582': 'end', 'P512': 'degree_qid', 'P812': 'major_qid',
    }) or None
    d['employers'] = _extract_with_qualifiers(entity, 'P108', {'P580': 'start', 'P582': 'end'}) or None

    # Ethnic group (P172) — recorded, self/community-declared, and multi-valued.
    # Kept as QIDs rather than resolved to a cc: an ethnic group is deliberately
    # NOT a country (Kurdish, Ashkenazi, Roma have no single cc), and collapsing
    # it to one would rebuild the very locational assumption it exists to escape.
    d['ethnic_group_qids'] = _qid_list(entity, 'P172') or None

    # Family
    d['father_qid'] = _qid_first(entity, 'P22')
    d['mother_qid'] = _qid_first(entity, 'P25')
    d['spouse_qids'] = _qid_list(entity, 'P26') or None
    d['child_qids'] = _qid_list(entity, 'P40') or None
    d['sibling_qids'] = _qid_list(entity, 'P3373') or None

    # External IDs
    d['viaf'] = _str_first(entity, 'P214')
    d['isni'] = _str_first(entity, 'P213')
    d['orcid'] = _str_first(entity, 'P496')
    d['imdb_id'] = _str_first(entity, 'P345')

    # Languages
    d['native_language_qids'] = _qid_list(entity, 'P103') or None
    d['languages_spoken_qids'] = _qid_list(entity, 'P1412') or None

    return d


def _process_raw_entity(line):
    """Parse one line from the raw Wikidata dump.

    Returns: (wikiid, raw_labels, entity_dict_or_None, name_dict_or_None,
              description, person_dict_or_None, loc_dict_or_None, org_dict_or_None)
    """
    if isinstance(line, bytes):
        line = line.decode('utf-8', errors='replace')
    line = line.strip(',\r\n ')
    try:
        entity = orjson.loads(line)
    except Exception as e:
        if _fob and line.count('}{') == 1:
            l1, l2 = line.split('}{')
            _fob.write(l1 + '}\n')
            _fob.write('{' + l2 + '\n')
        else:
            logger.warning(f'JSON parse error: {e}')
        return None

    if entity.get('type') != 'item' or entity['id'][0] != 'Q':
        return None

    wikiid = entity['id']
    raw_labels = _extract_labels(entity)

    # Description
    description = ''
    if 'descriptions' in entity and 'en' in entity['descriptions']:
        description = entity['descriptions']['en']['value']

    # Classify entity
    ent_dict = None
    name_dict = None
    ent_type = None
    first_name = last_name = lprefix = title_name = False

    if 'claims' in entity and 'P31' in entity['claims']:
        claims = entity['claims']
        p31_qids = [a['mainsnak']['datavalue']['value']['id']
                    for a in claims['P31'] if 'datavalue' in a['mainsnak']]
        p31_set = set(p31_qids)

        is_person = 'Q5' in p31_set
        is_org = bool(p31_set & wikiorg) or 'P414' in claims or 'P1128' in claims
        is_loc = (bool(p31_set & wikiloc) or 'P131' in claims
                  or 'P1566' in claims or 'P1082' in claims)

        # Type priority: person > organisation > location.
        # An org-class P31 must win over the location property-heuristics
        # (P131 located-in / P1566 geonames / P1082 population). Otherwise an
        # organisation that is merely "located in" a place — universities,
        # faculties, ministries, embassies, hospitals, companies — is swallowed
        # as 'loc' and loses org-only fields, notably its website (P856).
        # Safe because wikiorg ∩ wikiloc == ∅, so an org-class is never also a
        # loc-class; genuine places (loc-class, or P131/geonames/population with
        # no org-class) still resolve to 'loc'. Q5 is authoritative for humans.
        if is_person:
            ent_type = 'per'
        elif is_org:
            ent_type = 'org'
        elif is_loc:
            ent_type = 'loc'
        else:
            # Name-part entities (given/family name, name prefix, title)
            for qid in p31_qids:
                if qid in wikifn:
                    first_name = True
                elif qid in ('Q2620828', 'Q66475447', 'Q16591923'):
                    lprefix = True
                elif qid in wikiln:
                    last_name = True
                elif qid in wiki_title:
                    title_name = True

    # Build entity dict
    person_dict = None
    loc_dict = None
    org_dict = None
    if ent_type:
        props = {'per': _PERSON_PROPS, 'org': _ORG_PROPS, 'loc': _LOC_PROPS}[ent_type]
        ent_dict = {'type': ent_type}
        for name, pids in props:
            ent_dict[name] = _extract_claim_values(entity, pids)
        # Build rich dicts for dedicated parquets
        if ent_type == 'per':
            try:
                person_dict = _extract_person_rich(entity)
            except Exception as e:
                logger.debug(f'Person extraction error for {wikiid}: {e}')
        elif ent_type == 'loc':
            try:
                loc_dict = _extract_location_rich(entity)
            except Exception as e:
                logger.debug(f'Location extraction error for {wikiid}: {e}')
        elif ent_type == 'org':
            try:
                org_dict = _extract_org_rich(entity)
            except Exception as e:
                logger.debug(f'Org extraction error for {wikiid}: {e}')

    # Build name dict
    if first_name or last_name or lprefix or title_name:
        if first_name:
            ntype = 'N.FN'
        elif last_name:
            ntype = 'N.LN'
        elif lprefix:
            ntype = 'N.LN.PREF'
        else:
            ntype = 'N.TITLE'
        name_dict = {'type': ntype}
        for name, pids in _NAME_PROPS:
            name_dict[name] = _extract_claim_values(entity, pids)

    return (wikiid, raw_labels, ent_dict, name_dict, description, person_dict, loc_dict, org_dict)


def _labels_to_lang_dict(raw_labels):
    """Convert raw_labels {name: [(type, lang), ...]} to {lang: [name, ...]}."""
    labels = {}
    for lab, lngl in raw_labels.items():
        try:
            for _, lng in lngl:
                if len(lng) > 2 and lng[2] == '-':
                    lng = lng[:2]
                if lng in labels:
                    labels[lng].append(lab)
                else:
                    labels[lng] = [lab]
        except (TypeError, ValueError):
            pass
    return labels


def _write_entity_batch(rows, batch_num, output_dir, prefix, schema):
    """Write a list of row dicts as a parquet file."""
    if not rows:
        return
    cols = {f.name: [] for f in schema}
    for row in rows:
        for fname in cols:
            val = row.get(fname)
            if val is None:
                cols[fname].append(None)
            elif isinstance(val, (list, dict)):
                cols[fname].append(orjson.dumps(val).decode())
            else:
                cols[fname].append(str(val))
    table = pa.table(cols, schema=schema)
    path = os.path.join(output_dir, f'{prefix}_{batch_num:04d}.parquet')
    pq.write_table(table, path)
    return table.num_rows


_WIKIPER_LIST_FIELDS = {f.name for f in WIKIPER_SCHEMA
                        if pa.types.is_list(f.type)}
_WIKIPER_INT32_FIELDS = {f.name for f in WIKIPER_SCHEMA if f.type == pa.int32()}
_WIKIPER_FLOAT32_FIELDS = {f.name for f in WIKIPER_SCHEMA if f.type == pa.float32()}


def _write_person_batch(rows, batch_num, output_dir):
    """Write a list of person row dicts as a wikiper parquet file."""
    if not rows:
        return 0
    cols = {f.name: [] for f in WIKIPER_SCHEMA}
    for row in rows:
        for fname in cols:
            val = row.get(fname)
            if val is None:
                cols[fname].append(None)
            elif fname in _WIKIPER_LIST_FIELDS:
                # Real list columns: pass through as a Python list, never orjson.
                cols[fname].append(_as_list(val))
            elif fname in _WIKIPER_INT32_FIELDS:
                cols[fname].append(int(val) if val is not None else None)
            elif fname in _WIKIPER_FLOAT32_FIELDS:
                cols[fname].append(float(val) if val is not None else None)
            elif isinstance(val, (list, dict)):
                cols[fname].append(orjson.dumps(val).decode())
            else:
                cols[fname].append(str(val))
    table = pa.table(cols, schema=WIKIPER_SCHEMA)
    path = os.path.join(output_dir, f'wikiper_{batch_num:04d}.parquet')
    pq.write_table(table, path)
    return table.num_rows


_WIKILOC_INT_FIELDS = {f.name for f in WIKILOC_SCHEMA if pa.types.is_integer(f.type)}
_WIKILOC_FLOAT32_FIELDS = {f.name for f in WIKILOC_SCHEMA if f.type == pa.float32()}


def _write_loc_batch(rows, batch_num, output_dir):
    """Write a list of location row dicts as a wikiloc parquet file."""
    if not rows:
        return 0
    cols = {f.name: [] for f in WIKILOC_SCHEMA}
    for row in rows:
        for fname in cols:
            val = row.get(fname)
            if val is None:
                cols[fname].append(None)
            elif fname in _WIKILOC_INT_FIELDS:
                cols[fname].append(int(val) if val is not None else None)
            elif fname in _WIKILOC_FLOAT32_FIELDS:
                cols[fname].append(float(val) if val is not None else None)
            elif isinstance(val, (list, dict)):
                cols[fname].append(orjson.dumps(val).decode())
            else:
                cols[fname].append(str(val))
    table = pa.table(cols, schema=WIKILOC_SCHEMA)
    path = os.path.join(output_dir, f'wikiloc_{batch_num:04d}.parquet')
    pq.write_table(table, path)
    return table.num_rows


_WIKIORG_INT_FIELDS = {f.name for f in WIKIORG_SCHEMA if pa.types.is_integer(f.type)}
_WIKIORG_FLOAT32_FIELDS = {f.name for f in WIKIORG_SCHEMA if f.type == pa.float32()}


def _write_org_batch(rows, batch_num, output_dir):
    """Write a list of org row dicts as a wikiorg parquet file."""
    if not rows:
        return 0
    cols = {f.name: [] for f in WIKIORG_SCHEMA}
    for row in rows:
        for fname in cols:
            val = row.get(fname)
            if val is None:
                cols[fname].append(None)
            elif fname in _WIKIORG_INT_FIELDS:
                cols[fname].append(int(val) if val is not None else None)
            elif fname in _WIKIORG_FLOAT32_FIELDS:
                cols[fname].append(float(val) if val is not None else None)
            elif isinstance(val, (list, dict)):
                cols[fname].append(orjson.dumps(val).decode())
            else:
                cols[fname].append(str(val))
    table = pa.table(cols, schema=WIKIORG_SCHEMA)
    path = os.path.join(output_dir, f'wikiorg_{batch_num:04d}.parquet')
    pq.write_table(table, path)
    return table.num_rows


def run_stage1(input_file, output_dir, num_processes, batch_read_bytes=500_000_000):
    """Stage 1: Parse raw Wikidata dump into wikil + wikinelma/wikiname parquet."""
    logger.info('Stage 1: Parsing raw Wikidata dump...')

    global _fob
    _fob = open(os.path.join(output_dir, 'wikidata_bad.txt'), 'w')

    # Sniff the gzip magic rather than trusting the suffix. A dump saved as
    # `latest-all.json.gz.new` (which is how the downloader stages it) does not end
    # in `.gz`, so a suffix test opens the compressed bytes as text and every line
    # fails to parse -- 113,981,780 "JSON parse error" warnings and no output. The
    # file on disk knows what it is; ask it.
    with open(input_file, 'rb') as _probe:
        compressed = _probe.read(2) == b'\x1f\x8b'
    if compressed:
        # Use pigz subprocess to avoid Python 3.13 gzip large-read issues
        import subprocess as _sp
        proc = _sp.Popen(['pigz', '-d', '-c', input_file], stdout=_sp.PIPE, bufsize=1 << 23)
        fin = proc.stdout
        fin.read(2)  # skip "[\n"
    else:
        proc = None
        fin = open(input_file, 'rb')
        fin.readline()

    wikil_out = gzip.open(os.path.join(output_dir, 'wikil.jsonl.gz'), 'wb')

    pool = Pool(num_processes)
    pbar = tqdm(total=113_981_780, desc='Stage 1: entities')

    nelma_batch = []
    name_batch = []
    per_batch = []
    loc_batch = []
    org_batch = []
    nelma_batch_num = 0
    name_batch_num = 0
    per_batch_num = 0
    loc_batch_num = 0
    org_batch_num = 0
    total_ent = 0
    total_name = 0
    total_per = 0
    total_loc = 0
    total_org = 0
    PARQUET_BATCH = 500_000

    done = False
    while not done:
        lines = fin.readlines(batch_read_bytes)
        if len(lines) == 0:
            done = True
            _fob.close()
            # Re-process bad lines
            bad_path = os.path.join(output_dir, 'wikidata_bad.txt')
            lines = open(bad_path).readlines()
            if not lines:
                break

        results = [r for r in pool.imap_unordered(_process_raw_entity, lines, chunksize=1000) if r]

        for wikiid, raw_labels, ent_dict, name_dict, description, person_dict, loc_dict, org_dict in results:
            labels = _labels_to_lang_dict(raw_labels)

            # Always write labels
            if raw_labels:
                raw_labels['wiki_id'] = wikiid
                wikil_out.write(orjson.dumps(raw_labels, option=orjson.OPT_APPEND_NEWLINE))

            # Entity → parquet batch
            if ent_dict is not None:
                ent_dict['wiki_id'] = wikiid
                ent_dict['labels'] = labels
                nelma_batch.append(ent_dict)
                if len(nelma_batch) >= PARQUET_BATCH:
                    n = _write_entity_batch(nelma_batch, nelma_batch_num, output_dir,
                                            'wikinelma', WIKINELMA_SCHEMA)
                    total_ent += n or 0
                    nelma_batch = []
                    nelma_batch_num += 1

            # Person → wikiper parquet batch
            if person_dict is not None:
                person_dict['wiki_id'] = wikiid
                person_dict['labels'] = labels
                per_batch.append(person_dict)
                if len(per_batch) >= PARQUET_BATCH:
                    n = _write_person_batch(per_batch, per_batch_num, output_dir)
                    total_per += n or 0
                    per_batch = []
                    per_batch_num += 1

            # Location → wikiloc parquet batch
            if loc_dict is not None:
                loc_dict['wiki_id'] = wikiid
                loc_dict['labels'] = labels
                loc_batch.append(loc_dict)
                if len(loc_batch) >= PARQUET_BATCH:
                    n = _write_loc_batch(loc_batch, loc_batch_num, output_dir)
                    total_loc += n or 0
                    loc_batch = []
                    loc_batch_num += 1

            # Organization → wikiorg parquet batch
            if org_dict is not None:
                org_dict['wiki_id'] = wikiid
                org_dict['labels'] = labels
                org_batch.append(org_dict)
                if len(org_batch) >= PARQUET_BATCH:
                    n = _write_org_batch(org_batch, org_batch_num, output_dir)
                    total_org += n or 0
                    org_batch = []
                    org_batch_num += 1

            # Name → parquet batch
            if name_dict is not None:
                name_dict['wiki_id'] = wikiid
                name_dict['labels'] = labels
                name_batch.append(name_dict)
                if len(name_batch) >= PARQUET_BATCH:
                    n = _write_entity_batch(name_batch, name_batch_num, output_dir,
                                            'wikiname', WIKINAME_SCHEMA)
                    total_name += n or 0
                    name_batch = []
                    name_batch_num += 1

        pbar.update(len(lines))

    # Flush remaining
    if nelma_batch:
        n = _write_entity_batch(nelma_batch, nelma_batch_num, output_dir,
                                'wikinelma', WIKINELMA_SCHEMA)
        total_ent += n or 0
    if per_batch:
        n = _write_person_batch(per_batch, per_batch_num, output_dir)
        total_per += n or 0
    if loc_batch:
        n = _write_loc_batch(loc_batch, loc_batch_num, output_dir)
        total_loc += n or 0
    if org_batch:
        n = _write_org_batch(org_batch, org_batch_num, output_dir)
        total_org += n or 0
    if name_batch:
        n = _write_entity_batch(name_batch, name_batch_num, output_dir,
                                'wikiname', WIKINAME_SCHEMA)
        total_name += n or 0

    fin.close()
    if compressed and proc is not None:
        proc.wait()
    wikil_out.close()
    pool.close()
    pool.join()
    pbar.close()
    _fob = None

    logger.info(f'Stage 1 done: {total_ent} entities, {total_per} persons, '
                f'{total_loc} locations, {total_org} orgs, {total_name} names')


# ---------------------------------------------------------------------------
# Stage 1.5: Enrich wikiper with resolved country codes
# ---------------------------------------------------------------------------

# CC signal weights for cc_primary aggregation
_CC_WEIGHTS = {
    'citizenship': 5, 'birthplace': 3, 'deathplace': 2, 'residence': 1.5,
    'work_location': 1, 'education': 1, 'employer': 1,
    # 'native_language': 2 -- REMOVED. It fed cc_primary from a field that resolved
    # every language to the alphabetically-first country speaking it. Contained but
    # real: 9,609 rows had cc_primary == native_language_cc, 406 of them contradicted
    # a recorded birthplace. Citizenship and birthplace outweighed it elsewhere.
}


def run_stage1_5(output_dir):
    """Stage 1.5: Build QID→CC lookups from loc/org, enrich wikiper with resolved CCs."""
    import glob as glob_mod
    logger.info('Stage 1.5: Building QID→CC lookups and enriching person parquet...')

    # --- Phase A: Build QID→CC from wikinelma loc/org rows ---
    # Seed the place QID -> CC map from wikiloc, which already carries a resolved
    # `country_cc` (12,054,705 of 12,108,213 rows = 99.6%).
    #
    # Why this is here: `q2cc` (wiki_location.py) is a hardcoded map of ~250 COUNTRY
    # QIDs, augmented at import from `wiki_loc.jsonl.gz` -- a PLACE QID -> country map
    # that no longer exists on this box ("missing q2cc" at import). Without it, a
    # birthplace could only resolve if wikinelma happened to carry a country/admin chain
    # for it, and birthplace_cc resolution fell from 3,733,969/3,784,243 = 98.7% in the
    # March extract to 2,386,613/3,784,302 = 63.1% in the June one. That regression sat
    # unnoticed in /data/wikidata/wikiper_*.parquet for ~3 months and cost ~55,000
    # detectable migrants (203,142 -> 148,280 on the birth != citizenship rule).
    #
    # wikiloc holds the same information the missing file did, already resolved, so it
    # is used directly instead of being reconstructed.
    loc_qid2cc = dict(q2cc)  # seed with the hardcoded country QID→CC
    _loc_files = sorted(glob_mod.glob(os.path.join(output_dir, 'wikiloc_*.parquet')))
    _seeded = 0
    for _fp in _loc_files:
        _tb = pq.read_table(_fp, columns=['wiki_id', 'country_cc'])
        for _wid, _cc in zip(_tb.column('wiki_id').to_pylist(),
                             _tb.column('country_cc').to_pylist()):
            if _cc and _wid not in loc_qid2cc:
                loc_qid2cc[_wid] = 'GB' if _cc == 'UK' else _cc
                _seeded += 1
    logger.info(f'  Phase A: seeded {_seeded:,} place QID→CC from {len(_loc_files)} wikiloc files')
    org_qid2cc = {}

    nelma_files = sorted(glob_mod.glob(os.path.join(output_dir, 'wikinelma_*.parquet')))
    if not nelma_files:
        logger.error(f'No wikinelma parquet files in {output_dir}')
        return

    logger.info(f'  Phase A: Reading {len(nelma_files)} wikinelma files for loc/org QID→CC...')
    for fpath in tqdm(nelma_files, desc='Stage 1.5A: wikinelma'):
        table = pq.read_table(fpath, columns=['wiki_id', 'type', 'country', 'headquarter', 'admin'])
        for row in table.to_pylist():
            wiki_id = row['wiki_id']
            row_type = row['type']
            if row_type == 'loc':
                if wiki_id in loc_qid2cc:
                    continue
                # Try country field first
                for qid in _as_list(row.get('country')):
                    qid_clean = qid[5:] if qid.startswith('WIKI_') else qid
                    cc = q2cc.get(qid_clean)
                    if cc:
                        loc_qid2cc[wiki_id] = 'GB' if cc == 'UK' else cc
                        break
                else:
                    # Try admin (P131) as fallback
                    for qid in _as_list(row.get('admin')):
                        qid_clean = qid[5:] if qid.startswith('WIKI_') else qid
                        cc = q2cc.get(qid_clean)
                        if cc:
                            loc_qid2cc[wiki_id] = 'GB' if cc == 'UK' else cc
                            break
            elif row_type == 'org':
                if wiki_id in org_qid2cc:
                    continue
                for field in ('country', 'headquarter'):
                    for qid in _as_list(row.get(field)):
                        qid_clean = qid[5:] if qid.startswith('WIKI_') else qid
                        cc = q2cc.get(qid_clean)
                        if cc:
                            org_qid2cc[wiki_id] = 'GB' if cc == 'UK' else cc
                            break
                    if wiki_id in org_qid2cc:
                        break

    logger.info(f'  Phase A done: {len(loc_qid2cc)} loc QID→CC, {len(org_qid2cc)} org QID→CC')

    # native_language_cc is NOT resolved any more. The old reverse lookup walked a
    # cc-keyed dict and kept the FIRST country claiming each language ("most likely
    # CC" in name only), so every language collapsed to the alphabetically-first
    # country that speaks it: English→AS, German→AT, Portuguese→AO, Spanish→AR,
    # French/Dutch→BE, Russian→BY, Korean→KP, Italian→VA, Serbo-Croatian→BA.
    # Measured 2026-08-31 on the shipped parquets: 10 distinct values over 205,308
    # rows, agreeing with a known birthplace 4,704/156,032 = 3.0% of the time.
    #
    # A language is not a country and the mapping is not recoverable by picking a
    # better single answer -- so keep `native_language_qids`, which is correct, and
    # let the consumer decide. Same principle as ethnic_group_qids (P172).
    def _resolve_lang_cc(qid):  # noqa: ARG001 - retained so callers stay valid
        return None

    # Combined lookup for education/employer QIDs
    # Places must resolve through BOTH maps, not just loc_qid2cc.
    #
    # wikinelma types a city as `org`, not `loc` -- a municipality is, formally, an
    # administrative organisation -- so every major world city lands in org_qid2cc and a
    # birthplace resolved only against loc_qid2cc silently fails. Measured 2026-08-31:
    # 65,953 birthplace QIDs were unresolvable, 60,040 of them typed `org`, and the top of
    # that list is Q1085 Prague (32,418 persons), Q1741 Vienna (29,511), Q64 Berlin
    # (28,760), Q90 Paris (27,812), Q1490 Tokyo (22,377), Q84 London (20,709), Q220 Rome,
    # Q1492 Barcelona. Only 92 of the 65,953 appear in wikiloc at all.
    #
    # The combined map already existed for education/employer; birthplace, deathplace,
    # residence and work_location were simply never switched over to it.
    combined_qid2cc = {**loc_qid2cc, **org_qid2cc}

    # --- Phase B: Enrich wikiper files ---
    per_files = sorted(glob_mod.glob(os.path.join(output_dir, 'wikiper_*.parquet')))
    if not per_files:
        logger.error(f'No wikiper parquet files in {output_dir}')
        return

    logger.info(f'  Phase B: Enriching {len(per_files)} wikiper files...')
    total_enriched = 0
    total_cc_resolved = 0

    for fpath in tqdm(per_files, desc='Stage 1.5B: wikiper'):
        table = pq.read_table(fpath)
        rows = table.to_pylist()
        enriched_rows = []

        for row in rows:
            # Birthplace CC
            bp_qid = row.get('birthplace_qid')
            if bp_qid and not row.get('birthplace_cc'):
                row['birthplace_cc'] = combined_qid2cc.get(bp_qid)

            # Deathplace CC
            dp_qid = row.get('deathplace_qid')
            if dp_qid and not row.get('deathplace_cc'):
                row['deathplace_cc'] = combined_qid2cc.get(dp_qid)

            # Residence CCs
            res_qids = _as_list(row.get('residence_qids'))
            if res_qids:
                res_ccs = [combined_qid2cc.get(q) for q in res_qids]
                res_ccs = [c for c in res_ccs if c]
                row['residence_cc'] = list(dict.fromkeys(res_ccs)) or None

            # Work location CCs
            wl_qids = _as_list(row.get('work_location_qids'))
            if wl_qids:
                wl_ccs = [combined_qid2cc.get(q) for q in wl_qids]
                wl_ccs = [c for c in wl_ccs if c]
                row['work_location_cc'] = list(dict.fromkeys(wl_ccs)) or None

            # Education CCs
            edu_entries = _as_list(row.get('education'))
            if edu_entries:
                edu_ccs = []
                for entry in edu_entries:
                    qid = entry.get('qid') if isinstance(entry, dict) else None
                    if qid:
                        cc = combined_qid2cc.get(qid)
                        if cc and cc not in edu_ccs:
                            edu_ccs.append(cc)
                row['education_cc'] = list(dict.fromkeys(edu_ccs)) or None

            # Employer CCs
            emp_entries = _as_list(row.get('employers'))
            if emp_entries:
                emp_ccs = []
                for entry in emp_entries:
                    qid = entry.get('qid') if isinstance(entry, dict) else None
                    if qid:
                        cc = combined_qid2cc.get(qid)
                        if cc and cc not in emp_ccs:
                            emp_ccs.append(cc)
                row['employer_cc'] = list(dict.fromkeys(emp_ccs)) or None

            # Native language CC
            nl_qids = _as_list(row.get('native_language_qids'))
            if nl_qids:
                for qid in nl_qids:
                    cc = _resolve_lang_cc(qid)
                    if cc:
                        row['native_language_cc'] = cc
                        break

            # Compute cc_primary via weighted aggregation
            cc_scores = Counter()
            for cc in _as_list(row.get('citizenship_cc')):
                cc_scores[cc] += _CC_WEIGHTS['citizenship']
            if row.get('birthplace_cc'):
                cc_scores[row['birthplace_cc']] += _CC_WEIGHTS['birthplace']
            if row.get('deathplace_cc'):
                cc_scores[row['deathplace_cc']] += _CC_WEIGHTS['deathplace']
            for cc in _as_list(row.get('residence_cc')):
                cc_scores[cc] += _CC_WEIGHTS['residence']
            for cc in _as_list(row.get('work_location_cc')):
                cc_scores[cc] += _CC_WEIGHTS['work_location']
            for cc in _as_list(row.get('education_cc')):
                cc_scores[cc] += _CC_WEIGHTS['education']
            for cc in _as_list(row.get('employer_cc')):
                cc_scores[cc] += _CC_WEIGHTS['employer']
            if row.get('native_language_cc'):
                cc_scores[row['native_language_cc']] += _CC_WEIGHTS['native_language']

            if cc_scores:
                best_cc, best_score = cc_scores.most_common(1)[0]
                total_score = sum(cc_scores.values())
                row['cc_primary'] = best_cc
                row['cc_confidence'] = round(best_score / total_score, 3) if total_score > 0 else None
                total_cc_resolved += 1

            enriched_rows.append(row)

        # Write enriched file (overwrite)
        _write_person_batch(enriched_rows, int(os.path.basename(fpath).split('_')[1].split('.')[0]),
                            output_dir)
        total_enriched += len(enriched_rows)

    logger.info(f'  Stage 1.5 persons done: {total_enriched} processed, '
                f'{total_cc_resolved} with cc_primary resolved')

    # --- Phase C: Enrich wikiloc files (admin_cc from loc_qid2cc) ---
    loc_files = sorted(glob_mod.glob(os.path.join(output_dir, 'wikiloc_*.parquet')))
    if loc_files:
        logger.info(f'  Phase C: Enriching {len(loc_files)} wikiloc files...')
        total_loc_enriched = 0
        for fpath in tqdm(loc_files, desc='Stage 1.5C: wikiloc'):
            table = pq.read_table(fpath)
            rows = table.to_pylist()
            for row in rows:
                # Resolve admin_cc from first admin QID
                admin_qids = _as_list(row.get('admin_qids'))
                if admin_qids and not row.get('admin_cc'):
                    for aq in admin_qids:
                        cc = loc_qid2cc.get(aq)
                        if cc:
                            row['admin_cc'] = cc
                            break
                # Fill country_cc from admin if missing
                if not row.get('country_cc') and row.get('admin_cc'):
                    row['country_cc'] = row['admin_cc']
            batch_num = int(os.path.basename(fpath).split('_')[1].split('.')[0])
            _write_loc_batch(rows, batch_num, output_dir)
            total_loc_enriched += len(rows)
        logger.info(f'  Phase C done: {total_loc_enriched} locations enriched')

    # --- Phase D: Enrich wikiorg files ---
    org_files = sorted(glob_mod.glob(os.path.join(output_dir, 'wikiorg_*.parquet')))
    if org_files:
        logger.info(f'  Phase D: Enriching {len(org_files)} wikiorg files...')
        total_org_enriched = 0
        for fpath in tqdm(org_files, desc='Stage 1.5D: wikiorg'):
            table = pq.read_table(fpath)
            rows = table.to_pylist()
            for row in rows:
                # headquarters_cc
                hq_qid = row.get('headquarters_qid')
                if hq_qid and not row.get('headquarters_cc'):
                    row['headquarters_cc'] = loc_qid2cc.get(hq_qid)
                # formation_location_cc
                fl_qid = row.get('formation_location_qid')
                if fl_qid and not row.get('formation_location_cc'):
                    row['formation_location_cc'] = loc_qid2cc.get(fl_qid)
                # parent_org_cc
                po_qid = row.get('parent_org_qid')
                if po_qid and not row.get('parent_org_cc'):
                    row['parent_org_cc'] = combined_qid2cc.get(po_qid)
                # Fill country_cc from headquarters if missing
                if not row.get('country_cc') and row.get('headquarters_cc'):
                    row['country_cc'] = row['headquarters_cc']
            batch_num = int(os.path.basename(fpath).split('_')[1].split('.')[0])
            _write_org_batch(rows, batch_num, output_dir)
            total_org_enriched += len(rows)
        logger.info(f'  Phase D done: {total_org_enriched} orgs enriched')

    logger.info('Stage 1.5 complete.')


# ---------------------------------------------------------------------------
# Stage 2: wikinelma parquet → ML training parquet
# ---------------------------------------------------------------------------

_augmenter = None


def _init_augmenter():
    global _augmenter
    from augment import MultilingualNameAugmenter
    _augmenter = MultilingualNameAugmenter()


def _as_list(val):
    """Decode a value that may be a JSON string, list, or None into a list."""
    if val is None:
        return []
    if isinstance(val, list):
        return val
    if isinstance(val, str):
        try:
            parsed = orjson.loads(val)
            return parsed if isinstance(parsed, list) else []
        except Exception:
            return []
    return []


def _as_dict(val):
    """Decode a value that may be a JSON string, dict, or None into a dict."""
    if val is None:
        return {}
    if isinstance(val, dict):
        return val
    if isinstance(val, str):
        try:
            parsed = orjson.loads(val)
            return parsed if isinstance(parsed, dict) else {}
        except Exception:
            return {}
    return {}


def _process_nelma_record(json_line):
    """Process a single wikinelma JSON record into ML training records.

    Accepts either a JSON string or a dict.
    """
    try:
        aug = _augmenter
        if isinstance(json_line, (str, bytes)):
            j = orjson.loads(json_line)
        else:
            j = json_line  # already a dict (from parquet)

        tip = j['type']

        # Determine country
        if tip == 'per':
            cc, _ = get_wiki_cc({
                k: _as_list(v1) for k, v1 in j.items() if k in cc_weights
            })
            gender = _as_list(j.get('gender'))
            if gender == ['WIKI_Q6581097']:
                tip = 'per_1'
            elif gender == ['WIKI_Q6581072']:
                tip = 'per_2'
        elif tip == 'loc':
            if j.get('wiki_id', '') in q2cc:
                cc = q2cc[j['wiki_id']]
            else:
                cc, _ = get_wiki_cc({
                    'country': _as_list(j.get('country')),
                    'headquarter': _as_list(j.get('admin')),
                })
        elif tip == 'org':
            cc, _ = get_wiki_cc({
                'country': _as_list(j.get('country')),
                'headquarter': _as_list(j.get('headquarter')),
            })
        else:
            return []

        if not cc:
            return []
        if cc == 'UK':
            cc = 'GB'

        # Language info
        native_lang = None
        langs = Counter()
        native_language = _as_list(j.get('native_language'))
        if native_language:
            native_langs = [iso2w[q[5:]][:2] for q in native_language if q[5:] in iso2w]
            langs.update(native_langs * 3)

        cc_info = cc2lang.get(cc.upper())
        if cc_info:
            for main_lang in cc_info['main']:
                langs[main_lang] += 2
            langs.update(cc_info['other'])

        # Parse labels
        labels = _as_dict(j.get('labels'))

        # Collect names
        names = {}
        lng_max = 0
        langs_most_common = langs.most_common()
        for lng, f in langs_most_common:
            if f < lng_max:
                break
            if lng in labels:
                for name in labels[lng]:
                    if name not in names:
                        scr = get_script(name)
                        if tip and cc and lng and scr:
                            names[name] = (tip, cc, lng, scr)
            lng_max = f

        name_native = _as_list(j.get('name_native'))
        if name_native and name_native[0] not in names:
            name = name_native[0]
            scr = get_script(name)
            if native_lang:
                lng = native_lang
            if tip and cc and lng and scr:
                names[name] = (tip, cc, lng, scr)

        # English transliteration
        if tip in ('per', 'per_1', 'per_2', 'org') and langs_most_common and langs_most_common[0][0] != 'en':
            if 'en' in labels:
                for lab in labels['en']:
                    if lab.isascii() and lab not in names:
                        names[lab] = (tip, cc, langs_most_common[0][0], 'Latn')

        # Name parts for persons
        name_parts = {}
        if tip[:3] == 'per':
            for tip_key in ('fn', 'ln', 'pat', 'nick', 'title', 'sufix', 'position', 'affiliation'):
                resolved_key = tip_key
                if tip_key in ('position', 'sufix', 'affiliation'):
                    resolved_key = 'title'
                if resolved_key not in tag_set:
                    continue
                wiki_ids = _as_list(j.get(tip_key))
                for wiki_id in wiki_ids:
                    if not isinstance(wiki_id, str) or len(wiki_id) < 7:
                        continue
                    for label in qid_lab_get(int(wiki_id[6:])):
                        if label not in name_parts:
                            name_parts[label] = resolved_key
                        elif name_parts[label] != resolved_key:
                            name_parts.pop(label)
                        if resolved_key == 'fn' and len(label) > 1:
                            name_parts[label[0] + '.'] = resolved_key

        # Augmentation
        new_names = {}
        n_new_names = 0
        if aug:
            for name, v in names.items():
                name_type = 'human' if v[0][:3] == 'per' else ('organization' if v[0] == 'org' else 'location')
                for new_name in aug.augment(name, lang_code=v[2], name_type=name_type):
                    if new_name not in names and new_name not in new_names:
                        new_names[new_name] = v
                        n_new_names += 1
            names.update(new_names)

        # Build output records
        rec = []
        for name, v1 in names.items():
            tags = ''
            if v1[0][:3] == 'per':
                if name_parts:
                    try:
                        tags = parse_known_parts(name, name_parts)
                        tags = spans_to_tags(name, tags) if tags else ''
                    except Exception:
                        continue
            elif v1[0][:3] in ('org', 'loc'):
                ent_tag = v1[0][:3]
                tag_list = ['0'] * len(name)
                i = 0
                while i < len(name):
                    if not name[i].isspace():
                        start = i
                        while i < len(name) and not name[i].isspace():
                            i += 1
                        tag_list[start] = tag_to_char[(ent_tag, True)]
                        for ci in range(start + 1, i):
                            tag_list[ci] = tag_to_char[(ent_tag, False)]
                    else:
                        i += 1
                tags = ''.join(tag_list)

            d = {'name': name, 'tags': tags, 'type': v1[0],
                 'cc': v1[1], 'lang': v1[2], 'script': v1[3]}
            rec.append(d)
            if aug and n_new_names > 0 and name not in new_names:
                rec.append(d)
                n_new_names -= 2

        return rec
    except Exception as e:
        logger.error(f'process_nelma_record error: {e}')
        return []


def _process_record_wrapper(line):
    return _process_nelma_record(line)


def _write_ml_batch(batch_data, batch_num, output_dir):
    """Write ML training batch to parquet."""
    flat = [item for sublist in batch_data if sublist for item in sublist]
    if not flat:
        return 0
    cols = {f.name: [] for f in ML_SCHEMA}
    for row in flat:
        for k, v in row.items():
            cols[k].append(v)
    table = pa.table(cols, schema=ML_SCHEMA)
    pq.write_table(table, os.path.join(output_dir, f'wiki_{batch_num:04d}.parquet'))
    return table.num_rows


def run_stage2_from_jsonl(input_file, output_dir, num_processes, batch_size, augment=False,
                          sequential=False):
    """Stage 2: Process wikinelma jsonl.gz → ML training parquet."""
    logger.info(f'Stage 2: Processing wikinelma → ML parquet ({"sequential" if sequential else "parallel"})...')

    # Pre-load shared data
    _ = data_manager.qid_lab_get(1)

    if augment and not sequential:
        initializer = _init_augmenter
    else:
        initializer = None

    augmenter = None
    if augment and sequential:
        from augment import MultilingualNameAugmenter
        augmenter = MultilingualNameAugmenter()

    batch_num = 0
    total_rows = 0

    with gzip.open(input_file, 'rt') as f:
        if not sequential:
            pool = Pool(processes=num_processes, initializer=initializer)

        pbar = tqdm(desc='Stage 2: ML records')
        while True:
            batch = list(islice(f, batch_size))
            if not batch:
                break
            if sequential:
                results = [_process_nelma_record(line) for line in batch]
            else:
                results = list(pool.imap_unordered(_process_record_wrapper, batch, chunksize=100))
            n = _write_ml_batch(results, batch_num, output_dir)
            total_rows += n
            batch_num += 1
            pbar.update(len(batch))
        pbar.close()

        if not sequential:
            pool.close()
            pool.join()

    logger.info(f'Stage 2 done: {total_rows} ML records in {batch_num} files')


def run_stage2_from_parquet(input_pattern, output_dir, num_processes, batch_size, augment=False,
                            sequential=False):
    """Stage 2: Process wikinelma parquet files → ML training parquet."""
    import glob
    logger.info('Stage 2: Processing wikinelma parquet → ML parquet...')

    _ = data_manager.qid_lab_get(1)

    if augment and not sequential:
        initializer = _init_augmenter
    else:
        initializer = None

    augmenter_inst = None
    if augment and sequential:
        from augment import MultilingualNameAugmenter
        augmenter_inst = MultilingualNameAugmenter()

    files = sorted(glob.glob(input_pattern))
    if not files:
        logger.error(f'No files matching {input_pattern}')
        return

    batch_num = 0
    total_rows = 0
    pool = None if sequential else Pool(processes=num_processes, initializer=initializer)

    for fpath in tqdm(files, desc='Stage 2: parquet files'):
        table = pq.read_table(fpath)
        rows = table.to_pylist()

        # Process in sub-batches
        for i in range(0, len(rows), batch_size):
            chunk = rows[i:i + batch_size]
            if sequential:
                results = [_process_nelma_record(row) for row in chunk]
            else:
                # Serialize rows to JSON for pool workers
                json_lines = [orjson.dumps(row).decode() for row in chunk]
                results = list(pool.imap_unordered(_process_record_wrapper, json_lines, chunksize=100))

            n = _write_ml_batch(results, batch_num, output_dir)
            total_rows += n
            batch_num += 1

    if pool:
        pool.close()
        pool.join()

    logger.info(f'Stage 2 done: {total_rows} ML records in {batch_num} files')


# ---------------------------------------------------------------------------
# Stage 3: Build trie + sparse matrices from wikil.jsonl.gz
# ---------------------------------------------------------------------------

def _read_jsonl_chunks(path, chunk_bytes=150_000_000):
    """Yield chunks of lines from a gzipped JSONL file."""
    fi = gzip.open(path, 'rb')
    while True:
        tmp = fi.readlines(chunk_bytes)
        if not tmp:
            break
        yield tmp
    fi.close()


# Structured dtype for label index entries
_ENTRY_DTYPE = np.dtype([('id', np.int32), ('lang_id', np.int16), ('is_main', np.bool_)])


def run_stage3(wikil_path, output_data_dir):
    """Stage 3: Build label index using Marisa Trie + NumPy flat arrays.

    Produces memory-mappable arrays for fast QID↔label lookups without scipy.
    """
    import marisa_trie
    import json as _json

    logger.info('Stage 3: Building label index (Marisa Trie + NumPy)...')
    os.makedirs(output_data_dir, exist_ok=True)

    # --- Pass 1: Collect unique labels + languages, count entries, descriptions ---
    logger.info('  Pass 1: Collecting labels, languages, counts...')
    labels_set = set()
    langs_set = set()
    qid_counts = Counter()      # qid → number of (label, lang) pairs
    label_counts = Counter()    # label_str → number of (qid, lang) pairs
    desc_map = {}               # qid → en description string
    max_qid = 0
    num_ent = 0

    for chunk in tqdm(_read_jsonl_chunks(wikil_path), desc='Pass 1'):
        for line in chunk:
            j = orjson.loads(line)
            wikiid = j.get('wiki_id', '')
            if not wikiid or wikiid[0] != 'Q':
                continue
            qid = int(wikiid[1:])
            if qid > max_qid:
                max_qid = qid
            num_ent += 1

            for lab_text, entries in j.items():
                if lab_text == 'wiki_id':
                    continue
                nl = lab_text.lower().strip()
                if not nl:
                    continue
                labels_set.add(nl)
                try:
                    for entry_type, lang in entries:
                        lang_key = lang[:2] if (lang and len(lang) > 2 and lang[2] == '-') else lang
                        if lang_key:
                            langs_set.add(lang_key)
                            qid_counts[qid] += 1
                            label_counts[nl] += 1
                except (TypeError, ValueError):
                    pass

    logger.info(f'  Found {len(labels_set)} labels, {len(langs_set)} langs, '
                f'{num_ent} entities, max QID={max_qid}')

    # Build tries
    label_trie = marisa_trie.Trie(labels_set)
    labels_set = None
    label_trie.save(os.path.join(output_data_dir, 'labels.marisa'))
    logger.info(f'  Label trie: {len(label_trie)} entries')

    lang_trie = marisa_trie.Trie(langs_set)
    langs_set = None
    lang_trie.save(os.path.join(output_data_dir, 'lang_ids.marisa'))
    logger.info(f'  Language trie: {len(lang_trie)} entries')

    # Pre-allocate offset arrays
    total_entries = sum(qid_counts.values())
    logger.info(f'  Total index entries: {total_entries}')

    q2l_offsets = np.zeros(max_qid + 2, dtype=np.int64)
    for qid, cnt in qid_counts.items():
        q2l_offsets[qid + 1] = cnt
    np.cumsum(q2l_offsets, out=q2l_offsets)
    qid_counts = None

    l2q_offsets = np.zeros(len(label_trie) + 1, dtype=np.int64)
    for nl, cnt in label_counts.items():
        lid = label_trie[nl]
        l2q_offsets[lid + 1] = cnt
    np.cumsum(l2q_offsets, out=l2q_offsets)
    label_counts = None

    # Pre-allocate data arrays
    q2l_data = np.zeros(total_entries, dtype=_ENTRY_DTYPE)
    l2q_data = np.zeros(total_entries, dtype=_ENTRY_DTYPE)
    q2l_pos = q2l_offsets[:-1].copy()   # write cursors
    l2q_pos = l2q_offsets[:-1].copy()

    # --- Pass 2: Fill data arrays + collect descriptions ---
    logger.info('  Pass 2: Filling index arrays...')
    for chunk in tqdm(_read_jsonl_chunks(wikil_path), desc='Pass 2'):
        for line in chunk:
            j = orjson.loads(line)
            wikiid = j.get('wiki_id', '')
            if not wikiid or wikiid[0] != 'Q':
                continue
            qid = int(wikiid[1:])

            for lab_text, entries in j.items():
                if lab_text == 'wiki_id':
                    continue
                nl = lab_text.lower().strip()
                if not nl or nl not in label_trie:
                    continue
                lid = label_trie[nl]
                try:
                    for entry_type, lang in entries:
                        lang_key = lang[:2] if (lang and len(lang) > 2 and lang[2] == '-') else lang
                        if not lang_key or lang_key not in lang_trie:
                            continue
                        lang_id = lang_trie[lang_key]
                        is_main = (entry_type == 'l')

                        # QID→label
                        idx = q2l_pos[qid]
                        q2l_data[idx] = (lid, lang_id, is_main)
                        q2l_pos[qid] = idx + 1

                        # Label→QID
                        idx2 = l2q_pos[lid]
                        l2q_data[idx2] = (qid, lang_id, is_main)
                        l2q_pos[lid] = idx2 + 1
                except (TypeError, ValueError):
                    pass

    q2l_pos = None
    l2q_pos = None

    # Save arrays
    np.save(os.path.join(output_data_dir, 'qid2label_offsets.npy'), q2l_offsets)
    np.save(os.path.join(output_data_dir, 'qid2label_data.npy'), q2l_data)
    np.save(os.path.join(output_data_dir, 'label2qid_offsets.npy'), l2q_offsets)
    np.save(os.path.join(output_data_dir, 'label2qid_data.npy'), l2q_data)
    logger.info('  QID↔label arrays saved')

    q2l_offsets = q2l_data = l2q_offsets = l2q_data = None

    # --- Build description index from wikiper/wikinelma descriptions ---
    logger.info('  Building description index...')
    import glob as _glob

    # Collect en descriptions from wikiper parquet (has en_description field)
    per_dir = os.path.dirname(wikil_path) or output_data_dir
    desc_texts = {}  # qid → en desc bytes
    for pattern in ('wikiper_*.parquet', 'wikiloc_*.parquet', 'wikiorg_*.parquet'):
        for fpath in sorted(_glob.glob(os.path.join(per_dir, pattern))):
            try:
                table = pq.read_table(fpath, columns=['wiki_id', 'en_description'])
                for row in table.to_pylist():
                    desc = row.get('en_description')
                    if desc:
                        qid = int(row['wiki_id'][1:])
                        if qid not in desc_texts:
                            desc_texts[qid] = desc.encode('utf-8')
            except Exception:
                pass

    # Build offset/data arrays for descriptions
    desc_offsets = np.zeros(max_qid + 2, dtype=np.int64)
    total_desc_bytes = sum(len(v) for v in desc_texts.values())
    desc_data = np.zeros(total_desc_bytes, dtype=np.uint8)

    pos = 0
    for qid in range(max_qid + 1):
        desc_offsets[qid] = pos
        if qid in desc_texts:
            b = desc_texts[qid]
            desc_data[pos:pos + len(b)] = list(b)
            pos += len(b)
    desc_offsets[max_qid + 1] = pos

    np.save(os.path.join(output_data_dir, 'desc_offsets.npy'), desc_offsets)
    np.save(os.path.join(output_data_dir, 'desc_data.npy'), desc_data)
    logger.info(f'  Description index saved: {len(desc_texts)} descriptions, {total_desc_bytes} bytes')

    # Save metadata
    meta = {'max_qid': max_qid, 'num_labels': len(label_trie),
            'num_langs': len(lang_trie), 'total_entries': total_entries}
    with open(os.path.join(output_data_dir, 'label_index_meta.json'), 'w') as fo:
        _json.dump(meta, fo)

    logger.info('Stage 3 done.')


# ---------------------------------------------------------------------------
# Download
# ---------------------------------------------------------------------------

def download_wikidata_dump():
    """Download the latest Wikidata dump if not present."""
    if os.path.exists(WIKIDATA_DUMP_PATH):
        logger.info(f'Dump already exists at {WIKIDATA_DUMP_PATH}')
        return
    os.makedirs(BASE_DIR, exist_ok=True)
    logger.info(f'Downloading to {WIKIDATA_DUMP_PATH}...')
    try:
        subprocess.run(['wget', '-c', '-O', WIKIDATA_DUMP_PATH, WIKIDATA_DUMP_URL], check=True)
        logger.info('Download complete.')
    except subprocess.CalledProcessError as e:
        logger.error(f'Download failed: {e}')
        if os.path.exists(WIKIDATA_DUMP_PATH):
            os.remove(WIKIDATA_DUMP_PATH)
        raise


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

def main():
    parser = argparse.ArgumentParser(
        description='Unified Wikidata processing pipeline.',
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  # Full pipeline
  python process_wikidata.py --stage all --download

  # Stage 1 only
  python process_wikidata.py --stage 1 --input /backup/wikidata/latest-all.json.gz

  # Stage 2 from existing jsonl
  python process_wikidata.py --stage 2 --input /backup/wikidata/wikinelma.jsonl.gz

  # Stage 2 from parquet
  python process_wikidata.py --stage 2 --input-parquet '/backup/wikidata/wikinelma_*.parquet'

  # Stage 3: build trie/sparse
  python process_wikidata.py --stage 3 --input /backup/wikidata/wikil.jsonl.gz
""")
    parser.add_argument('--stage', type=str, default='all', choices=['1', '1.5', '2', '3', 'all'],
                        help='Pipeline stage to run (default: all)')
    parser.add_argument('--download', action='store_true',
                        help='Download Wikidata dump before processing')
    parser.add_argument('--input', type=str, default=None,
                        help='Input file (stage 1: raw dump, stage 2: wikinelma jsonl.gz, stage 3: wikil.jsonl.gz)')
    parser.add_argument('--input-parquet', type=str, default=None,
                        help='Input parquet glob pattern for stage 2 (e.g. "wikinelma_*.parquet")')
    parser.add_argument('--output-dir', type=str, default=None,
                        help=f'Output directory (default: {BASE_DIR})')
    parser.add_argument('--ml-output-dir', type=str, default=None,
                        help=f'ML parquet output directory (default: {OUTPUT_DIR})')
    parser.add_argument('--data-dir', type=str, default=None,
                        help=f'Trie/sparse data directory (default: {DATA_DIR})')
    parser.add_argument('--num-processes', type=int, default=DEFAULT_NUM_PROCESSES,
                        help=f'Worker processes (default: {DEFAULT_NUM_PROCESSES})')
    parser.add_argument('--batch-size', type=int, default=DEFAULT_BATCH_SIZE,
                        help=f'Batch size for stage 2 (default: {DEFAULT_BATCH_SIZE})')
    parser.add_argument('--augment', action='store_true',
                        help='Enable name augmentation in stage 2')
    parser.add_argument('--sequential', action='store_true',
                        help='Use sequential processing in stage 2')

    args = parser.parse_args()

    logging.basicConfig(
        level=logging.INFO,
        format='%(asctime)s - %(levelname)s - %(message)s',
        handlers=[
            logging.StreamHandler(),
            logging.FileHandler('process_wikidata.log', mode='w'),
        ]
    )

    output_dir = args.output_dir or BASE_DIR
    ml_output_dir = args.ml_output_dir or OUTPUT_DIR
    data_dir = args.data_dir or str(DATA_DIR)
    os.makedirs(output_dir, exist_ok=True)
    os.makedirs(ml_output_dir, exist_ok=True)

    if args.download:
        download_wikidata_dump()

    stage = args.stage

    if stage in ('1', 'all'):
        input_file = args.input or WIKIDATA_DUMP_PATH
        run_stage1(input_file, output_dir, args.num_processes)

    if stage in ('1.5', 'all'):
        run_stage1_5(output_dir)

    if stage in ('2', 'all'):
        if args.input_parquet:
            run_stage2_from_parquet(
                args.input_parquet, ml_output_dir, args.num_processes,
                args.batch_size, augment=args.augment, sequential=args.sequential)
        else:
            input_file = args.input or os.path.join(output_dir, 'wikinelma.jsonl.gz')
            # If stage 1 just ran, the data is in parquet, not jsonl
            # Check if parquet files exist
            import glob
            parquet_files = sorted(glob.glob(os.path.join(output_dir, 'wikinelma_*.parquet')))
            if parquet_files:
                run_stage2_from_parquet(
                    os.path.join(output_dir, 'wikinelma_*.parquet'),
                    ml_output_dir, args.num_processes, args.batch_size,
                    augment=args.augment, sequential=args.sequential)
            elif os.path.exists(input_file):
                run_stage2_from_jsonl(
                    input_file, ml_output_dir, args.num_processes,
                    args.batch_size, augment=args.augment, sequential=args.sequential)
            else:
                logger.error(f'No input found for stage 2. Tried parquet in {output_dir} '
                             f'and jsonl at {input_file}')

    if stage in ('3', 'all'):
        wikil_path = args.input or os.path.join(output_dir, 'wikil.jsonl.gz')
        run_stage3(wikil_path, data_dir)

    logger.info('Pipeline complete.')


if __name__ == '__main__':
    main()
