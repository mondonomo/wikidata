#!/usr/bin/env python3
"""Test the unified process_wikidata.py pipeline on synthetic data."""

import gzip
import json
import logging
import os
import sys
import tempfile
import time

os.chdir(os.path.dirname(os.path.abspath(__file__)))

PYTHON = sys.executable
logging.basicConfig(level=logging.INFO, format='%(message)s')
log = logging.getLogger('test')


def make_raw_wikidata_entity(qid, ent_type=None, name_en='Test', name_de=None,
                              p31_ids=None, extra_claims=None):
    """Create a raw Wikidata JSON entity (as it appears in latest-all.json.gz)."""
    entity = {
        'type': 'item',
        'id': qid,
        'labels': {'en': {'value': name_en, 'language': 'en'}},
        'descriptions': {'en': {'value': f'Description of {name_en}'}},
        'aliases': {},
        'claims': {},
    }
    if name_de:
        entity['labels']['de'] = {'value': name_de, 'language': 'de'}

    if p31_ids:
        entity['claims']['P31'] = [
            {'mainsnak': {'datavalue': {'type': 'wikibase-entityid', 'value': {'id': pid}}}}
            for pid in p31_ids
        ]

    # Person: add gender + country
    if ent_type == 'per':
        entity['claims'].setdefault('P31', []).append(
            {'mainsnak': {'datavalue': {'type': 'wikibase-entityid', 'value': {'id': 'Q5'}}}})
        entity['claims']['P21'] = [
            {'mainsnak': {'datavalue': {'type': 'wikibase-entityid', 'value': {'id': 'Q6581097'}}}}]
        entity['claims']['P27'] = [
            {'mainsnak': {'datavalue': {'type': 'wikibase-entityid', 'value': {'id': 'Q30'}}}}]
        entity['claims']['P735'] = [
            {'mainsnak': {'datavalue': {'type': 'wikibase-entityid', 'value': {'id': 'Q12345'}}}}]
        entity['claims']['P734'] = [
            {'mainsnak': {'datavalue': {'type': 'wikibase-entityid', 'value': {'id': 'Q67890'}}}}]

    if extra_claims:
        entity['claims'].update(extra_claims)

    return entity


def make_raw_dump(entities, path):
    """Write entities as a Wikidata dump (gz, with leading [\\n and trailing ])."""
    with gzip.open(path, 'wb') as f:
        f.write(b'[\n')
        for i, ent in enumerate(entities):
            line = json.dumps(ent).encode()
            if i < len(entities) - 1:
                line += b','
            f.write(line + b'\n')
        f.write(b']\n')


def test_stage1():
    """Test Stage 1: raw dump → wikil + wikinelma/wikiname parquet."""
    log.info('TEST: Stage 1...')
    from data.wiki_types import wikiloc, wikiorg, wikifn, wikiln

    entities = []
    # Persons
    for i in range(20):
        entities.append(make_raw_wikidata_entity(f'Q{1000+i}', ent_type='per',
                                                   name_en=f'Person {i}', name_de=f'Mensch {i}'))
    # Orgs — use a known wikiorg QID
    org_qid = list(wikiorg)[0] if wikiorg else 'Q43229'
    for i in range(10):
        ent = make_raw_wikidata_entity(f'Q{2000+i}', name_en=f'Corp {i}')
        ent['claims']['P31'] = [
            {'mainsnak': {'datavalue': {'type': 'wikibase-entityid', 'value': {'id': org_qid}}}}]
        ent['claims']['P17'] = [
            {'mainsnak': {'datavalue': {'type': 'wikibase-entityid', 'value': {'id': 'Q30'}}}}]
        entities.append(ent)

    # Locations
    loc_qid = list(wikiloc)[0] if wikiloc else 'Q6256'
    for i in range(10):
        ent = make_raw_wikidata_entity(f'Q{3000+i}', name_en=f'City {i}')
        ent['claims']['P31'] = [
            {'mainsnak': {'datavalue': {'type': 'wikibase-entityid', 'value': {'id': loc_qid}}}}]
        ent['claims']['P17'] = [
            {'mainsnak': {'datavalue': {'type': 'wikibase-entityid', 'value': {'id': 'Q30'}}}}]
        entities.append(ent)

    # First names
    fn_qid = list(wikifn)[0] if wikifn else 'Q202444'
    for i in range(5):
        ent = make_raw_wikidata_entity(f'Q{4000+i}', name_en=f'Firstname{i}')
        ent['claims']['P31'] = [
            {'mainsnak': {'datavalue': {'type': 'wikibase-entityid', 'value': {'id': fn_qid}}}}]
        entities.append(ent)

    # Last names
    ln_qid = list(wikiln)[0] if wikiln else 'Q101352'
    for i in range(5):
        ent = make_raw_wikidata_entity(f'Q{5000+i}', name_en=f'Lastname{i}')
        ent['claims']['P31'] = [
            {'mainsnak': {'datavalue': {'type': 'wikibase-entityid', 'value': {'id': ln_qid}}}}]
        entities.append(ent)

    # Non-entity items (should only produce labels)
    for i in range(10):
        entities.append(make_raw_wikidata_entity(f'Q{9000+i}', name_en=f'Concept {i}'))

    with tempfile.TemporaryDirectory() as tmpdir:
        dump_path = os.path.join(tmpdir, 'test_dump.json.gz')
        make_raw_dump(entities, dump_path)

        from process_wikidata import run_stage1
        run_stage1(dump_path, tmpdir, num_processes=2)

        # Check wikil
        wikil_path = os.path.join(tmpdir, 'wikil.jsonl.gz')
        assert os.path.exists(wikil_path), 'wikil.jsonl.gz not created'
        wikil_count = sum(1 for _ in gzip.open(wikil_path, 'rt'))
        log.info(f'  wikil: {wikil_count} label records')

        # Check wikinelma parquet
        import pyarrow.parquet as pq
        nelma_files = [f for f in os.listdir(tmpdir) if f.startswith('wikinelma_') and f.endswith('.parquet')]
        assert len(nelma_files) > 0, 'No wikinelma parquet files'
        nelma_total = 0
        for f in nelma_files:
            t = pq.read_table(os.path.join(tmpdir, f))
            nelma_total += t.num_rows
            # Check schema has expected columns
            assert 'wiki_id' in t.column_names
            assert 'type' in t.column_names
            assert 'labels' in t.column_names
        log.info(f'  wikinelma: {nelma_total} entities in {len(nelma_files)} files')
        assert nelma_total >= 30, f'Expected >=30 entities (20 per + 10 org + 10 loc), got {nelma_total}'

        # Check wikiname parquet
        name_files = [f for f in os.listdir(tmpdir) if f.startswith('wikiname_') and f.endswith('.parquet')]
        assert len(name_files) > 0, 'No wikiname parquet files'
        name_total = 0
        for f in name_files:
            t = pq.read_table(os.path.join(tmpdir, f))
            name_total += t.num_rows
            assert 'type' in t.column_names  # N.FN, N.LN, etc.
        log.info(f'  wikiname: {name_total} name records in {len(name_files)} files')
        assert name_total >= 5, f'Expected >=5 names, got {name_total}'

        # Verify entity types
        all_types = set()
        for f in nelma_files:
            t = pq.read_table(os.path.join(tmpdir, f))
            all_types.update(t.column('type').to_pylist())
        log.info(f'  entity types: {all_types}')
        assert 'per' in all_types, 'Missing per type'
        assert 'org' in all_types, 'Missing org type'
        assert 'loc' in all_types, 'Missing loc type'

        # Verify name types
        all_name_types = set()
        for f in name_files:
            t = pq.read_table(os.path.join(tmpdir, f))
            all_name_types.update(t.column('type').to_pylist())
        log.info(f'  name types: {all_name_types}')
        assert 'N.FN' in all_name_types or 'N.LN' in all_name_types, \
            f'Expected N.FN or N.LN, got {all_name_types}'

    log.info('  PASS')


def test_stage2_from_parquet():
    """Test Stage 2: wikinelma parquet → ML training parquet."""
    log.info('TEST: Stage 2 (from parquet)...')
    import pyarrow as pa
    import pyarrow.parquet as pq
    from process_wikidata import WIKINELMA_SCHEMA

    # Create synthetic wikinelma parquet
    with tempfile.TemporaryDirectory() as tmpdir:
        rows = []
        for i in range(50):
            row = {
                'wiki_id': f'Q{1000+i}', 'type': 'per',
                'labels': json.dumps({'en': [f'Person {i}']}),
                'gender': json.dumps(['WIKI_Q6581097']),
                'fn': json.dumps([f'WIKI_Q{10000+i}']),
                'ln': json.dumps([f'WIKI_Q{20000+i}']),
                'country': json.dumps(['Q30']),
                'nationality': json.dumps(['Q30']),
            }
            # Fill remaining fields with empty JSON lists
            for f in WIKINELMA_SCHEMA:
                if f.name not in row:
                    row[f.name] = json.dumps([])
            rows.append(row)

        for i in range(20):
            row = {
                'wiki_id': f'Q{2000+i}', 'type': 'org',
                'labels': json.dumps({'en': [f'Corp {i}']}),
                'country': json.dumps(['Q30']),
                'headquarter': json.dumps(['Q30']),
            }
            for f in WIKINELMA_SCHEMA:
                if f.name not in row:
                    row[f.name] = json.dumps([])
            rows.append(row)

        for i in range(20):
            row = {
                'wiki_id': f'Q{3000+i}', 'type': 'loc',
                'labels': json.dumps({'en': [f'City {i}']}),
                'country': json.dumps(['Q30']),
                'admin': json.dumps([]),
            }
            for f in WIKINELMA_SCHEMA:
                if f.name not in row:
                    row[f.name] = json.dumps([])
            rows.append(row)

        # Write as parquet
        cols = {f.name: [r[f.name] for r in rows] for f in WIKINELMA_SCHEMA}
        table = pa.table(cols, schema=WIKINELMA_SCHEMA)
        pq.write_table(table, os.path.join(tmpdir, 'wikinelma_0000.parquet'))

        # Run stage 2
        ml_dir = os.path.join(tmpdir, 'ml')
        os.makedirs(ml_dir)

        from process_wikidata import run_stage2_from_parquet
        run_stage2_from_parquet(
            os.path.join(tmpdir, 'wikinelma_*.parquet'),
            ml_dir, num_processes=2, batch_size=50, sequential=True)

        # Verify output
        ml_files = [f for f in os.listdir(ml_dir) if f.endswith('.parquet')]
        assert len(ml_files) > 0, 'No ML parquet files'
        total_rows = 0
        all_types = set()
        for f in ml_files:
            t = pq.read_table(os.path.join(ml_dir, f))
            total_rows += t.num_rows
            assert set(t.column_names) == {'name', 'type', 'cc', 'lang', 'script', 'tags'}
            all_types.update(t.column('type').to_pylist())

        log.info(f'  ML output: {total_rows} rows, types: {all_types}')
        assert total_rows >= 80, f'Expected >=80 ML rows, got {total_rows}'
        assert any(t.startswith('per') for t in all_types)
        assert 'org' in all_types
        assert 'loc' in all_types

        # Verify tags on org/loc
        for f in ml_files:
            t = pq.read_table(os.path.join(ml_dir, f))
            for i in range(t.num_rows):
                typ = t.column('type')[i].as_py()
                tags = t.column('tags')[i].as_py()
                name = t.column('name')[i].as_py()
                if typ == 'org' and tags:
                    assert 'D' in tags, f'org "{name}" should have D in tags: {tags}'
                if typ == 'loc' and tags:
                    assert 'B' in tags, f'loc "{name}" should have B in tags: {tags}'

    log.info('  PASS')


def test_stage2_parallel():
    """Test Stage 2 parallel mode."""
    log.info('TEST: Stage 2 (parallel)...')
    import pyarrow as pa
    import pyarrow.parquet as pq
    from process_wikidata import WIKINELMA_SCHEMA

    with tempfile.TemporaryDirectory() as tmpdir:
        rows = []
        for i in range(100):
            row = {
                'wiki_id': f'Q{5000+i}', 'type': 'per',
                'labels': json.dumps({'en': [f'Person {i}']}),
                'gender': json.dumps(['WIKI_Q6581072']),  # female
                'country': json.dumps(['Q30']),
                'nationality': json.dumps(['Q30']),
            }
            for f in WIKINELMA_SCHEMA:
                if f.name not in row:
                    row[f.name] = json.dumps([])
            rows.append(row)

        cols = {f.name: [r[f.name] for r in rows] for f in WIKINELMA_SCHEMA}
        table = pa.table(cols, schema=WIKINELMA_SCHEMA)
        pq.write_table(table, os.path.join(tmpdir, 'wikinelma_0000.parquet'))

        ml_dir = os.path.join(tmpdir, 'ml')
        os.makedirs(ml_dir)

        from process_wikidata import run_stage2_from_parquet
        run_stage2_from_parquet(
            os.path.join(tmpdir, 'wikinelma_*.parquet'),
            ml_dir, num_processes=2, batch_size=50, sequential=False)

        ml_files = [f for f in os.listdir(ml_dir) if f.endswith('.parquet')]
        total = sum(pq.read_table(os.path.join(ml_dir, f)).num_rows for f in ml_files)
        log.info(f'  Parallel: {total} rows')

        # Check females are per_2
        types = set()
        for f in ml_files:
            t = pq.read_table(os.path.join(ml_dir, f))
            types.update(t.column('type').to_pylist())
        assert 'per_2' in types, f'Female records should produce per_2, got: {types}'

    log.info('  PASS')


def test_stage2_augmentation():
    """Test Stage 2 with augmentation."""
    log.info('TEST: Stage 2 (augmentation)...')
    import pyarrow as pa
    import pyarrow.parquet as pq
    from process_wikidata import WIKINELMA_SCHEMA

    with tempfile.TemporaryDirectory() as tmpdir:
        rows = []
        for i in range(20):
            row = {
                'wiki_id': f'Q{6000+i}', 'type': 'per',
                'labels': json.dumps({'en': [f'John Smith {i}']}),
                'gender': json.dumps(['WIKI_Q6581097']),
                'country': json.dumps(['Q30']),
                'nationality': json.dumps(['Q30']),
            }
            for f in WIKINELMA_SCHEMA:
                if f.name not in row:
                    row[f.name] = json.dumps([])
            rows.append(row)

        cols = {f.name: [r[f.name] for r in rows] for f in WIKINELMA_SCHEMA}
        table = pa.table(cols, schema=WIKINELMA_SCHEMA)
        pq.write_table(table, os.path.join(tmpdir, 'wikinelma_0000.parquet'))

        # Without augmentation
        ml_no_aug = os.path.join(tmpdir, 'ml_no')
        os.makedirs(ml_no_aug)
        from process_wikidata import run_stage2_from_parquet
        run_stage2_from_parquet(
            os.path.join(tmpdir, 'wikinelma_*.parquet'),
            ml_no_aug, num_processes=1, batch_size=100, sequential=True, augment=False)

        # With augmentation
        ml_aug = os.path.join(tmpdir, 'ml_aug')
        os.makedirs(ml_aug)
        run_stage2_from_parquet(
            os.path.join(tmpdir, 'wikinelma_*.parquet'),
            ml_aug, num_processes=1, batch_size=100, sequential=True, augment=True)

        no_aug_rows = sum(pq.read_table(os.path.join(ml_no_aug, f)).num_rows
                          for f in os.listdir(ml_no_aug) if f.endswith('.parquet'))
        aug_rows = sum(pq.read_table(os.path.join(ml_aug, f)).num_rows
                       for f in os.listdir(ml_aug) if f.endswith('.parquet'))

        log.info(f'  Without augment: {no_aug_rows}, With augment: {aug_rows}')
        assert aug_rows >= no_aug_rows, f'Augmented should have >= rows'

    log.info('  PASS')


def test_performance():
    """Benchmark Stage 1 + Stage 2 on synthetic data."""
    log.info('TEST: Performance benchmark...')
    from data.wiki_types import wikiorg, wikiloc

    entities = []
    org_qid = list(wikiorg)[0] if wikiorg else 'Q43229'
    loc_qid = list(wikiloc)[0] if wikiloc else 'Q6256'

    for i in range(500):
        entities.append(make_raw_wikidata_entity(f'Q{10000+i}', ent_type='per', name_en=f'Person {i}'))
    for i in range(200):
        ent = make_raw_wikidata_entity(f'Q{20000+i}', name_en=f'Corp {i}')
        ent['claims']['P31'] = [
            {'mainsnak': {'datavalue': {'type': 'wikibase-entityid', 'value': {'id': org_qid}}}}]
        ent['claims']['P17'] = [
            {'mainsnak': {'datavalue': {'type': 'wikibase-entityid', 'value': {'id': 'Q30'}}}}]
        entities.append(ent)
    for i in range(300):
        ent = make_raw_wikidata_entity(f'Q{30000+i}', name_en=f'City {i}')
        ent['claims']['P31'] = [
            {'mainsnak': {'datavalue': {'type': 'wikibase-entityid', 'value': {'id': loc_qid}}}}]
        ent['claims']['P17'] = [
            {'mainsnak': {'datavalue': {'type': 'wikibase-entityid', 'value': {'id': 'Q30'}}}}]
        entities.append(ent)

    with tempfile.TemporaryDirectory() as tmpdir:
        dump_path = os.path.join(tmpdir, 'bench.json.gz')
        make_raw_dump(entities, dump_path)

        # Stage 1
        from process_wikidata import run_stage1, run_stage2_from_parquet
        t0 = time.perf_counter()
        run_stage1(dump_path, tmpdir, num_processes=4)
        s1_time = time.perf_counter() - t0

        import pyarrow.parquet as pq
        nelma_files = [f for f in os.listdir(tmpdir) if f.startswith('wikinelma_') and f.endswith('.parquet')]
        s1_entities = sum(pq.read_table(os.path.join(tmpdir, f)).num_rows for f in nelma_files)

        # Stage 2 sequential
        ml_seq = os.path.join(tmpdir, 'ml_seq')
        os.makedirs(ml_seq)
        t0 = time.perf_counter()
        run_stage2_from_parquet(
            os.path.join(tmpdir, 'wikinelma_*.parquet'),
            ml_seq, num_processes=1, batch_size=500, sequential=True)
        s2_seq_time = time.perf_counter() - t0
        s2_rows = sum(pq.read_table(os.path.join(ml_seq, f)).num_rows
                      for f in os.listdir(ml_seq) if f.endswith('.parquet'))

        # Stage 2 parallel
        ml_par = os.path.join(tmpdir, 'ml_par')
        os.makedirs(ml_par)
        t0 = time.perf_counter()
        run_stage2_from_parquet(
            os.path.join(tmpdir, 'wikinelma_*.parquet'),
            ml_par, num_processes=4, batch_size=500, sequential=False)
        s2_par_time = time.perf_counter() - t0

        log.info(f'  Stage 1: {s1_time:.2f}s → {s1_entities} entities ({s1_entities/s1_time:.0f} ent/s)')
        log.info(f'  Stage 2 seq: {s2_seq_time:.2f}s → {s2_rows} ML rows ({s2_rows/s2_seq_time:.0f} rows/s)')
        log.info(f'  Stage 2 par: {s2_par_time:.2f}s ({s2_seq_time/s2_par_time:.2f}x speedup)')

    log.info('  PASS')


def test_cli():
    """Test CLI --help."""
    log.info('TEST: CLI...')
    import subprocess
    r = subprocess.run([PYTHON, 'process_wikidata.py', '--help'], capture_output=True, text=True)
    assert r.returncode == 0
    assert '--stage' in r.stdout
    assert '--download' in r.stdout
    assert '--input' in r.stdout
    assert '--augment' in r.stdout
    assert '--sequential' in r.stdout
    assert '--input-parquet' in r.stdout
    log.info('  PASS')


if __name__ == '__main__':
    log.info('=' * 60)
    log.info('UNIFIED PIPELINE TEST SUITE')
    log.info('=' * 60)

    tests = [
        test_cli,
        test_stage1,
        test_stage2_from_parquet,
        test_stage2_parallel,
        test_stage2_augmentation,
        test_performance,
    ]

    passed = failed = 0
    errors = []
    for t in tests:
        try:
            t()
            passed += 1
        except Exception as e:
            failed += 1
            errors.append((t.__name__, str(e)))
            log.error(f'  FAIL: {t.__name__}: {e}')
            import traceback; traceback.print_exc()

    log.info('=' * 60)
    log.info(f'RESULTS: {passed} passed, {failed} failed out of {len(tests)}')
    if errors:
        for name, err in errors:
            log.info(f'  - {name}: {err}')
    log.info('=' * 60)
    sys.exit(0 if failed == 0 else 1)
