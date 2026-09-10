import json
import gzip
from tqdm.auto import tqdm
from collections import Counter
import pickle

import glob

def get_ent_type():
    named_ent = {}
    types_c = Counter()
    for i, l in tqdm(enumerate(gzip.open('/backup/wikidata/wikinelma.jsonl.gz', 'rt')), total=25384364):
        j = json.loads(l)
        named_ent[int(j['wiki_id'][1:])] = j['type']
        types_c[j['type']] += 1
    pickle.dump((named_ent, types_c), open('/backup/wikidata/wikinelma_ids.pickle', 'wb'))


if __name__ == '__main__':
    fs = sorted(glob.glob('/projekti/wikidata/wiki_freq_dict*.pickle'))[::-1]
    d_all = {}
    for fn in fs:
        print('loading ', fn)
        d = pickle.load(open(fn, 'rb'))
        if not d_all:
            d_all = {k: (v["per"], v["org"], v["loc"], v["O"]) for k, v in d.items()}
        else:
            print('joining ...')
            d_all.update({k: (d[k]["per"]+d_all[k][0], d[k]["org"]+d_all[k][1], d[k]["loc"]+d_all[k][2],
                            d[k]["O"]+d_all[k][3]) for k in d_all.keys() & d.keys()})
            d_all.update({k: (d[k]["per"], d[k]["org"], d[k]["loc"], d[k]["O"]) for k in
                          set(d.keys()).difference(d_all.keys())})

        print('joined ', len(d_all))
    print('saving ...')
    fo = gzip.open('/projekti/mondodb/lists/wikidata_token.tsv.gz', 'wt')
    for k, v in d_all.items():
        fo.write(f'{k}\t'+'\t'.join([str(a) for a in v])+'\n')
    fo.close()
    print('done!')


