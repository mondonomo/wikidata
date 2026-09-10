# wiki lang to iso
import json
from collections import defaultdict, Counter
from pathlib import Path
import os

BASE_DIR = Path(__file__).resolve().parent
(wikil2cc, cc2lang, iso2w, w2iso) = json.load(open(os.path.join(BASE_DIR, 'data/wikilang2iso.json')))

cc2lang['GS'] = 'en' # TODO u bazu
cc2lang['UK'] = cc2lang['GB']
from wiki_location import q2cc


def get_gid(w):
    w = w.upper()
    if w.startswith('WIKI_'):
        w = w[5:]
    elif w.startswith('Q'):
        w = w
    else:
        raise NotImplementedError
    return w


cc_weights = {'birthplace': 2, 'deathplace': 2, 'headquater':2, 'country': 3, 'nationality': 3, 'language': 1,
              'residence': 1, 'birth_place': 2, 'death_place': 2, 'positions': 0.5, 'educated_at': 0.5, 'works_at': 0.5,
              'headquarter': 3, 'workedu': 1, 'native_language': 1 }


def get_wiki_cc(args):
    ccs = Counter()
    for typ, bps  in args.items():
        if typ in cc_weights:
            weight = cc_weights[typ]
        else:
            raise NotImplementedError
        if 'language' in typ:
            for lng in bps:
                lng = get_gid(lng)
                if lng in wikil2cc:
                    for cl, bod in wikil2cc[lng].items():
                        ccs[cl] += bod / 100
        else:
            for bp in bps:
                qid = get_gid(bp)
                if qid in q2cc:
                    ccs[q2cc[qid]] += weight
    cc, weight = ccs.most_common()[0] if len(ccs)>0 else ('', 0)
    return cc, weight


if __name__ == '__main__':
    print(wikil2cc['Q1860']['US'], cc2lang['CH'], w2iso['hr'])
    print(get_wiki_cc({'country': ['Q161885','Q30'], 'birthplace': ['Q494413', 'Q216638'],
                       'deathplace': ['Q731635']} ))
