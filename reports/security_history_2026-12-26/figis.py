"""Look up historical identifiers separately from the current use of the ticker."""
from observations import sql
from references import cached,work,json,Counter
with sql() as db:
    known={r['results'].get('composite_figi') for r in cached(work/'events.jsonl') if 'results' in r}
    # request timelines for every earlier historical composite with an observed terminal date
    ids=db.execute("select distinct composite_figi from obs where composite_figi is not null and (last<'2026-12-15' or downloaded='1' or local in (select local from stats where n_composite_figi>1)) order by composite_figi").fetchall()
    tasks=[['events',s,''] for s, in ids if s not in known]
    print('historical ids',len(ids),'not covered by symbol lookup',len(tasks))
    json.dump(tasks,open(work/'figis-tasks.json','w'))
