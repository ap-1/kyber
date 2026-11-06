import subprocess,sys,os,re,shutil,json
# Breaks Kyber on purpose, one rule at a time, and runs the fuzzer on each: a mutant the fuzzer does not catch is a hole in the oracle or the grammar.
#   python3 extension/test/hunt/mutants.py <bin directory> <port> [<regex of names>]
# The server is a throwaway preloading kyber, and this restarts it; each mutant is installed over the last.
W=os.path.abspath(os.path.join(os.path.dirname(__file__),'../../..')); M=sys.argv[1]; port=sys.argv[2]
mutants={
 'none (control)':None,
 'a change to a row a scan returned is missed (key_known false)':('decoder.c','	return rel->nkeys > 0 && bsearch(&st->key->data, rel->keys, rel->nkeys, sizeof(char *), compare_keys) != NULL;','	return false;'),
 'a row moved into a range is missed (in_some_range false)':('decoder.c','	foreach(lc, rel->ranges)\n	{\n		DRange	   *range = lfirst(lc);\n		int			i;\n		bool		all = true;','	if (rel->ranges) return false;\n	foreach(lc, rel->ranges)\n	{\n		DRange	   *range = lfirst(lc);\n		int			i;\n		bool		all = true;'),
 'every 20th commit reaches nobody':('decoder.c','	if (st->hits == NIL)\n		return;\n	list_sort','	{ static int nth = 0; if (++nth % 20 == 0) st->hits = NIL; }\n	if (st->hits == NIL)\n		return;\n	list_sort'),
 'DDL reaches nobody (invalidations ignored)':('decoder.c','	if (st->invalidated != NIL || st->invalidated_all)\n		apply_invalidations(st);','	st->invalidated = NIL; st->invalidated_all = false;'),
 'a moved row goes to the wrong index':('worker.c','			int			from = i + fenwick_prefix(tree, k) - fenwick_prefix(tree, head);','			int			from = i + fenwick_prefix(tree, k) - fenwick_prefix(tree, head) + (k % 5 == 4 ? 1 : 0);'),
 'a repeated row is dropped from the diff':('worker.c','		if (g >= 0 && t.groups[g].unclaimed > 0)','		if (g >= 0)'),
 'truncate reaches nobody':('decoder.c','		note_written(st, relid);\n		if (br == NULL)\n			continue;\n		dlist_foreach(iter, &br->watchers)','		note_written(st, relid);\n		if (br == NULL || true)\n			continue;\n		dlist_foreach(iter, &br->watchers)'),
 'an array term compares only the first element':('decoder.c','		for (i = 0; i < t->nelems; i++)\n			if (!t->elemnulls[i]','		for (i = 0; i < Min(t->nelems, 1); i++)\n			if (!t->elemnulls[i]'),
 'a NULL column counts as not null for IS NULL':('decoder.c',"	if (t->kind == 'n')\n		return nulls[t->att - 1];","	if (t->kind == 'n')\n		return false;"),
 'delta: a row that left a full window takes nothing in its place':('delta.c','				/* A row leaves a full window: what comes next is beyond what is held. */\n				if (full)\n					return false;\n','				/* mutant */\n'),
 'delta: a row that fell below a full window stays':('delta.c','				if (from >= 0)\n					return false;\n				/* Below a full window, and it stays below. */','				/* Below a full window, and it stays below. */'),
 'delta: an unchanged TOASTed value counts as present':('delta.c','			if (!values_present(ev, c->newt))\n				return false;\n',''),
 'delta: a row goes one place too far':('delta.c','		to = p->nsort > 0 ? position_of(ev, w, sort, sortnull) : w->nrows;','		to = p->nsort > 0 ? Min(position_of(ev, w, sort, sortnull) + (w->nrows > 1 ? 1 : 0), w->nrows) : w->nrows;'),
 'delta: the WHERE is not tested':('delta.c','member = window != 0 && row_passes(ev, c->newt);','member = window != 0 && (row_passes(ev, c->newt) || true);'),
 'family: a member keeps the first parameters':('worker.c','						params->params[j].value = q->params[j] ? InputFunctionCall(&in[j], q->params[j], ioparams[j], -1) : (Datum) 0;\n					}\n					kyber_capture_next_run();','					}\n					kyber_capture_next_run();'),
 'family: a member keeps the first identity':('worker.c','					for (j = 0; j < nidentity; j++)\n						(void) set_config_option(q->settings[identity[j]]','					for (j = 0; j < 0; j++)\n						(void) set_config_option(q->settings[identity[j]]'),
 'family: nodes are not told to run again':('worker.c','					(void) force_rescan(qd->planstate, &no_param);\n',''),
 'family: a member sees the first query\'s row limit':('worker.c','				ExecutorRun(qd, ForwardScanDirection, q->max_rows > 0 ? (uint64) q->max_rows + 1 : 0','				ExecutorRun(qd, ForwardScanDirection, q->max_rows > 0 ? (uint64) (i > 0 ? 3 : q->max_rows + 1) : 0'),
 'observer: a nested loop records only its first key':('observer.c','			if (ready && keys_changed(&h->sources[i]))','			if (ready && !h->sources[i].seen && keys_changed(&h->sources[i]))'),
}
res=[]
import re as _r
only=sys.argv[3] if len(sys.argv)>3 else None
for name,m in mutants.items():
    if only and not _r.search(only,name): continue
    d=f'/tmp/kyber-mutant-{port}'; shutil.rmtree(d,ignore_errors=True); os.makedirs(d)
    for f in ['Makefile','kyber.control','sql','src','test']:
        s=f'{W}/extension/{f}'
        (shutil.copytree if os.path.isdir(s) else shutil.copy)(s,f'{d}/{f}')
    if m:
        p=f'{d}/src/{m[0]}'; s=open(p).read()
        if m[1] not in s: print('NO MATCH',name); continue
        open(p,'w').write(s.replace(m[1],m[2],1))
    subprocess.run(f'make -s -C {d} -j4 PG_CONFIG={M}/pg_config >/dev/null 2>&1 && make -s -C {d} install PG_CONFIG={M}/pg_config >/dev/null 2>&1',shell=True,check=True)
    subprocess.run(f'LANG=en_US.UTF-8 {M}/pg_ctl -D /tmp/kyber-cluster-{port} -m fast -o "-p {port} -k /tmp" -l /tmp/kyber-cluster-{port}.log -w restart >/dev/null',shell=True)
    shutil.rmtree(f'/tmp/kyber-mutant-{port}-out',ignore_errors=True)
    r=subprocess.run(['env','-u','NODE_COMPAT','nub',f'{W}/extension/test/hunt/fuzz.ts','--url',f'postgres://postgres@127.0.0.1:{port}/postgres','--seed','200','--seeds','6','--rounds','8','--queries','60','--ddl','--max-failures','3','--out',f'/tmp/kyber-mutant-{port}-out'],capture_output=True,text=True,timeout=3000)
    kinds={}
    for f in os.listdir(f'/tmp/kyber-mutant-{port}-out') if os.path.isdir(f'/tmp/kyber-mutant-{port}-out') else []:
        k=json.load(open(f'/tmp/kyber-mutant-{port}-out/{f}'))['kind']; kinds[k]=kinds.get(k,0)+1
    tail=r.stdout.strip().split('\n')[-1][:100] if r.stdout else r.stderr[-200:]
    print(f'{name}: {"CAUGHT" if kinds else ("HARNESS FAILED" if r.returncode else "missed")} {kinds} | {tail}',flush=True)
