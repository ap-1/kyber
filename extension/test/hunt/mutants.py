import subprocess,sys,os,re,shutil,json
# Breaks Kyber on purpose, one rule at a time, and runs the fuzzer on each: a mutant the fuzzer does not catch is a hole in the oracle or the grammar.
#   python3 extension/test/hunt/mutants.py <bin directory> <port> [<regex of names>]
# The server is a throwaway preloading kyber, and this restarts it; each mutant is installed over the last.
W=os.path.abspath(os.path.join(os.path.dirname(__file__),'../../..')); M=sys.argv[1]; port=sys.argv[2]
# Two breaks no result can show are left out. Dropping TRUNCATE's own report changes nothing, since a truncate's new file invalidates the relation, which reaches every query on it; and treating an unchanged TOASTed value as present still reads the right value while its pointer is live, the check being against one a vacuum has freed.
mutants={
 'none (control)':None,
 'a change to a row a scan returned is missed (key_known false)':('decoder.c','	return rel->nkeys > 0 && bsearch(&st->key->data, rel->keys, rel->nkeys, sizeof(char *), compare_keys) != NULL;','	return false;'),
 'a row moved into a range is missed (in_some_range false)':('decoder.c','	foreach(lc, rel->ranges)\n	{\n		DRange	   *range = lfirst(lc);\n		int			i;\n		bool		all = true;','	if (rel->ranges) return false;\n	foreach(lc, rel->ranges)\n	{\n		DRange	   *range = lfirst(lc);\n		int			i;\n		bool		all = true;'),
 'every 20th commit reaches nobody':('decoder.c','	if (st->hits == NIL)\n		return;\n	list_sort','	{ static int nth = 0; if (++nth % 20 == 0) st->hits = NIL; }\n	if (st->hits == NIL)\n		return;\n	list_sort'),
 'DDL reaches nobody (invalidations ignored)':('decoder.c','	if (txn->ninvalidations > 0 && !wrote_only_statistics(txn))','	if (false && txn->ninvalidations > 0 && !wrote_only_statistics(txn))'),
 'a moved row goes to the wrong index':('worker.c','			int			from = i + fenwick_prefix(tree, k) - fenwick_prefix(tree, head);','			int			from = i + fenwick_prefix(tree, k) - fenwick_prefix(tree, head) + (k % 5 == 4 ? 1 : 0);'),
 'a repeated row is dropped from the diff':('worker.c','		if (g >= 0 && t.groups[g].unclaimed > 0)','		if (g >= 0)'),
 'an array term compares only the first element':('decoder.c','		for (i = 0; i < t->nelems; i++)\n			if (!t->elemnulls[i]','		for (i = 0; i < Min(t->nelems, 1); i++)\n			if (!t->elemnulls[i]'),
 'a NULL column counts as not null for IS NULL':('decoder.c',"	if (t->kind == 'n')\n		return nulls[t->att - 1];","	if (t->kind == 'n')\n		return false;"),
 'delta: a full window left short is not refilled':('delta.c','	if (full && total < window)\n		return false;\n','	/* mutant */\n'),
 'delta: a row goes one place too far':('delta.c','			add[nadd].at = lo;','			add[nadd].at = Min(lo + 1, h->nrows);'),
 'delta: a probed key\'s old rows stay':('delta.c','		mark_key(h, keys[k].key, gone);\n','		/* mutant */\n'),
 'delta: a tie with a row that stays is placed, not run':('delta.c','					if (!gone[mid])\n						return false;\n','					/* mutant */\n'),
 'family: a member keeps the first parameters':('worker.c','						params->params[j].value = q->params[j] ? InputFunctionCall(&in[j], q->params[j], ioparams[j], -1) : (Datum) 0;\n					}\n					kyber_capture_next_run();','					}\n					kyber_capture_next_run();'),
 'family: a member keeps the first identity':('worker.c','					for (j = 0; j < nidentity; j++)\n						(void) set_config_option(q->settings[identity[j]]','					for (j = 0; j < 0; j++)\n						(void) set_config_option(q->settings[identity[j]]'),
 'family: nodes are not told to run again':('worker.c','					(void) force_rescan(qd->planstate, &no_param);\n',''),
 'family: a member sees the first query\'s row limit':('worker.c','				ExecutorRun(qd, ForwardScanDirection, q->max_rows > 0 ? (uint64) q->max_rows + 1 : 0','				ExecutorRun(qd, ForwardScanDirection, q->max_rows > 0 ? (uint64) (i > 0 ? 3 : q->max_rows + 1) : 0'),
 'observer: a nested loop records only its first key':('observer.c','			if (ready && keys_changed(&h->sources[i]))','			if (ready && !h->sources[i].seen && keys_changed(&h->sources[i]))'),
 'probe: a row that comes is placed before the rows that came before it':('delta.c','		add[i].at = stays[add[i].at] + i;','		add[i].at = stays[add[i].at];'),
 'probe: a row that goes leaves the digest unchanged':('delta.c','			out->xor ^= h->hashes[i];','			/* mutant */'),
 'probe: a row that comes leaves the digest unchanged':('delta.c','		out->xor ^= add[i].hash;','		/* mutant */'),
}
# The probe's merge is what the delta and probe fuzzers drive; the general fuzzer reaches it less surely.
probe_fuzzers=['probe: ','delta: ']
# What the delta path builds shows in what it delivers only with no change run on probation as well and no scrub to repair it first.
subprocess.run(f'{M}/psql -h /tmp -p {port} -U postgres -d postgres -qc "alter system set kyber.delta_probation = 0" -c "alter system set kyber.delta_scrub_share = 0"',shell=True)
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
    # Objects a build for another server left in the checkout must not be linked into this one, as install.sh says; KYBER_HUNT_MAKE adds make's arguments, as there.
    mk=os.environ.get('KYBER_HUNT_MAKE','')
    subprocess.run(f'make -s -C {d} clean PG_CONFIG={M}/pg_config >/dev/null 2>&1; make -s -C {d} -j4 PG_CONFIG={M}/pg_config {mk} >/dev/null 2>&1 && make -s -C {d} install PG_CONFIG={M}/pg_config {mk} >/dev/null 2>&1',shell=True,check=True)
    subprocess.run(f'LANG=en_US.UTF-8 {M}/pg_ctl -D /tmp/kyber-cluster-{port} -m fast -o "-p {port} -k /tmp" -l /tmp/kyber-cluster-{port}.log -w restart >/dev/null',shell=True)
    shutil.rmtree(f'/tmp/kyber-mutant-{port}-out',ignore_errors=True)
    r=subprocess.run(['env','-u','NODE_COMPAT','nub',f'{W}/extension/test/hunt/fuzz.ts','--url',f'postgres://postgres@127.0.0.1:{port}/postgres','--seed','200','--seeds','6','--rounds','8','--queries','60','--ddl','--max-failures','3','--out',f'/tmp/kyber-mutant-{port}-out'],capture_output=True,text=True,timeout=3000)
    kinds={}
    for f in os.listdir(f'/tmp/kyber-mutant-{port}-out') if os.path.isdir(f'/tmp/kyber-mutant-{port}-out') else []:
        k=json.load(open(f'/tmp/kyber-mutant-{port}-out/{f}'))['kind']; kinds[k]=kinds.get(k,0)+1
    tail=r.stdout.strip().split('\n')[-1][:100] if r.stdout else r.stderr[-200:]
    # The merge lives in the probe's own path: for a delta or probe mutant the general fuzzer missed, the delta and probe fuzzers, which drive it on every change, say.
    if not kinds and any(name.startswith(t) for t in probe_fuzzers):
        for tool,env in [('delta-fuzz.ts',{'FUZZ_SHAPE':'table'}),('delta-fuzz.ts',{'FUZZ_SHAPE':'partitioned'}),('delta-fuzz.ts',{'FUZZ_SHAPE':'view'}),('probe-fuzz.ts',{})]:
            fr=subprocess.run(['env','-u','NODE_COMPAT','nub',f'{W}/kybersql/bench/{tool}','7','25'],capture_output=True,text=True,timeout=3000,env={**os.environ,'FUZZ_PG':f'postgres://postgres@127.0.0.1:{port}/postgres',**env})
            if fr.returncode:
                kinds[f'{tool} {env.get("FUZZ_SHAPE","")}'.strip()]=1
                tail=fr.stdout.strip().split('\n')[-1][:120]
                break
    print(f'{name}: {"CAUGHT" if kinds else ("HARNESS FAILED" if r.returncode else "missed")} {kinds} | {tail}',flush=True)
