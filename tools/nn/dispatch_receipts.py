"""Read-only receipt verification for native NN dispatch trials.

No driver imports. ZIP members are read and hashed, never extracted or run.
"""
from collections import Counter
from hashlib import sha256
from io import BytesIO
import json
import math
import random
import stat
from statistics import mean
from zipfile import ZipFile

BODY = "fa6330abd8c82d7a2f001e1ebf6961c278c570a5ca6b53cf9af133306a5aabdb"
ANSWER = "bb7751e528c0b946d1dc4ffc13da24b164ec6e02f98562cf964ac6b9b1d419a8"
TREE = "c11cdf677b939f0e4944107eef4cde69bbed19b5b44f62372117051d28a2edfc"
PUBLIC = "be7ec924f20d7e8368d1c696b488175477fddcea71571f2e5ef7781a8123770b"
SOURCES = ("src/pricing.py", "src/refunds.py", "src/shipping.py")
MEMBERS = {*SOURCES, "tests/test_public.py", "README.md", "patch.diff",
           "test_verification_log.json", "execution_evidence.json", "SHA256SUMS.txt"}


def require(ok, message):
    if not ok:
        raise ValueError(message)


def read(path):
    return json.loads(path.read_bytes())


def digest(data):
    return sha256(data).hexdigest()


def verify_manifest(path, filenames):
    entries = [line.split("  ", 1) for line in path.read_text().splitlines()]
    require(len(entries) == len(filenames) and {name for _, name in entries} == filenames,
            f"{path}: incomplete manifest or duplicate entries")
    for expected, name in entries:
        file = path.parent / name
        require(not file.is_symlink() and digest(file.read_bytes()) == expected, f"{file}: SHA-256")


def unzip_evidence(raw, job_id):
    require(0 < len(raw) <= 8 << 20, "bad archive length")
    with ZipFile(BytesIO(raw)) as archive:
        entries = archive.infolist()
        require(len(entries) == len(MEMBERS) and {e.orig_filename for e in entries} == MEMBERS
                and all(stat.S_IFMT(e.external_attr >> 16) in (0, stat.S_IFREG) for e in entries)
                and sum(e.file_size for e in entries) <= 8 << 20, "unexpected ZIP members")
        contents = {name: archive.read(name) for name in MEMBERS}
    pairs = [s.split("  ", 1) for s in contents.pop("SHA256SUMS.txt").decode().splitlines()]
    sums = {name: digest(data) for name, data in contents.items()}
    sums["__SOURCE_TREE_SHA256__"] = TREE
    require(len(pairs) == len(sums) and {name: value for value, name in pairs} == sums
            and sums["tests/test_public.py"] == PUBLIC, "internal ZIP checksums")
    tree = sha256()
    for name in SOURCES:
        data = contents[name]
        tree.update(f"{name[4:]}:{len(data)}\n".encode() + data + b"\n")
    tests = json.loads(contents["test_verification_log.json"])
    evidence = json.loads(contents["execution_evidence.json"])
    require(tree.hexdigest() == TREE == tests["verified_source_sha256"]
            == evidence["verified_source_sha256"] == evidence["candidate_sha256"]
            and tests["workflow_id"] == job_id == evidence["workflow_id"]
            and tests["project"] == evidence["project"] == "order_service"
            and tests["tests_intact"] is True and evidence["schema_version"] == 1
            and evidence["resumed"] is False, "ZIP workflow or source mismatch")
    for suite, n in (("public", 3), ("heldout", 2)):
        result = tests[suite]
        require(result["success"] is True and result["tests_run"] == result["passed"] == n
                and result["errors"] == result["failures"] == result["skipped"] == 0
                and not result["timed_out"] and result["exit_code"] == 0, f"internal {suite}")
    require(tests["public"]["evaluator_pid"] != tests["heldout"]["evaluator_pid"],
            "public and hidden suites not isolated")
    model = evidence["model"]
    require(model["patch"]["model_calls"] == 1 and model["patch"]["model_finish_reason"] == "stop"
            and model["patch"]["model_status_code"] == 200 and model["patch_round_2"] is None,
            "unexpected model receipt")
    return evidence["verification_workers"]


def worker_cpu(receipt, operation, cgroup, seen):
    path = receipt["cgroup_path"]
    require(receipt["operation"] == operation and receipt["reclaimed"] is True
            and receipt["enforcement"] == "cgroup_v2" and path.startswith(cgroup + "/attempts/")
            and path not in seen, "worker identity, reuse or cleanup")
    seen.add(path)
    usage = receipt["usage"]
    mem = dict(s.split() for s in usage["memory.events"].splitlines())
    require(mem["oom"] == mem["oom_kill"] == "0", "worker OOM")
    return int(dict(s.split() for s in usage["cpu.stat"].splitlines())["usage_usec"])


def verify_download(directory, row, publications, cgroup, seen):
    index = row["index"]
    job = row["job_id"]
    request_id = row["request"]["request_id"]
    expected_id = digest(json.dumps(["default", request_id], separators=(",", ":")).encode())[:32]
    require(job == expected_id and row["http"] == 202 and row["download_http"] == 200
            and row["status"] == "succeeded" and row["verified"] is True
            and row["model_calls"] == 1 and "telemetry_error" not in row, "bad terminal record")
    wal = row["wal_recovery"]
    require(wal["zip_publication"] == "created" and wal["zip_publish_count"] == 1
            and not wal["resumed"] and not wal["reused_nodes"], "publication replay")
    artifact, perf, judge = row["artifact"], row["performance"], row["judge"]
    raw = (directory / f"{index:04d}.zip").read_bytes()
    require(digest(raw) == row["zip_sha256"] == artifact["zip_sha256"]
            == publications["files"][job]["sha256"]
            and len(raw) == row["zip_bytes"] == artifact["size_bytes"]
            and artifact["workflow_id"] == job and artifact["readback_verified"]
            and artifact["evidence_verified"], "ZIP readback, length or hash")
    require(judge["passed"] is True and judge["source_sha256"] == TREE == artifact["source_tree_sha256"],
            "external judge failed")
    for suite, n in (("public", 3), ("hidden", 2)):
        log = judge[suite]["log"]
        require(judge[suite]["passed"] == n and f"Ran {n} tests in " in log
                and log.endswith("\nOK") and log.count(" ... ok\n") == n, f"external {suite}")
    require(perf["verify_worker"]["spawn_method"] == artifact["zip_worker_spawn"] == "ZygoteOneShot"
            and perf["verify_evaluator"]["launch_mode"] == "zygote_oneshot"
            and perf["tester_limits"] == dict(cpu_milli=400, memory_bytes=134217728, pids_max=8)
            and artifact["zip_worker_reclaimed"] and artifact["zip_unpacked_test_passed"]
            and artifact["zip_executor"] == dict(pid=1, ppid=0)
            and artifact["zip_memory_scope"] == "post_fork", "template, limits or ZIP isolation")
    sandbox = artifact["zip_sandbox"]
    require(sandbox["no_new_privs_applied"] and sandbox["rlimits_applied"] and
            {"mount", "network", "pivot_root_ro", "pid_children", "ipc", "user"}
            <= set(sandbox["namespaces_applied"]), "incomplete sandbox")
    workers = unzip_evidence(raw, job)
    agents = row["agent_telemetry"]
    operations = ["project.test", "project.patch_check"] if index == -1 else ["project.patch_check"]
    require(len(agents) == len(workers) == len(operations)
            and perf["baseline_reused"] == (index != -1), "baseline or worker count")
    for receipt, agent, op in zip(workers, agents, operations):
        require(agent["state"] == "reclaimed" and agent["enforcement"] == "cgroup_v2"
                and agent["last_pid"] == receipt["pid"] and agent["agent_id"] == receipt["agent"]
                and agent["cgroup_path"] == receipt["cgroup_path"], "judge worker mismatch")
        judge_cpu = worker_cpu(receipt, op, cgroup, seen)
    require(workers[-1]["usage"]["cpu.stat"] == perf["verify_worker_cpu"], "judge CPU mismatch")
    zip_cpu = worker_cpu(artifact["zip_worker_receipt"], "project.zip_verify", cgroup, seen)
    require(row["planned_ns"] <= row["started_ns"] <= row["terminal_ns"] <= row["downloaded_ns"]
            <= row["judged_ns"] <= row["finished_ns"], "non-monotonic timestamps")
    elapsed = row["downloaded_ns"] - row["planned_ns"]
    strict = row["judged_ns"] - row["planned_ns"]
    require(row["elapsed_ms"] == elapsed / 1e6 and row["strict_ms"] == strict / 1e6
            and row["on_time"] is (elapsed <= 4_000_000_000)
            and row["strict"] is (strict <= 4_000_000_000)
            and row["outcome"] == ("on_time" if row["on_time"] else "late"), "deadline accounting")
    return judge_cpu, zip_cpu


CAP = {'calls': [2000, 768, 12], 'cpu': [1000, 768, 32], 'memory': [2000, 384, 32]}
MEASURE = range(2, 14)


def check_arm(p, policy, scenario, seed, seen, order):
    def obj(k): return read(p/(k+'.json'))
    x,meta,done,events,result=map(obj,['input','meta','finished','events','result'])
    tasks={j['id']:j for j in x['tasks']}
    require(len(tasks)==len(x['tasks'])==24 and x['seed']==seed and x['scenario']==scenario
        and x['capacity']==CAP[scenario] and x['limits']==['200000 100000','1073741824','0']
        and x['env']==dict(AIOS_NN_ORDER_MAX_CALLS='121',AIOS_NN_ONESHOT='both',
                AIOS_NN_STATUS_SUMMARY='1',AIOS_NN_TEMPLATE_COW='both')
        and set(tasks)==set(done) and meta['policy']==policy,'inputs')
    require(set(tasks)=={f'j{i:02d}' for i in range(24)},'IDs')
    for w, base in enumerate([0,875,2325,3300]):
        wave=x['tasks'][6*w:6*w+6]
        require(all((0<=j['arrival']-base-i*72<45 if w%2 else j['arrival']==base)
                    for i,j in enumerate(wave)), 'arrival waves')
        require(sorted(j['cpu'] for j in wave)==[500,600,700,800,900,1000]
                and sorted(j['memory'] for j in wave)==[128,160,192,256,320,384]
                and sorted(j['calls'] for j in wave)==[1,1,2,2,3,3], 'wave demands')
        require(Counter(j['tenant'] for j in wave)==Counter('aabbcc') and
                sum(j['calls']==3 for j in wave)==2 and
                all(j['calls'] in (1,2,3) and min(j['cpu'],j['memory'],j['duration'])>0
                    and j['deadline']>=j['arrival']+j['duration'] for j in wave),'wave composition')
    require(meta['cgroup'] not in seen and not meta['leftovers'] and
        meta['origin']>order[-1] and not meta['post']['memory_events']['oom_kill'],'group')
    seen.add(meta['cgroup'])
    order.append(meta['origin']+meta['elapsed_ns'])
    pub=obj('publications')
    warm=obj('warmup')
    paths=set()
    verify_download(p,warm,pub,meta['cgroup'],paths)
    require(warm['index']==-1 and warm['finished_ns']<=meta['origin'],'warmup')
    starts={}
    censored=set()
    spent=Counter()
    times=[]
    native_times=[]
    all_times=[]
    all_native=[]
    long_calls=0
    released=set()
    binds=Counter()
    previous=0
    for e in events:
        now=e['now']
        require(previous<=now and now*10**6<=meta['elapsed_ns'],'clock')
        previous=now
        free=list(x['capacity'])
        active=set(e['running'])
        require(len(active)==len(e['running']) and active<=starts.keys(),'running')
        require(not released.intersection(active),'reactivated job')
        released.update(starts.keys()-active)
        usage={t:[0,0,v] for t,v in spent.items()}
        for k in active:
            j=tasks[k]
            for i,key in enumerate(('cpu','memory')):
                free[i]-=j[key]
                usage[j['tenant']][i]+=j[key]
        for k in starts.keys()-active:
            require(done[k]['end_ns']<=meta['origin']+(now+1)*10**6,'early reuse')
        free[2]-=sum(spent.values())
        require(free==e['free'] and usage==e['usage'],'resources')
        ready=[k for k,j in tasks.items() if j['arrival']<=now and k not in starts and k not in censored]
        require(ready==e['ready'],'visibility')
        native=e['native']
        require(native['policy']==policy and native['free']==free and native['take']==e['take']
                and native['long_calls']==long_calls and type(native['pid']) is int
                and native['pid']==meta['pid']>0 and type(native['ns']) is int
                and 0<=native['ns']<=e['decision_ns'],'native receipt')
        all_times.append(e['decision_ns']/1000)
        all_native.append(native['ns']/1000)
        if ready:
            times.append(e['decision_ns']/1000)
            native_times.append(native['ns']/1000)
        for k in e['take']:
            j=tasks[k]
            require(k in ready and k not in starts and now+j['duration']<=j['deadline'],'eligibility')
            for i,key in enumerate(('cpu','memory','calls')): free[i]-=j[key]
            require(min(free)>=0,'overcommit')
            starts[k]=now
            spent[j['tenant']]+=j['calls']
            if j['calls']==3:
                long_calls+=j['calls']
        for k in sorted(set(ready)-starts.keys()):
            j=tasks[k]
            tight=[t for t,r in zip(('cpu','memory','calls'),free) if j[t]>r]
            if j['calls']>free[2] or now+j['duration']>j['deadline']:
                censored.add(k)
                require(done[k]['reject']==('budget' if j['calls']>free[2] else 'slack'),'censoring')
            else:
                require(tight,'idle feasible task')
            if now+j['duration']<=j['deadline'] and len(tight)==1: binds[tight[0]]+=1
    require(set(tasks)==censored|starts.keys(),'denominator')
    require(times,'missing decisions')
    valid=[]
    outcomes=Counter()
    orders=0
    ids=[warm['job_id']]
    for k,j in tasks.items():
        v=done[k]
        if k in censored:
            outcomes[v['reject']]+=1
            continue
        reply=v['result']
        group=v['group']
        require(group['returncode']==0 and not group['timed_out'] and reply['intact']
                and group['cgroup_v2']['memory_events']['oom_kill']==0
                and reply['context_bytes']==(j['memory']//2)<<20,'client')
        offset=int(k[1:])*3
        require(reply['orders']==list(range(offset,offset+j['calls'])),'bundle components')
        first=meta['origin']+starts[k]*10**6
        for i in reply['orders']:
            r=obj('order-'+str(i))
            require(r['index']==i and r['request']['request_id']==f'ord{i:04d}' and
                    r['planned_ns']==meta['origin']+j['arrival']*10**6 and
                    first<=r['started_ns']<r['finished_ns']<=v['end_ns']<=order[-1],'timing')
            first=r['finished_ns']
            verify_download(p,r,pub,meta['cgroup'],paths)
            require(r['performance']['verify_evaluator']['template_cow']==r['artifact']['zip_template_cow']=='both','switch')
            ids.append(r['job_id'])
        if v['end_ns']<=meta['origin']+j['deadline']*10**6:
            valid.append(k)
            orders+=j['calls']
            outcomes['valid']+=1
        else: outcomes['late']+=1
    require(not pub['watch_loss'] and len(ids)==len(set(ids)) and
        Counter(ids)==Counter(e['job_id'] for e in pub['events']) and set(ids)==set(pub['files']),'publication')
    providers=[json.loads(l) for l in (p/'provider.jsonl').read_text().splitlines()]
    require(len(ids)==len(providers)==meta['booked']+1==sum(spent.values())+1==meta['budget']['model_calls_used']
        and meta['budget']['max_model_calls']==121 and all(i['body_sha256']==BODY and i['response_sha256']==ANSWER
        for i in providers),'actual calls')
    require(result['valid']==len(valid) and Counter(result['ids'])==Counter(valid) and result['outcomes']==outcomes
        and result['valid_components']==orders and result['used']==sum(spent.values())
        and result['http429']==0,'score')
    require(result['cpu_ms']==(meta['after']['cpu_stat']['usage_usec']-meta['before']['cpu_stat']['usage_usec'])/1000
            and result['peak_mib']==meta['post']['memory_peak_bytes']/2**20,'resource summary')
    traces=[json.loads(l.split(' ',1)[1]) for l in (p/'aiosd.log').read_text().splitlines()
            if l.startswith('NN_DISPATCH ')]
    require(Counter(r['job_id'] for r in traces)==Counter(ids)
            and all(r['policy']==policy and r['eligible']>=1 for r in traces),'queue coverage')
    clients=Counter(tasks[k]['tenant'] for k in valid)
    rates=[clients[t]/(len(tasks)/3) for t in 'abc']
    jain=sum(rates)**2/(3*sum(r*r for r in rates)) if valid else None
    return dict(policy=policy,scenario=scenario,seed=seed,pid=meta['pid'],
                launches=len(traces),fallback=sum(r['fallback'] is not None for r in traces),
                contested=sum(r['eligible']>1 for r in traces),
                all_us=all_times,all_native_us=all_native,
                long=sum(tasks[k]['calls']==3 for k in valid),long_booked=long_calls//3,
                valid=len(valid),components=orders,spent=sum(spent.values()),outcomes=outcomes,
                served=clients,by_calls=Counter(tasks[k]['calls'] for k in valid),min_rate=min(rates),
                jain=jain,us=times,native_us=native_times,bindings=binds,cpu_ms=result['cpu_ms'],
                elapsed_ms=meta['elapsed_ns']/10**6,peak=result['peak_mib'])


def overhead(items, field):
    samples = sorted(x for r in items for x in r[field])
    n = len(samples)
    return dict(events=n, total_ms=sum(samples)/1000, mean_us=mean(samples),
                p50_us=samples[math.ceil(.5*n)-1], p95_us=samples[math.ceil(.95*n)-1],
                p99_us=samples[math.ceil(.99*n)-1])


def metrics(rows, scenarios, policy, measure=MEASURE):
    # Keep each seed intact. In the pooled comparison each scenario gets 1/3.
    groups = [[rows[b, s, policy] for s in scenarios] for b in measure]
    items = [r for group in groups for r in group]
    n = len(items)
    blocks = {k: [mean(r[k] for r in group) for group in groups]
              for k in ('valid', 'long')}
    sums = {k: sum((r[k] for r in items), Counter())
            for k in ('outcomes', 'served', 'bindings', 'by_calls')}
    totals = {k: sum(r[k] for r in items)
              for k in ('valid', 'long', 'long_booked', 'spent', 'components', 'launches', 'fallback', 'contested')}
    averages = {k: mean(r[k] for r in items)
                for k in ('min_rate', 'cpu_ms', 'elapsed_ms')}
    jain = [r['jain'] for r in items if r['jain'] is not None]
    return dict(**sums, **totals, **averages, arms=n, offered=24*n, long_offered=8*n,
                by_block=blocks, valid_mean=mean(blocks['valid']), long_mean=mean(blocks['long']),
                long_rate=totals['long']/(8*n), zero_long_arms=sum(r['long']==0 for r in items),
                worst_arm_min_rate=min(r['min_rate'] for r in items),
                worst_pooled_tenant_rate=min(sums['served'][t] for t in 'abc')/(8*n),
                jain=mean(jain) if jain else None, jain_undefined=n-len(jain),
                peak_mib=max(r['peak'] for r in items), cpu_ms_total=sum(r['cpu_ms'] for r in items),
                decision_ready=overhead(items,'us'), native_ready=overhead(items,'native_us'),
                decision_all=overhead(items,'all_us'), native_all=overhead(items,'all_native_us'))


def paired(candidate, baseline, measure=MEASURE):
    # Resample all metrics and comparisons with the same paired seed draws.
    diff = [a-b for a,b in zip(candidate, baseline)]
    n = len(measure)
    require(len(candidate)==len(baseline)==n, 'missing seed')
    rng = random.Random(20261213)
    draws = sorted(sum(rng.choices(diff,k=n))/n for _ in range(10000))
    return dict(delta=mean(diff), ci95=[draws[249], draws[9749]], blocks=diff,
                wins=sum(d>0 for d in diff), ties=diff.count(0), losses=sum(d<0 for d in diff))


def audit_feedback(path, row):
    data=read(path/'input.json')
    tasks={j['id']:j for j in data['tasks']}
    events=read(path/'events.json')
    done=read(path/'finished.json')
    origin=read(path/'meta.json')['origin']
    timings={}
    seen=set()
    correction=[0.,0.]
    slots={}
    n=[0,0]
    errors=[]
    targets=[]
    for e in events:
        p=e['native']['plan']
        now=e['now']
        credit=Counter()
        long=0
        ready=[tasks[k] for k in e['ready'] if now+tasks[k]['duration']<=tasks[k]['deadline']
               and tasks[k]['calls']<=e['free'][2]]
        eligible={j['id'] for j in ready}
        require(p['take']==e['take'] and set(p['estimates'])==eligible,'prediction coverage')
        for k in sorted(timings.keys()-set(e['running'])-seen):
            idx,prior=slots[k]
            seen.add(k)
            wall=(done[k]['end_ns']-origin)/1e6-timings[k][0]
            correction[idx]=.75*correction[idx]+.25*(min(1.6,max(.7,wall/prior))-1)
            n[idx]+=1
        require(p['samples']==n,'training leakage')
        def fits(j,c):return all(j[t]<=v for t,v in zip(('cpu','memory','calls'),c))
        for j in ready:
            rest=[v-j[t] for t,v in zip(('cpu','memory','calls'),e['free'])]
            crowded=bool(e['running']) or any(j!=k and fits(k,rest) for k in ready)
            prior=j['duration']*(1.04+.17/j['calls']+max(0,min(.3,j['cpu']/1000-.7))*.65)
            require(p['estimates'][j['id']]==math.ceil(prior*(1+correction[int(crowded)])),'prediction')
            if j['id'] in e['take']:
                slots[j['id']]=(int(len(e['running'])+len(e['take'])>1),prior)
        pressure=[0.,0.]
        for i,t in enumerate(['cpu','memory']):
            total=0
            for j in sorted(ready,key=lambda j:j['deadline']):
                total+=j[t]*p['estimates'][j['id']]
                pressure[i]=max(pressure[i],total/((j['deadline']-now)*data['capacity'][i]))
            require(math.isclose(pressure[i],p['pressure'][i]),'pressure')
        for k,(start,pred) in timings.items():
            j=tasks[k]
            if k in e['running']:
                rem=max(pred-(now-start),pred//8,1)
                weight=min(1,max(0,j['deadline']-now)/rem)
            else:
                weight=int(done[k]['end_ns']-origin<=j['deadline']*10**6)
            credit[j['tenant']]+=weight
            if j['calls']>=3: long+=weight*j['calls']
        require(all(math.isclose(credit[t],p['credit'].get(t,0)) for t in 'abc')
                and math.isclose(long,p['long_credit']),'unearned credit')
        calls=sum(j['calls'] for j in ready)
        peak=max(*p['pressure'][:2],.01)
        cp=calls/max(e['free'][2],1)
        target=min(.4,sum(j['calls'] for j in ready if j['calls']>=3)/max(calls,1)*(.8-.6*cp/(peak+cp)))
        require(math.isclose(target,p['target']),'dynamic target')
        if e['take']: targets.append(target)
        for k in e['take']:
            pred=p['estimates'][k]
            timings[k]=(now,pred)
            wall=(done[k]['end_ns']-origin)/1e6-now
            j=tasks[k]
            prior=math.ceil(j['duration']*(1.04+.17/j['calls']+max(0,min(.3,j['cpu']/1000-.7))*.65))
            errors.append([abs(wall-v) for v in (j['duration'],prior,pred)])
    row.update(errors=errors,targets=targets)
