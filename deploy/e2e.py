#!/usr/bin/env python3
"""Destructive integration test for a disposable Helm installation (stdlib only)."""
import argparse
import concurrent.futures
import json
import re
import subprocess
import time
import uuid
from coherence import check_recreated_path

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument('--namespace', default='nix-builders')
parser.add_argument('--release', default='nix-builders')
parser.add_argument('--ephemeral-builds', action='store_true')
parser.add_argument('--drain', action='store_true')
args = parser.parse_args()
base = args.release + '-nix'
store = base + '-store-0'
builders = [base + '-builder-' + str(i) for i in range(3)]
report = {}


def passed(name):
    report[name] = "passed"
    print(name + ": passed", flush=True)


def kubectl(*words, check=True, timeout=300):
    result = subprocess.run(['kubectl', '-n', args.namespace, *words], text=True,
                            stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=timeout)
    if check and result.returncode:
        raise RuntimeError(f'{words}: {result.stderr}\n{result.stdout}')
    return result


def execute(pod, *words, **kw):
    return kubectl('exec', pod, '--', *words, **kw)


def eventually(fn, timeout=180):
    deadline = time.monotonic() + timeout
    error = None
    while time.monotonic() < deadline:
        try:
            return fn()
        except (AssertionError, RuntimeError) as exc:
            error = exc
            time.sleep(2)
    raise RuntimeError(f'timed out: {error}')


def ready():
    pods = json.loads(kubectl('get', 'pods', '-l', f'app.kubernetes.io/instance={args.release}', '-o', 'json').stdout)
    running = [p for p in pods['items'] if p['metadata']['name'] in [store, *builders]]
    assert len(running) == 4
    for pod in running:
        assert any(c['type'] == 'Ready' and c['status'] == 'True' for c in pod['status'].get('conditions', []))
        spec = pod['spec']
        assert not spec.get('hostPID') and not spec.get('hostNetwork')
        assert all('hostPath' not in v for v in spec['volumes'])
    status = json.loads(execute(store, "distributed-nix", "status").stdout)
    assert len(status) == 4
    return pods


def replace(pod):
    old = json.loads(kubectl('get', 'pod', pod, '-o', 'json').stdout)['metadata']['uid']
    kubectl('delete', 'pod', pod, '--wait=true', '--timeout=180s')
    def renewed():
        current = json.loads(kubectl('get', 'pod', pod, '-o', 'json').stdout)
        assert current['metadata']['uid'] != old
        return ready()
    eventually(renewed, timeout=300)


def replace_with_worker(pod, marker):
    worker = '''
import json, sys, time
from pathlib import Path
config = json.loads(Path('/run/distributed-nix-arc.json').read_text())
parent = Path(config['cgroup'])
group = parent / 'arc-e2e'
service = parent.parent / 'distributed-nix-service'
ready = Path(config['ready'])
assert ready.exists()
group.mkdir()
(group / 'cgroup.procs').write_text('0')
Path('/proc/self/comm').write_text('Runner.Worker')
marker = Path(sys.argv[1])
marker.write_text('busy')
deadline = time.monotonic() + 60
while ready.exists():
    assert time.monotonic() < deadline
    time.sleep(0.1)
time.sleep(3)
marker.write_text('finished')
(service / 'cgroup.procs').write_text('0')
group.rmdir()
'''
    with concurrent.futures.ThreadPoolExecutor() as pool:
        running = pool.submit(execute, pod, 'python3', '-c', worker, marker)
        eventually(lambda: execute(pod, 'grep', '-qx', 'busy', marker), timeout=30)
        replace(pod)
        running.result()
    execute(pod, 'grep', '-qx', 'finished', marker)
    execute(pod, 'rm', marker)
    passed('active_runner_drain')


def build(pod, expression, no_build=False, barrier=None):
    flags = ['--builders', '']
    if no_build:
        flags += ['--max-jobs', '0']
    if barrier:
        flags += ['--option', 'extra-sandbox-paths', '/run/e2e-barrier=' + barrier]
    return execute(pod, 'nix', 'build', '--impure', '--no-link', '--print-out-paths',
                   '--option', 'substituters', '', *flags, '--expr', expression).stdout.strip()


def expression(name, ca=False, barrier=False, before=""):
    return '''let r = builtins.fromJSON (builtins.readFile /etc/distributed-nix/runtime.json); in
    derivation { name = "%s"; system = builtins.currentSystem;
      builder = "${builtins.storePath r.bash}/bin/bash"; PATH = "${builtins.storePath r.coreutils}/bin";
      args = [ "-ec" "%s mkdir -p $out; echo %s > $out/result" ];
      %s
    }''' % (name, "echo ready > /run/e2e-barrier/ready; read release < /run/e2e-barrier/release;" if barrier else before, name, ' __contentAddressed = true; outputHashMode = "recursive"; outputHashAlgo = "sha256";' if ca else '')


def check_warm_reuse(pod, cases):
    def last_change():
        return execute(pod, 'stat', '-c', '%y', '/var/lib/distributed-nix/ca-outbox').stdout
    before = last_change()
    for expr, expected in cases:
        assert build(pod, expr, no_build=True) == expected
    assert last_change() == before, 'warm lookups changed the publication queue'


def build_burst(name, command, local_jobs):
    names = [name + '-' + str(i) for i in range(4)]
    expressions = {n: expression(n, before="echo EXEC-$(date +%s%N) >&2; sleep 1;") for n in names}
    with concurrent.futures.ThreadPoolExecutor() as pool:
        jobs = {n: [pool.submit(execute, pod, *command, '--max-jobs', str(local_jobs), '--expr', expr)
                    for pod in builders]
                for n, expr in expressions.items()}
    if not local_jobs:
        logs = [kubectl('logs', pod).stdout for pod in builders]
    for n, futures in jobs.items():
        results = [job.result() for job in futures]
        outputs = {job.stdout.strip() for job in results}
        assert len(outputs) == 1, outputs
        result = outputs.pop()
        if not local_jobs:
            assert any("on 'builder-" in job.stderr for job in results), results
            executions = sum(log.count(n + '.drv from builder ') for log in logs)
            assert executions == 1, (n, executions)
        # A single execution can forward the same log line to several clients.
        starts = {s for job in results for s in re.findall(r'EXEC-(\d+)', job.stderr)}
        assert len(starts) == 1, (n, starts, results)
        for pod in builders:
            assert execute(pod, 'cat', result + '/result').stdout.strip() == n
            assert build(pod, expressions[n], no_build=True) == result


def check_job_budgets():
    for pod in builders:
        result = execute(pod, 'python3', '-c', '''
import json, time
from pathlib import Path
pool = Path(json.loads(Path('/run/distributed-nix-arc.json').read_text())['cgroup'])
service = pool.parent / 'distributed-nix-service'
assert pool.name == 'distributed-nix-jobs'
assert Path('/proc/self/cgroup').read_text().strip().endswith('/' + service.name)
workers = list(pool.glob('arc-build-*'))
if not workers:
    raise SystemExit
worker, = workers
def value(group, name):
    return int((group / name).read_text())
def wait_for(predicate):
    deadline = time.monotonic() + 4
    while not predicate():
        assert time.monotonic() < deadline
        time.sleep(0.05)
assert value(worker, 'memory.oom.group') == 1
assert (worker / 'cpu.max').read_text().startswith('max ')
assert (pool / 'memory.pressure').read_text().startswith('some ')
assert value(worker, 'memory.max') <= value(pool, 'memory.max')
def high():
    return value(worker, 'memory.high')
wait_for(lambda: high() > value(worker, 'memory.max') * 0.7)
single = high()
fixture = pool / 'arc-budget-fixture'
fixture.mkdir()
try:
    (fixture / 'cgroup.procs').write_text('0')
    Path('/proc/self/comm').write_text('Runner.Listener')
    wait_for(lambda: value(fixture, 'cpu.weight') == 10)
    assert high() > single * 0.7
    Path('/proc/self/comm').write_text('Runner.Worker')
    wait_for(lambda: value(fixture, 'cpu.weight') == 100 and high() < single * 0.7)
    Path('/proc/self/comm').write_text('Runner.Listener')
    (fixture / 'cpu.weight').write_text('50')
    wait_for(lambda: value(fixture, 'cpu.weight') == 100 and high() < single * 0.7)
finally:
    (service / 'cgroup.procs').write_text('0')
    fixture.rmdir()
wait_for(lambda: high() > single * 0.7)
print('ok')
''')
        if result.stdout.strip() == 'ok':
            return
    raise AssertionError('no active remote worker')


def scheduled_builds(name):
    command = ('nix', 'build', '--no-link', '--print-out-paths', '--impure',
               '--option', 'substituters', '', '-L')
    build_burst(name, command, local_jobs=0)
    passed('one_execution_per_derivation_in_a_burst')
    build_burst(name + '-local', command, local_jobs=1)
    passed('one_execution_with_local_slots_available')

    command += ('--max-jobs', '0')
    failed = expression(name + '-error', before='echo intentional-failure >&2; exit 31;')
    job = execute(builders[0], *command, '--expr', failed, check=False)
    assert job.returncode != 0 and 'intentional-failure' in job.stderr, job
    executions = sum(kubectl('logs', pod).stdout.count(name + '-error.drv from builder ') for pod in builders)
    assert executions == 1, executions
    passed('propagate_native_failure_without_retry')

    slow = expression(name + '-slow', before='sleep 60;')
    with concurrent.futures.ThreadPoolExecutor() as pool:
        pending = pool.submit(execute, builders[0], *command, '--timeout', '15', '--expr', slow, check=False)
        eventually(check_job_budgets, timeout=12)
        passed('dynamic_job_budgets')
        job = pending.result()
    assert job.returncode != 0 and 'timed out' in job.stderr, job
    def no_workers():
        for pod in builders:
            execute(pod, 'python3', '-c', '''
import json
from pathlib import Path
parent = Path(json.loads(Path('/run/distributed-nix-arc.json').read_text())['cgroup'])
assert parent.is_dir()
assert not list(parent.glob('arc-build-*'))
''')
    eventually(no_workers, timeout=30)
    passed('timeout_cancels_the_last_subscription')


started = time.monotonic()
eventually(ready, timeout=600)
status = json.loads(execute(store, 'distributed-nix', 'status').stdout)
assert len(status) == 4
assert int(execute(store, 'cat', '/proc/fs/nfsd/threads').stdout) > 0
assert execute(store, 'findmnt', '-n', '-T', '/proc/fs/nfsd', '-o', 'FSTYPE').stdout.strip() == 'nfsd'
name = 'helm-e2e-' + uuid.uuid4().hex[:12]
scheduled_builds(name + '-distributed')
plain = expression(name)
output = build(builders[0], plain)
for pod in builders[1:]:
    assert eventually(lambda pod=pod: build(pod, plain, no_build=True)) == output
    assert execute(pod, 'cat', output + '/result').stdout.strip() == name
    filesystem = execute(pod, 'findmnt', '-n', '-T', output, '-o', 'FSTYPE').stdout.strip()
    assert filesystem == 'nfs4', filesystem
passed('native_build_and_shared_reuse')
ca = expression(name + '-ca', ca=True)
ca_output = build(builders[0], ca)
for pod in builders[1:]:
    assert eventually(lambda pod=pod: build(pod, ca, no_build=True)) == ca_output
passed('content_addressed_reuse')
eventually(lambda: check_warm_reuse(builders[0], [(plain, output), (ca, ca_output)]), timeout=30)
passed('warm_reuse_without_republication')
symlink_expression = '''let r = builtins.fromJSON (builtins.readFile /etc/distributed-nix/runtime.json); in
    derivation { name = "%s-symlink"; system = builtins.currentSystem;
      builder = "${builtins.storePath r.bash}/bin/bash";
      args = [ "-ec" "${builtins.storePath r.coreutils}/bin/ln -s ${builtins.storePath r.coreutils} $out" ];
    }''' % name
symlink_output = build(builders[0], symlink_expression)
assert eventually(lambda: build(builders[1], symlink_expression, no_build=True)) == symlink_output
symlink_target = execute(builders[1], 'readlink', symlink_output).stdout.strip()
check_recreated_path(execute, store, builders[1])
passed('recreated_path_native_admission')
scratch = '/run/distributed-nix-builds'
if args.ephemeral_builds:
    assert execute(store, 'test', '-d', scratch, check=False).returncode != 0
    for pod in builders:
        stats = execute(pod, 'stat', '-c', '%d:%i %a', scratch, '/nix/var/nix/builds',
                        '/srv/distributed-nix/worker/nix/var/nix/builds').stdout.splitlines()
        assert len(stats) == 3 and len(set(stats)) == 1 and stats[0].endswith(' 755'), stats
    execute(builders[2], 'touch', scratch + '/' + name)
if args.drain:
    replace_with_worker(builders[2], '/data/' + name + '-drain')
else:
    replace(builders[2])
assert build(builders[2], plain, no_build=True) == output
if args.ephemeral_builds:
    assert execute(builders[2], 'test', '-e', scratch + '/' + name, check=False).returncode != 0
    passed('ephemeral_build_directories')
passed('builder_replacement')
replace(store)
assert execute(builders[1], 'cat', output + '/result').stdout.strip() == name
assert build(builders[1], ca, no_build=True) == ca_output
# A new, unpredictable file forces a server round trip on the pre-existing
# client mount. Reading an old tiny build output alone could hit the page cache.
probe = '/.e2e-nfs-' + uuid.uuid4().hex
content = uuid.uuid4().hex
execute(store, 'bash', '-ec', 'printf %s "$2" > "$1"', 'probe',
        '/srv/distributed-nix/origin' + probe, content)
try:
    for pod in builders:
        assert execute(pod, 'cat', '/var/lib/distributed-nix/lower' + probe).stdout == content
finally:
    execute(store, 'rm', '/srv/distributed-nix/origin' + probe)
passed('store_replacement_and_nfs_reconnect')

# Restart just the container: the pod network namespace survives a crash, so
# startup must also recover kernel NFSD threads left behind by its predecessor.
before = json.loads(kubectl('get', 'pod', store, '-o', 'json').stdout)
container_id = before['status']['containerStatuses'][0]['containerID']
execute(store, 'python3', '-c', '''import os, signal
children = open('/proc/1/task/1/children').read().split()
owners = [int(pid) for pid in children if open('/proc/' + pid + '/cmdline', 'rb').read().split(b'\\0')[-2:] == [b'pod', b'']]
assert len(owners) == 1, owners
os.kill(owners[0], signal.SIGKILL)
''', check=False)
def restarted():
    current = json.loads(kubectl('get', 'pod', store, '-o', 'json').stdout)
    assert current['metadata']['uid'] == before['metadata']['uid']
    replacement = current['status']['containerStatuses'][0].get('containerID')
    assert replacement and replacement != container_id
    ready()
eventually(restarted, timeout=300)
assert int(execute(store, 'cat', '/proc/fs/nfsd/threads').stdout) > 0
probe = '/.e2e-nfs-' + uuid.uuid4().hex
execute(store, 'touch', '/srv/distributed-nix/origin' + probe)
try:
    for pod in builders:
        execute(pod, 'stat', '/var/lib/distributed-nix/lower' + probe)
finally:
    execute(store, 'rm', '/srv/distributed-nix/origin' + probe)
passed('store_container_crash_and_nfs_recovery')

# A missing member must stop collection before deleting shared bytes.
kubectl('scale', 'statefulset', base + '-builder', '--replicas=2')
try:
    kubectl('wait', '--for=delete', 'pod/' + builders[2], '--timeout=180s')
    failed = execute(store, 'distributed-nix', 'gc', check=False)
    assert failed.returncode != 0, failed.stdout
    assert execute(builders[1], 'cat', output + '/result').stdout.strip() == name
finally:
    kubectl('scale', 'statefulset', base + '-builder', '--replicas=3')
eventually(ready, timeout=300)
passed('missing_peer_fails_closed')

# Below the budget, housekeeping still releases abandoned transfer metadata.
execute(store, 'bash', '-ec', 'mkdir -p /var/lib/distributed-nix/incoming; echo \'{}\' > /var/lib/distributed-nix/incoming/e2e-abandoned.json')
maintenance = json.loads(execute(store, 'env',
    'DISTRIBUTED_NIX_GC_MIN_FREE_PERCENT=1', 'DISTRIBUTED_NIX_GC_TARGET_FREE_PERCENT=2',
    'distributed-nix', 'gc', '--if-needed').stdout)
assert 'skipped' in maintenance, maintenance
assert execute(store, 'test', '-e', '/var/lib/distributed-nix/incoming/e2e-abandoned.json', check=False).returncode != 0
passed('maintenance_without_disk_pressure')

failed = execute(store, 'env', 'DISTRIBUTED_NIX_FAILPOINT=online-after-barriers',
                 'distributed-nix', 'gc', check=False)
assert failed.returncode == 137, (failed.returncode, failed.stderr)
execute(store, "test", "-f", "/var/lib/distributed-nix/online-master.json")
execute(store, 'distributed-nix', 'gc')
passed('coordinator_crash_resume')

barrier = '/work/' + name + '-barrier'
execute(builders[1], 'mkdir', '-m', '0777', barrier)
execute(builders[1], 'mkfifo', '-m', '0666', barrier + '/ready', barrier + '/release')
with concurrent.futures.ThreadPoolExecutor() as pool:
    future = pool.submit(build, builders[1], expression(name + '-active', barrier=True), barrier=barrier)
    # The build acknowledges startup, then blocks until this test releases it.
    execute(builders[1], 'bash', '-ec', 'read -r signal < "$1"; test "$signal" = ready', 'barrier', barrier + '/ready')
    try:
        if args.ephemeral_builds:
            assert execute(builders[1], 'find', scratch, '-mindepth', '2', '-name', 'build', '-type', 'd').stdout
        execute(store, 'distributed-nix', 'gc')
        assert not future.done(), 'build finished before its release barrier'
    finally:
        execute(builders[1], 'bash', '-ec', 'echo release > "$1"', 'barrier', barrier + '/release')
    live = future.result(timeout=180)
    assert execute(builders[1], 'cat', live + '/result').stdout.strip() == name + '-active'
execute(builders[1], 'rm', '-rf', barrier)
passed('build_during_gc')

# All pods which touched the first output are retired, then GC can reclaim it.
for pod in builders:
    replace(pod)
budgeted = json.loads(execute(store, 'env',
    'DISTRIBUTED_NIX_GC_MAX_STORE_BYTES=2', 'DISTRIBUTED_NIX_GC_TARGET_STORE_BYTES=1',
    'distributed-nix', 'gc', '--if-needed').stdout)
assert budgeted['bytes_freed'] > 0 and budgeted['pressure_remaining'], budgeted
assert execute(store, 'test', '-e', '/srv/distributed-nix/origin' + output, check=False).returncode != 0
passed('unrooted_output_collected')
assert execute(store, 'test', '-L', '/srv/distributed-nix/origin' + symlink_output, check=False).returncode != 0
for pod in [store, *builders]:
    execute(pod, 'test', '-x', symlink_target + '/bin/ln')
passed('symlink_collected_without_unmounting_live_target')
report['elapsed_seconds'] = round(time.monotonic() - started, 2)
print(json.dumps(report, indent=2), flush=True)
