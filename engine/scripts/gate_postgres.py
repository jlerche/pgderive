"""One disposable Docker container hosting independently initialized PG clusters."""
import gzip
import json
import os
import subprocess
import tarfile
import time


DATA = '/var/lib/postgresql/data'
INITIALIZE = r'''
set -eu
data=/var/lib/postgresql/data
chown postgres:postgres "$data"
chmod 700 "$data"
printf '%s\n' postgres > "$data/password"
chown postgres:postgres "$data/password"
chmod 600 "$data/password"
initialize() {
    local port="$1"
    local lane="$data/lane-$port"
    install -d -o postgres -g postgres "$lane" "$lane/socket"
    gosu postgres initdb --pgdata "$lane/data" --auth-host=scram-sha-256 --auth-local=trust \
        --username=postgres --pwfile="$data/password" > "$lane/initdb.log" 2>&1
    printf 'host all all all scram-sha-256\nhost replication all all scram-sha-256\n' >> "$lane/data/pg_hba.conf"
    gosu postgres pg_ctl --pgdata "$lane/data" --log "$lane/postgres.log" --wait \
        --options "-h '*' -k $lane/socket -p $port -c wal_level=logical -c max_replication_slots=96 -c max_wal_senders=96 -c max_connections=300" start
    gosu postgres createdb --host "$lane/socket" --port "$port" pgderive_dev
}
ports=("$@")
pids=()
for port in "${ports[@]}"; do
    initialize "$port" &
    pids+=("$!")
done
for index in "${!pids[@]}"; do
    if wait "${pids[index]}"; then
        printf 'PostgreSQL lane %s initialized\n' "${ports[index]}"
    else
        printf 'PostgreSQL lane %s initialization exited %s\n' "${ports[index]}" "$?" >&2
    fi
done
exec sleep infinity
'''


class PostgresPool:
    def __init__(self, name, count):
        self.name = name
        self.cluster_ports = list(range(5500, 5500 + count))
        self.tmpfs = {DATA: 'rw,size=64m'}
        publish = []
        for port in self.cluster_ports:
            self.tmpfs[f'{DATA}/lane-{port}'] = 'rw,size=1g'
            publish += ['-p', f'127.0.0.1::{port}']
        mounts = [arg for directory, options in self.tmpfs.items()
                  for arg in ('--tmpfs', f'{directory}:{options}')]
        subprocess.run(
            ['docker', 'run', '-d', '--name', self.name, '--shm-size', f'{count * 64}m',
             *mounts, *publish, '--entrypoint', 'bash', 'postgres:17',
             '-c', INITIALIZE, 'initialize', *map(str, self.cluster_ports)],
            check=True, capture_output=True,
        )
        info = json.loads(subprocess.check_output(['docker', 'inspect', self.name]))[0]
        assert not info['Mounts'] and info['HostConfig']['Tmpfs'] == self.tmpfs, 'Gate PostgreSQL requires tmpfs'
        self.ports = {port: info['NetworkSettings']['Ports'][f'{port}/tcp'][0]['HostPort']
                      for port in self.cluster_ports}

    def lane(self, index, output):
        port = self.cluster_ports[index]
        return PostgresLane(self.name, port, self.ports[port], output, self.tmpfs)

    def cleanup(self):
        subprocess.run(['docker', 'rm', '-f', self.name], check=True, capture_output=True)

    def preserve_logs(self, output):
        with (output / 'postgres-pool.log').open('wb') as target:
            subprocess.run(['docker', 'logs', self.name], stdout=target, stderr=subprocess.STDOUT, check=False)


class PostgresLane:
    def __init__(self, container, cluster_port, host_port, output, tmpfs):
        self.container = container
        self.name = f'{container}:{cluster_port}'
        self.directory = f'{DATA}/lane-{cluster_port}'
        self.port = host_port
        self.output = output
        (output / 'postgres-postgres.json').write_text(json.dumps({
            'container': self.container, 'cluster_port': cluster_port, 'port': self.port,
            'tmpfs': tmpfs, 'mounts': [],
        }) + '\n')

    def ready(self):
        env = {**os.environ, 'PGPASSWORD': 'postgres', 'PGCONNECT_TIMEOUT': '2'}
        deadline = time.monotonic() + 60
        probe = ['psql', '-h', '127.0.0.1', '-p', self.port, '-U', 'postgres', '-d', 'pgderive_dev',
                 '-Atc', 'SELECT system_identifier FROM pg_control_system()']
        while True:
            result = subprocess.run(probe, env=env, capture_output=True, timeout=5)
            if result.returncode == 0:
                self.system_identifier = int(result.stdout)
                return
            if time.monotonic() >= deadline:
                raise RuntimeError(f'PostgreSQL did not become ready for {self.name}: {result.stderr.decode()}')
            time.sleep(.2)

    def preserve(self):
        """Keep the container and copy the lane logs even when archive creation fails."""
        try:
            subprocess.run(['docker', 'exec', self.container, 'gosu', 'postgres', 'pg_ctl',
                            '--pgdata', f'{self.directory}/data', '--mode', 'immediate', '--wait', 'stop'],
                           check=True, capture_output=True)
            path = self.output / 'postgres-evidence.tar.gz'
            with gzip.open(path, 'wb', compresslevel=1) as target, subprocess.Popen(
                ['docker', 'exec', self.container, 'tar', '-C', self.directory, '-cf', '-', 'data'],
                stdout=subprocess.PIPE,
            ) as source:
                while chunk := source.stdout.read(1024 * 1024):
                    target.write(chunk)
                if source.wait(timeout=30):
                    raise RuntimeError(f'PostgreSQL evidence archive failed for {self.name}')
            with tarfile.open(path, 'r:gz') as saved:
                names = saved.getnames()
            assert 'data/global/pg_control' in names
            assert any(name.startswith('data/pg_wal/') and len(name.rsplit('/', 1)[-1]) == 24
                       for name in names)
        finally:
            for log in ('initdb.log', 'postgres.log'):
                with (self.output / log).open('wb') as target:
                    subprocess.run(['docker', 'exec', self.container, 'cat', f'{self.directory}/{log}'],
                                   stdout=target, stderr=subprocess.STDOUT, check=False)
