"""Owned fixture databases with retained SQL evidence on failure."""
from contextlib import contextmanager
import json
import os
import subprocess


def postgres_port():
    return os.environ.get('PGDERIVE_TEST_POSTGRES_PORT', '55434')


def control_sql(statement, *, port, evidence=None):
    command = ['psql', '-h', '127.0.0.1', '-p', port, '-U', 'postgres', '-d', 'postgres',
               '-v', 'ON_ERROR_STOP=1', '-Atc', statement]
    environment = {**os.environ, 'PGPASSWORD': os.environ.get('PGPASSWORD', 'postgres')}
    result = subprocess.run(command, env=environment, capture_output=True, text=True)
    if evidence is not None:
        with evidence.open('a') as log:
            log.write(statement+'\n'+result.stdout+result.stderr)
    result.check_returncode()
    return result.stdout


@contextmanager
def database(name, output, options=''):
    port = postgres_port()
    evidence = output/'database-commands.log'
    statement = f'CREATE DATABASE {name}'
    if options:
        statement += f' {options}'
    control_sql(statement, port=port, evidence=evidence)
    try:
        (output/'database.json').write_text(json.dumps({'owned_database': name, 'port': port})+'\n')
        yield name
    except BaseException:
        print('Preserving failed owned database:', name, flush=True)
        raise
    else:
        control_sql(f'DROP DATABASE {name}', port=port, evidence=evidence)
