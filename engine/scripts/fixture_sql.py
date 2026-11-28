"""Reuse one test client while preserving psql -Atc simple-protocol semantics."""
import subprocess
import sys

from psycopg import OperationalError, pq
from psycopg.conninfo import make_conninfo


class Session:
    def __init__(self, argv, password):
        self.argv = argv
        self.quiet = '-q' in argv
        self.prelude = [value for option, value in zip(argv, argv[1:]) if option == '-c']
        self.settings = make_conninfo(
            host=argv[argv.index('-h') + 1],
            port=argv[argv.index('-p') + 1],
            user=argv[argv.index('-U') + 1],
            dbname=argv[argv.index('-d') + 1],
            password=password,
        ).encode()
        self.connection = None
        self.reconnect = False

    def close(self):
        if self.connection is not None:
            self.connection.finish()
            self.connection = None

    def query(self, statement):
        try:
            if self.connection is None:
                self.connection = pq.PGconn.connect(self.settings)
                if self.connection.status != pq.ConnStatus.OK:
                    raise OperationalError(self.connection.get_error_message())
                self.connection.notice_handler = self.notice
            self.reconnect = False
            parts = [self.execute(item) for item in (*self.prelude, statement)]
            if self.reconnect:
                # PostgreSQL loads database and role defaults only at connection start.
                self.close()
                return ''.join(parts)
            # A psql invocation releases open transactions and all session-local
            # settings, temporary tables, locks and subscriptions on exit.
            if self.connection.transaction_status != pq.TransactionStatus.IDLE:
                self.execute('ROLLBACK')
            self.execute('DISCARD ALL')
            return ''.join(parts)
        except OperationalError as error:
            self.close()
            print(error, file=sys.stderr)
            raise subprocess.CalledProcessError(
                1, [*self.argv, statement], stderr=str(error)
            ) from error
        except BaseException:
            self.close()
            raise

    def notice(self, result):
        print(result.error_message.decode(), file=sys.stderr, end='')

    def execute(self, statement):
        self.connection.send_query(statement.encode())
        output = []
        while (result := self.connection.get_result()) is not None:
            if result.status == pq.ExecStatus.TUPLES_OK:
                for row in range(result.ntuples):
                    values = ((result.get_value(row, column) or b'').decode()
                              for column in range(result.nfields))
                    output.append('|'.join(values) + '\n')
            elif result.status == pq.ExecStatus.COMMAND_OK:
                if result.command_status in {b'ALTER DATABASE', b'ALTER ROLE', b'ALTER SYSTEM'}:
                    self.reconnect = True
                if not self.quiet:
                    output.append(result.command_status.decode() + '\n')
            elif result.status != pq.ExecStatus.EMPTY_QUERY:
                raise OperationalError(result.get_error_message() or 'Unsupported fixture SQL result')
        return ''.join(output)
