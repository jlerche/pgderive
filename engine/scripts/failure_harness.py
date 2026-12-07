"""Check the reducer evidence shared by deliberate oracle-fault harnesses."""
import json

from application_portfolio_harness import DifferentialFailure


def minimized_replay(output, run_injected):
    try:
        run_injected()
    except DifferentialFailure as error:
        assert error.kind == 'memory_oracle'
    else:
        raise AssertionError('sentinel was not observed')
    evidence = output/'injected'
    failure = json.loads((evidence/'failure.json').read_text())
    assert failure['reduction']['status'] == '1-minimal', failure
    reduced = failure['reduction']['history']
    assert len(reduced) == 1 and reduced[0]['operations'][0]['row']['id'] == 99, reduced
    assert (evidence/'failure-fixture.sql').exists()
    return json.loads((evidence/'minimized-replay.json').read_text())
