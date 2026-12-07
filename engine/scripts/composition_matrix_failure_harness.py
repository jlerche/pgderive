#!/usr/bin/env python3
"""Live proof that new matrix traces preserve, replay and minimize same-kind failures."""
import json
from worker_harness import harness_arguments
from application_portfolio_harness import run_case
from failure_harness import minimized_replay
from composition_matrix_harness import MatrixFixture
from composition_matrix_trace import generate, validate


class InjectedFixture(MatrixFixture):
    def memory(self):
        result = super().memory()
        if 99 in self.model['entry']:
            result[('test-only-oracle-fault',None)] += 1
        return result


def main():
    output, command = harness_arguments()
    trace = generate('distinct',10000)
    trace['history'] = [
        {'rollback':False,'operations':[]},
        {'rollback':False,'operations':[{'table':'entry','kind':'upsert','row':dict(id=99,account_id=1,amount=7)}]},
        {'rollback':False,'operations':[{'table':'region','kind':'delete','id':2}]},
    ]
    saved = minimized_replay(output, lambda: run_case(output, command, trace, 'injected',
                                                      fixture_factory=InjectedFixture, validator=validate))
    run_case(output,command,saved,'without-sentinel',fixture_factory=MatrixFixture,validator=validate)
    (output/'qualification.json').write_text(json.dumps({'test_only_oracle_injection':True,
        'reduction':'1-minimal','fixture_dump':True,'saved_trace_uninjected_replay':'passed',
        'scope':'tests failure machinery; no actual engine defect asserted'})+'\n')


if __name__=='__main__': main()
