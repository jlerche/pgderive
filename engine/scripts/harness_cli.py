"""Command prefixes for harnesses with custom positional arguments or flags."""


def worker_command(arguments):
    return arguments[1:] if arguments[:1] == ['--'] else arguments
