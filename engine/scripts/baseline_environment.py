"""Build environment for comparable uninstrumented release baselines."""
import os


def release_environment():
    overrides = {'RUSTFLAGS', 'CARGO_ENCODED_RUSTFLAGS', 'RUSTC_WRAPPER', 'RUSTC_WORKSPACE_WRAPPER',
                 'LLVM_PROFILE_FILE', 'CARGO_BUILD_RUSTFLAGS'}
    return {name: value for name, value in os.environ.items()
            if name not in overrides and not name.startswith('CARGO_PROFILE_RELEASE_')}
