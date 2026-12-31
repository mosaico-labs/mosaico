# Shared by the hooks in this folder: the files each component's checks depend on.

MOSAICOD=(
    'mosaicod/*.rs' 'mosaicod/*.toml' 'mosaicod/*Cargo.lock' 'mosaicod/*.sql'
    'mosaicod/*.sqlx/*.json' 'proto/*.proto'
)
SDK_RUST=(
    'sdk/*.rs' 'sdk/*Cargo.toml' 'sdk/*Cargo.lock' 'sdk/*rustfmt.toml' 'sdk/*clippy.toml'
    'mosaicod/crates/mosaicod-proto/*' 'proto/*.proto'
)
SDK_PYTHON=(
    'sdk/python/*.py' 'sdk/python/*.pyi' 'sdk/python/*.ipynb' 'sdk/python/pyproject.toml'
    'sdk/python/uv.lock'
)

# Git sets variables such as GIT_INDEX_FILE for its hooks. They would affect the
# git commands that build scripts run from other folders.
clear_git_env() {
    unset $(git rev-parse --local-env-vars)
}
