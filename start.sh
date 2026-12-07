#!/usr/bin/env bash
set -e

cd -- "$(dirname -- "${BASH_SOURCE[0]}")"

if [[ ! -d .venv ]]; then
    mkdir .venv
    touch .venv/.install-pending
fi

if [[ -f .venv/.install-pending ]]; then
    (
        mkdir .venv/.setup-lock
        trap 'rmdir .venv/.setup-lock' EXIT

        if [[ -f .venv/.install-pending ]]; then
            python -m venv .venv
            source .venv/bin/activate
            python -m pip install -r requirements.txt
            rm .venv/.install-pending
        fi
    )
fi

source .venv/bin/activate
exec python main.py
