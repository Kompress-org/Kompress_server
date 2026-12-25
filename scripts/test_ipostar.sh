#!/usr/bin/env bash
set -euo pipefail

if [[ -z ${IPOSTAR_SANDBOX_PARTICIPANT:-} ]]; then
    read -r -p 'Sandbox Peppol ID (0245:DIČ): ' IPOSTAR_SANDBOX_PARTICIPANT || true
fi
if [[ ! $IPOSTAR_SANDBOX_PARTICIPANT =~ ^0245:[0-9]{10}$ ]]; then
    echo 'Expected 0245: followed by ten digits.' >&2
    exit 1
fi
if [[ -z ${IPOSTAR_SANDBOX_API_KEY:-} ]]; then
    IFS= read -rs -p 'Sandbox REST API key: ' IPOSTAR_SANDBOX_API_KEY || true
    echo >&2
fi
if [[ -z $IPOSTAR_SANDBOX_API_KEY || $IPOSTAR_SANDBOX_API_KEY =~ [[:space:]] ]]; then
    echo 'A sandbox API key without whitespace is required.' >&2
    exit 1
fi

export IPOSTAR_SANDBOX_PARTICIPANT IPOSTAR_SANDBOX_API_KEY
if [[ -z ${KOMPRESS_PEPPOL_VALIDATORS:-} ]]; then
    echo 'Local Peppol checks are off. The iPoštár sandbox will validate the invoices.'
fi
export RUST_MIN_STACK=16777216
tmp=$(mktemp -d /tmp/kompress-ipostar.XXXXXXXX)
trap 'rm -rf -- "$tmp"' EXIT
bash ./scripts/test_isolated.sh "$tmp" cargo test --manifest-path "${PWD%/*}/Cargo.toml" -p server --features full --lib -- \
    modules::einvoicing::tests::database::ipostar::network::sandbox_suite --ignored --exact --nocapture
