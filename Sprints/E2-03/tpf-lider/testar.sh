#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")"

if ! command -v mvn >/dev/null 2>&1; then
    echo "Maven não encontrado. Instala Maven 3.8+ e volta a executar este script." >&2
    exit 1
fi

mvn --no-transfer-progress test-compile dependency:build-classpath \
    -Dmdep.outputFile=target/test-classpath.txt

mkdir -p target/test-data
classpath="target/test-classes:target/classes:$(cat target/test-classpath.txt)"
java_options=("-Djava.io.tmpdir=$(realpath target/test-data)")
if [[ "${SEM_ACL:-false}" == "true" ]]; then
    java_options+=("-Dtpf.tests.semAcl=true")
fi

java "${java_options[@]}" -cp "$classpath" tpf.ArquivoTests
