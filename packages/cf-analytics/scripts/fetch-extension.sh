#!/bin/sh
# Downloads the DuckLake extension for the installed DuckDB version into a git-ignored cache at the
# repository root. The engine loads it from there when `INSTALL ducklake` is not possible (for
# example in a sandbox where DuckDB cannot reach the network itself).
#
#   sh scripts/fetch-extension.sh
#
# The engine looks for the file in this order: the `extensionPath` option, DUCKLAKE_EXTENSION_PATH,
# `.duckdb-extensions/` in the working directory or any parent, then `INSTALL ducklake; LOAD ducklake`.
set -eu

here=$(cd "$(dirname "$0")" && pwd)
root=$(cd "$here/../../.." && pwd)

info=$(cd "$here/.." && node -e '
  import("@duckdb/node-api").then(async ({ DuckDBInstance }) => {
    const c = await (await DuckDBInstance.create(":memory:")).connect();
    const r = await c.runAndReadAll("SELECT version() AS v, (SELECT platform FROM pragma_platform()) AS p");
    const [v, p] = r.getRows()[0];
    console.log(v + " " + p);
  });
')
version=${info% *}
platform=${info#* }

dir="$root/.duckdb-extensions/$version/$platform"
file="$dir/ducklake.duckdb_extension"
if [ -f "$file" ]; then
  echo "already present: $file"
  exit 0
fi

mkdir -p "$dir"
url="https://extensions.duckdb.org/$version/$platform/ducklake.duckdb_extension.gz"
echo "fetching $url"
curl -fsS -o "$file.gz" "$url"
gunzip "$file.gz"
echo "saved $file"
