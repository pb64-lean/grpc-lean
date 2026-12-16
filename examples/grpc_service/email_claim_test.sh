#!/usr/bin/env bash
# Requires PostgreSQL tools, grpcurl, jq, openssl and the example's free port 5433.
set -euo pipefail

server=$1
schema=$2
proto=$3
tmp=$(mktemp -d)
export PGDATA="$tmp/db" PGHOSTADDR=127.0.0.1 PGPORT=5433 PGUSER=postgres
cleanup() {
    if [[ -n ${server_pid:-} ]]; then
        kill "$server_pid" 2>/dev/null || true
        wait "$server_pid" 2>/dev/null || true
    fi
    if [[ -f "$PGDATA/postmaster.pid" ]]; then
        pg_ctl -m immediate -w stop
    fi
    rm -rf "$tmp"
}
trap cleanup EXIT

# Start a disposable cluster. Even a stronger database default must not leave
# a waiting claimant checking a snapshot from before the first claim committed.
PGPASSWORD=$(openssl rand -hex 24)
export PGPASSWORD
initdb -U "$PGUSER" --encoding=UTF8 --auth-host=scram-sha-256 --auth-local=trust \
    --pwfile=<(echo "$PGPASSWORD") >/dev/null
# Require this cluster to own exactly the client address before running SQL.
# If the port is in use, pg_ctl fails and set -e stops the test here.
pg_ctl -w -o "-h $PGHOSTADDR -p $PGPORT -k ''" start
createdb userservice
export PGDATABASE=userservice
psql -Xq -v ON_ERROR_STOP=1 -f "$schema" \
    -c "ALTER DATABASE userservice SET default_transaction_isolation = 'repeatable read'"

"$server" 0 >"$tmp/server.log" &
server_pid=$!
for _ in {1..100}; do
    if [[ -s "$tmp/server.log" ]] && read -r line <"$tmp/server.log"; then
        break
    fi
    kill -0 "$server_pid" 2>/dev/null || break
    sleep 0.05
done
[[ ${line:-} =~ :([0-9]+)$ ]] || { echo "Server did not start" >&2; exit 1; }
host="127.0.0.1:${BASH_REMATCH[1]}"

user_rpc() {
    grpcurl -plaintext -max-time 15 -import-path "$(dirname "$proto")" -proto "$(basename "$proto")" \
        -d "$2" "$host" "userservice.UserService/$1"
}

# Let reads proceed but block writes. Without serialization both users pass
# the conflict check and queue their UPDATEs before we release the table.
coproc gate { psql -XqAt -v ON_ERROR_STOP=1; }
echo "BEGIN; LOCK TABLE users IN SHARE MODE; SELECT 1;" >&"${gate[1]}"
read -rt 10 ready <&"${gate[0]}"
[[ $ready == 1 ]]
for id in 1 2; do
    user_rpc UpdateUser "{\"userId\":$id,\"email\":\"claim@example.org\"}" >"$tmp/$id.json" &
    pids[id]=$!
done
for _ in {1..100}; do
    waiting=$(psql -XqAtc "SELECT count(DISTINCT pid) FROM pg_locks WHERE NOT granted")
    [[ $waiting == 2 ]] && break
    sleep 0.05
done
[[ $waiting == 2 ]] || { echo "The two updates did not overlap" >&2; exit 1; }
echo "COMMIT;" >&"${gate[1]}"
wait "${pids[1]}"
wait "${pids[2]}"

jq -es '([.[] | select(.success)] | length) == 1 and
        ([.[] | select(.errorMessage == "Email already taken")] | length) == 1' \
    "$tmp/1.json" "$tmp/2.json" || { cat "$tmp/"*.json >&2; exit 1; }
[[ $(psql -XqAtc "SELECT count(*) FROM users WHERE email = 'claim@example.org'") == 1 ]]

# VARCHAR(255) drops excess spaces on assignment but compares them literally.
email=$(jq -nr '"a" * 255')
user_rpc CreateUser "{\"username\":\"boundary\",\"email\":\"$email\"}" |
    jq -e --arg email "$email" '.success and .user.email == $email'
# Hold the overlong key. Both writes must reject it without waiting for this lock.
echo "BEGIN; SELECT 1 FROM pg_advisory_xact_lock(hashtextextended('$email ', 0));" >&"${gate[1]}"
read -rt 10 ready <&"${gate[0]}"
[[ $ready == 1 ]]
user_rpc CreateUser "{\"username\":\"overflow\",\"email\":\"$email \"}" >"$tmp/create.json" &
create_pid=$!
user_rpc UpdateUser "{\"userId\":3,\"email\":\"$email \"}" >"$tmp/update.json"
wait "$create_pid"
printf 'COMMIT;\n\\q\n' >&"${gate[1]}"
jq -es 'length == 2 and all(.[]; .success != true and .errorMessage == "Email exceeds 255 characters")' \
    "$tmp/create.json" "$tmp/update.json" || { cat "$tmp/"{create,update}.json >&2; exit 1; }
[[ $(psql -XqAtc "SELECT count(*) FROM users WHERE email = '$email'") == 1 ]]

# The column limit counts characters, including multibyte ones.
email=$(jq -nr '"é" * 255')
user_rpc UpdateUser "{\"userId\":3,\"email\":\"$email\"}" |
    jq -e --arg email "$email" '.success and .user.email == $email'

# Keep NUL escaped in JSON until grpcurl encodes the protobuf string.
expect_invalid_argument() {
    local result
    if result=$(user_rpc "$@" 2>&1) || [[ $result != *"Code: InvalidArgument"* ]]; then
        printf 'Expected InvalidArgument for %s, got %s\n' "$1" "$result" >&2
        exit 1
    fi
}

before=$(psql -XqAtc 'SELECT * FROM users ORDER BY id')
for prefix in "$(jq -nr '"b" * 255')" short; do
    expect_invalid_argument CreateUser "{\"username\":\"nul_email\",\"email\":\"$prefix\\u0000suffix\"}"
    expect_invalid_argument UpdateUser "{\"userId\":3,\"email\":\"$prefix\\u0000suffix\"}"
done
expect_invalid_argument CreateUser '{"username":"nul\u0000suffix","email":"nul@example.org"}'
expect_invalid_argument UpdateUser '{"userId":3,"username":"nul\u0000suffix"}'
[[ $(psql -XqAtc 'SELECT * FROM users ORDER BY id') == "$before" ]]
