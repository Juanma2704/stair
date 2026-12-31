#!/bin/sh
# SPDX-License-Identifier: Apache-2.0
# Runs the starter of a packed SDK as a developer does, on real Docker (P19.5 E5 step 6).
#
#   scripts/starter-check.sh <stairlabs tarball>
#
# It writes the app with `stair new`, starts `npm run dev`, signs in the two sample people, adds a
# note, saves a new column and a new function, ends the command, and starts it again. STAIR_IMAGE
# names a server image built here; without it the SDK starts the published image of its version.
# At the end it removes the containers and the volumes of its own server, and no others.
set -eu
[ $# -eq 1 ] && [ -f "$1" ] || { printf 'usage: starter-check.sh <stairlabs tarball>\n' >&2; exit 2; }
tarball=$(cd "$(dirname "$1")" && pwd)/$(basename "$1")
for tool in docker node npm npx curl; do
  command -v "$tool" > /dev/null 2>&1 || { printf 'starter-check: %s is not installed\n' "$tool" >&2; exit 1; }
done
unset STAIR_URL STAIR_ORG STAIR_TOKEN STAIR_ADMIN_TOKEN STAIR_DEPLOY_KEY GITHUB_CLIENT_ID GITHUB_CLIENT_SECRET
export NEXT_TELEMETRY_DISABLED=1

scratch=$(mktemp -d)
app=$scratch/starter-check
log=$scratch/dev.log
dev_pid=
step() { printf '==> %s\n' "$*"; }
fail() {
  printf 'starter-check: %s\n' "$*" >&2
  if [ -f "$log" ]; then printf 'The last lines of npm run dev:\n' >&2; tail -n 40 "$log" >&2; fi
  exit 1
}

# The server that the app's own record names; nothing before there is a record.
server() { node -p 'JSON.parse(fs.readFileSync(process.argv[1], "utf8")).local.server' "$app/.stair/dev.json" 2> /dev/null || true; }
of_server() { docker "$@" --quiet --filter "label=com.docker.compose.project=$(server)"; }
containers() { [ -z "$(server)" ] || of_server ps --all; }

# Whether a program of the command still runs. An ended one that nobody has collected does not count.
dev_runs() { ps -A -o pgid= -o stat= | awk -v group="$dev_pid" '$1 == group && $2 !~ /^Z/ { found = 1 } END { exit !found }'; }
stop_dev() {
  [ -n "$dev_pid" ] || return 0
  # The command and everything below it are one process group, as in a terminal.
  kill -INT "-$dev_pid" 2> /dev/null || true
  waited=0
  while dev_runs; do
    [ "$waited" -lt 40 ] || { kill -KILL "-$dev_pid" 2> /dev/null || true; dev_pid=; return 1; }
    sleep 1
    waited=$((waited + 1))
  done
  dev_pid=
}
clean_up() {
  stop_dev || true
  if [ -n "$(server)" ]; then
    containers | xargs docker rm --force > /dev/null 2>&1 || true
    of_server volume ls | xargs docker volume rm > /dev/null 2>&1 || true
    of_server network ls | xargs docker network rm > /dev/null 2>&1 || true
  fi
  rm -rf "$scratch"
}
trap clean_up EXIT
trap 'exit 1' INT TERM

# Starts `npm run dev` and waits for the app's address.
start_dev() {
  : > "$log"
  dev_pid=$(cd "$app" && node -e '
    const log = fs.openSync(process.argv[1], "a");
    const child = child_process.spawn("npm", ["run", "dev"], { detached: true, stdio: ["ignore", log, log] });
    console.log(child.pid);
    child.unref();' "$log")
  site=
  waited=0
  while [ -z "$site" ]; do
    dev_runs || fail "npm run dev ended"
    [ "$waited" -lt 300 ] || fail "npm run dev did not start the app in five minutes"
    sleep 1
    waited=$((waited + 1))
    site=$(sed -n 's/.*Local: *\(http[^ ]*\).*/\1/p' "$log" | head -n 1)
  done
  curl -fsS -o /dev/null --retry 30 --retry-delay 1 --retry-connrefused "$site/sign-in" || fail "the app does not answer"
}

# One person's browser: a cookie jar.
page() { curl -sS -L -b "$scratch/$1" -c "$scratch/$1" "$site/"; }
sign_in() {
  curl -fsS -o /dev/null -b "$scratch/$1" -c "$scratch/$1" -H "Origin: $site" -d "person=sample:$1" "$site/api/sample" ||
    fail "$1 could not sign in"
}
add_note() {
  action=$(page "$1" | sed -n 's/.*name="\($ACTION_ID_[0-9a-f]*\)"\/><input aria-label="New note".*/\1/p')
  [ -n "$action" ] || return 1
  curl -sS -o /dev/null -b "$scratch/$1" -c "$scratch/$1" -H "Origin: $site" -F "$action=" -F "text=$2" "$site/"
}
sees() { page "$1" | sed 's/<!-- -->//g' | grep -q "$2"; }
# Tries for half a minute: a save takes a moment to reach the server.
soon() {
  waited=0
  until "$@"; do
    [ "$waited" -lt 30 ] || return 1
    sleep 1
    waited=$((waited + 1))
  done
}

step "writing the app from $(basename "$tarball")"
mkdir "$scratch/tool"
printf '{ "name": "starter-check-tool", "private": true }\n' > "$scratch/tool/package.json"
(cd "$scratch/tool" && npm install --no-package-lock "$tarball" > /dev/null && npx --no-install stair new "$app" > /dev/null) ||
  fail "stair new failed"
(cd "$app" && npm install --no-package-lock "$tarball" > /dev/null) || fail "the app's packages did not install"

step "starting the server and the app with npm run dev"
start_dev

step "Ana writes a note, and Ben does not see it"
sign_in ana
add_note ana "first-note" || fail "Ana's page has no form for a note"
soon sees ana "first-note" || fail "Ana does not see her note"
sign_in ben
sees ben "Ben" || fail "Ben is not signed in"
if sees ben "first-note"; then fail "Ben sees Ana's note"; fi

step "a new column and a new function reach the page after a save"
edit() {
  node -e '
    const [path, from, to] = process.argv.slice(1);
    const text = fs.readFileSync(path, "utf8");
    if (!text.includes(from)) throw new Error(`${path} has no ${from}`);
    fs.writeFileSync(path, text.replace(from, () => to));' "$app/$1" "$2" "$3" || fail "the starter's $1 changed; update this script"
}
edit stair/tables.ts 'created_at: c.timestamptz().notNull(),' 'created_at: c.timestamptz().notNull(),
  mood: c.text(),'
printf '%s\n' '' 'export const moodNotesOf = query({' \
  '  args: { who: c.text(), how: c.text() },' \
  '  body: ({ who, how }) => notes.where({ owner: who, mood: how }),' \
  '});' >> "$app/stair/notes.ts"
# shellcheck disable=SC2016
edit lib/data.ts 'body: row.body' 'body: `${row.mood} ${row.body}`'
edit lib/data.ts 'api.notes.notesOf, { who: person.id }' 'api.notes.moodNotesOf, { who: person.id, how: "calm" }'
edit stair/notes.ts 'body: text, created_at' 'body: text, mood: "calm", created_at'
second_note() { add_note ana "second-note" && sees ana "calm second-note"; }
soon second_note || fail "the page does not show the new column and function"

step "one Ctrl-C ends both"
stop_dev || fail "npm run dev did not end"
[ -z "$(containers)" ] || fail "a container is left"

step "the note is there after a new start"
start_dev
soon sees ana "calm second-note" || fail "the note is gone after a new start"
stop_dev || fail "npm run dev did not end"
[ -z "$(containers)" ] || fail "a container is left"
step "the starter works"
