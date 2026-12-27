#!/usr/bin/env bash
# Refuses a tag whose number does not say what the release does to stored forms.
#   scripts/check-release.sh 0.2.1
# A tag is three numbers, with nothing before them. A patch adds no migration and changes no line of forms.txt.
# A migration that was in a tag never changes. If the tag does not exist yet, the present commit is checked.
# migrations/released.txt holds the checksum of every released migration, so a repository without its old tags is
# protected too. Before a tag, this adds the new ones to it, and never changes a line:
#   scripts/check-release.sh --record
# Every product holds this same text.
set -euo pipefail

cd "$(git rev-parse --show-toplevel)"

# The contents and the path of every migration of a commit: the .sql files, not what is written beside them. A
# ClickHouse file is compared as it is sent, with the default database names put in for {odin}, {huginn} and {saga}.
migrations() {
  git ls-tree -r "$1" -- migrations | awk -F'\t' '{ split($1, a, " "); if ($2 ~ /\.sql$/) print a[3] "\t" $2 }' |
    while IFS=$'\t' read -r blob path; do
      case "$path" in
        migrations/clickhouse/*)
          blob="$(git cat-file blob "$blob" | sed -e 's/{odin}/odin/g' -e 's/{huginn}/huginn/g' -e 's/{saga}/saga/g' |
            git hash-object --stdin)" ;;
      esac
      printf '%s\t%s\n' "$blob" "$path"
    done | LC_ALL=C sort
}
forms() { git show "$1:forms.txt" 2>/dev/null || true; }
list="migrations/released.txt"
# What the list says of released migrations that is no longer so in a commit.
lost() { LC_ALL=C comm -23 <(LC_ALL=C sort <<<"$1" | sed '/^$/d') <(migrations "$2"); }

if [ "${1:-}" = "--record" ]; then
  known="$(cat "$list" 2>/dev/null || true)"
  changed="$(lost "$known" HEAD)"
  if [ -n "$changed" ]; then
    echo "a released migration has changed or is gone; add a new one instead:" >&2
    cut -f2 <<<"$changed" >&2
    exit 1
  fi
  migrations HEAD > "$list"
  exit 0
fi

number='(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)'
tag="${1:-}"
if ! [[ "$tag" =~ ^$number$ ]]; then
  echo "a tag has the form 1.2.3" >&2
  exit 2
fi
minor="${BASH_REMATCH[1]}.${BASH_REMATCH[2]}"
patch="${BASH_REMATCH[3]}"

new="HEAD"
if git rev-parse -q --verify "refs/tags/$tag" >/dev/null; then new="refs/tags/$tag"; fi

# The release tags below this one, oldest first.
earlier="$( { git tag -l | grep -E "^$number\$" || true; printf '%s\n' "$tag"; } | sort -V | awk -v t="$tag" '$0 == t { done = 1 } !done')"

last="$(tail -n 1 <<<"$earlier")"
if listed="$(git show "$new:$list" 2>/dev/null)"; then
  changed="$(lost "$listed" "$new")"
  if [ -n "$changed" ]; then
    echo "a migration that $list names has changed or is gone; add a new one instead:" >&2
    cut -f2 <<<"$changed" >&2
    exit 1
  fi
  missing="$(LC_ALL=C comm -13 <(LC_ALL=C sort <<<"$listed") <(migrations "$new"))"
  if [ -n "$missing" ]; then
    echo "$list does not name these; run scripts/check-release.sh --record and commit it:" >&2
    cut -f2 <<<"$missing" >&2
    exit 1
  fi
elif [ -z "$last" ]; then
  echo "there is no $list and no earlier tag: no migration was compared" >&2
fi
if [ -n "$last" ]; then
  changed="$(LC_ALL=C comm -23 <(migrations "refs/tags/$last") <(migrations "$new"))"
  if [ -n "$changed" ]; then
    echo "a migration that was released in $last has changed or is gone; add a new one instead:" >&2
    cut -f2 <<<"$changed" >&2
    exit 1
  fi
fi

if [ "$patch" = "0" ]; then exit 0; fi

same="$(awk -v m="$minor." 'index($0, m) == 1 { name = $0 } END { print name }' <<<"$earlier")"
if [ -z "$same" ]; then exit 0; fi

refuse() {
  echo "this release changes a stored form; it must raise the minor number" >&2
  exit 1
}
if [ "$(migrations "refs/tags/$same")" != "$(migrations "$new")" ]; then refuse; fi
# A release from before forms.txt has nothing to compare the lines with.
if ! git cat-file -e "refs/tags/$same:forms.txt" 2>/dev/null; then
  echo "$same has no forms.txt: only the migrations were compared" >&2
  exit 0
fi
if [ "$(forms "refs/tags/$same")" != "$(forms "$new")" ]; then refuse; fi
