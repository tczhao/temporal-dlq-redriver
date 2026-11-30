#!/usr/bin/env bash
# Usage: scripts/notices.sh > THIRD_PARTY_NOTICES
set -euo pipefail
shopt -s nullglob nocaseglob
cd "$(dirname "$0")/.."

go list -deps -f '{{with .Module}}{{if not .Main}}{{.Path}} {{.Version}} {{.Dir}}{{end}}{{end}}' ./cmd/temporal-dlq-redriver |
	sort -u |
	while read -r path version dir; do
		[ -n "$path" ] || continue
		licences=("$dir"/LICEN[CS]E* "$dir"/COPYING*)
		if [ ${#licences[@]} -eq 0 ]; then
			echo "no licence file for $path $version" >&2
			exit 1
		fi
		printf '%s %s\n\n' "$path" "$version"
		# Apache-2.0 section 4(d) asks for the NOTICE file too.
		cat "${licences[@]}" "$dir"/NOTICE*
		printf '\n\n'
	done
