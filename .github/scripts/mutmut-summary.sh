#!/usr/bin/env bash
# Writes a mutmut result summary for one service to $GITHUB_STEP_SUMMARY.
# Usage: mutmut-summary.sh <service> [module-glob ...]
set -euo pipefail
service=$1
shift
cd "$service"
mutmut_cmd=(uv run -q --with mutmut --with pytest --with pytest-asyncio --with-requirements requirements.txt mutmut)
"${mutmut_cmd[@]}" results --all true | sed "s/^ *//" > mutmut-results.txt
if [ "$#" -gt 0 ]; then
  pattern=$(printf '%s\n' "$@" | sed 's/\./\\./g; s/\*$//; s/^/^/' | paste -sd'|' -)
  grep -E "$pattern" mutmut-results.txt > filtered.txt || true
  mv filtered.txt mutmut-results.txt
fi
total=$(grep -c . mutmut-results.txt || true)
count() { grep -c ": $1\$" mutmut-results.txt || true; }
killed=$(count killed)
survived=$(count survived)
no_tests=$(count "no tests")
timeout=$(count timeout)
share() { awk -v k="$1" -v t="$2" 'BEGIN { if (t > 0) printf "%.1f %%", 100 * k / t; else print "-" }'; }
{
  echo "### Mutation testing: $service"
  echo
  echo "| mutants | killed | survived | no tests | timeout | killed of all | killed of tested |"
  echo "|---|---|---|---|---|---|---|"
  echo "| $total | $killed | $survived | $no_tests | $timeout | $(share "$killed" "$total") | $(share "$killed" "$((total - no_tests))") |"
  echo
  echo "Survivors per function:"
  echo
  echo '```'
  grep -E ": (survived|no tests)\$" mutmut-results.txt | sed 's/__mutmut_[0-9]*:/:/' | sort | uniq -c | sort -rn | head -40 || true
  echo '```'
} >> "${GITHUB_STEP_SUMMARY:-/dev/stdout}"
