#!/bin/sh
# Run once after `git init`, from the repo root: sh scripts/install-hooks.sh
set -e
cp scripts/pre-commit .git/hooks/pre-commit
chmod +x .git/hooks/pre-commit
echo "Installed pre-commit hook: commits from Claude Code sessions are blocked."
