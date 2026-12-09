# TV2 — Evidence
Copy actual logs from original TV2 machine using `prepare_git.sh`; do not create fake logs. Hourly deep audit was stopped after a sample, so `hourly_content_audit.log` may include a partial next file; only completed checkpoint entries count. Never commit passwords, private keys, database dump, full data, WSL VHDX, or local runtime state. Verify before commit.
