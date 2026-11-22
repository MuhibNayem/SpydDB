# Agent rules

## Language (mandatory)
- Reply in **English** by default, or **Bangla** when the user writes in Bangla
  or asks for it. Never use Chinese or any other language unprompted.
- This applies to replies, plans, commit messages, code comments, and docs.
- Never switch language on your own initiative; if a reply drifted, switch back
  to English immediately and continue.

## Rust disk hygiene (mandatory)
- `incremental = false` is set in `.cargo/config.toml`; do not override it.
- Validate with `cargo check --all-targets` or `cargo clippy`. Run
  `cargo build` or `cargo test` only when the task requires it.
- Never pass `--target-dir` and never create per-experiment target or profile
  directories. Use the single default `target/`.
- Never build `--release` unless explicitly requested.
- If free disk is below 20G, stop and ask before building.
- After a build, check `du -sh target`. If it exceeds 5G, run `cargo clean`
  before continuing.
- Clean `target/` before finishing a session. Never commit it.
- Leave no background `cargo` or `rustc` processes running.
