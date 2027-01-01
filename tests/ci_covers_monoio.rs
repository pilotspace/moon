//! CI must execute the runtime Moon actually ships.
//!
//! Moon's default feature set is `runtime-monoio`, and that is what ships on
//! Linux. Yet every CI job that EXECUTED tests did so under
//! `--no-default-features --features runtime-tokio,…` — 26 monoio integration
//! test files and 30 monoio-gated `src/` files were unreachable by CI. That is
//! how the v0.8.6 inline-GET ACL bypass (#457) shipped green: it was wrong only
//! on the monoio path, and no CI job could see it.
//!
//! These tests guard the FIX, not the bug. They read `.github/workflows/ci.yml`
//! and assert the monoio job exists and has not been quietly weakened — because
//! the failure mode of CI coverage is silent: a job that stops running, or is
//! switched to the wrong feature set, looks identical to a green build.
//!
//! Deliberately a repo-config test, not a runtime test: nothing observable at
//! runtime can tell you which runtime CI exercised.

use std::path::PathBuf;

fn workflow() -> String {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(".github/workflows/ci.yml");
    let raw = std::fs::read_to_string(&path)
        .unwrap_or_else(|e| panic!("cannot read {}: {e}", path.display()));
    // Normalize CRLF. `job_block` and `workflow_env_block` scan for `\n  <key>:\n`
    // and for indentation immediately after a newline; on a Windows checkout
    // (`core.autocrlf=true`) every line ends `\r\n`, so those needles never match
    // and each caller's `.expect()` fires — all 5 tests failed that way on the
    // first main push, invisible to PR CI because Windows is skipped there.
    normalize_newlines(&raw)
}

fn normalize_newlines(s: &str) -> String {
    s.replace("\r\n", "\n")
}

/// The regression guard for the above, runnable on ANY platform — Windows is
/// skipped on every PR, so a CRLF bug here is otherwise invisible until main.
#[test]
fn the_parsers_survive_a_windows_crlf_checkout() {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(".github/workflows/ci.yml");
    let raw = std::fs::read_to_string(&path).expect("read ci.yml");
    // Normalize FIRST. On a Windows checkout the bytes on disk are already CRLF,
    // so converting the raw text would produce `\r\r\n` — a fixture that no
    // amount of correct normalizing can rescue, which is how this very test
    // failed on its own first Windows run. Assuming the file is LF is exactly
    // the bug under test.
    let lf = normalize_newlines(&raw);
    let crlf = lf.replace('\n', "\r\n");
    assert!(
        crlf.contains("\r\n") && !crlf.contains("\r\r"),
        "synthetic CRLF fixture is malformed — the test would prove nothing"
    );

    let yaml = normalize_newlines(&crlf);
    assert!(
        job_block(&yaml, "check-monoio").is_some(),
        "job_block cannot find `check-monoio` in a CRLF checkout. Its needle is \
         \"\\n  <name>:\\n\", which a \\r\\n line ending breaks — read the workflow \
         through `workflow()`, never `read_to_string` directly."
    );
    assert!(
        workflow_env_block(&yaml).contains("CARGO_TERM_COLOR"),
        "workflow_env_block returned nothing usable on a CRLF checkout"
    );
}

/// Return the body of a top-level job block, from `  <name>:` to the next
/// top-level job key at the same two-space indent.
fn job_block(yaml: &str, name: &str) -> Option<String> {
    let needle = format!("\n  {name}:\n");
    let start = yaml.find(&needle)? + 1;
    let rest = &yaml[start + needle.len() - 1..];
    // Next line that begins with exactly two spaces then a non-space: the next job.
    let mut end = rest.len();
    for (idx, _) in rest.match_indices('\n') {
        let line = &rest[idx + 1..];
        let after_indent = line.strip_prefix("  ");
        if let Some(a) = after_indent
            && !a.starts_with(' ')
            && !a.starts_with('#')
            && a.contains(':')
        {
            end = idx + 1;
            break;
        }
    }
    Some(rest[..end].to_string())
}

/// Body of the top-level `env:` mapping — the block every job inherits.
/// Empty string when the workflow declares none.
fn workflow_env_block(yaml: &str) -> String {
    let Some(start) = yaml.find("\nenv:\n") else {
        return String::new();
    };
    let rest = &yaml[start + "\nenv:\n".len()..];
    // Ends at the first line that is not indented and not blank/comment.
    let mut end = rest.len();
    for (idx, _) in rest.match_indices('\n') {
        let line = &rest[idx + 1..];
        let head = line.split('\n').next().unwrap_or("");
        if !head.is_empty() && !head.starts_with(' ') && !head.starts_with('#') {
            end = idx + 1;
            break;
        }
    }
    rest[..end].to_string()
}

#[test]
fn ci_has_a_job_that_tests_the_default_monoio_runtime() {
    let yaml = workflow();
    let job = job_block(&yaml, "check-monoio").expect(
        "ci.yml has no `check-monoio` job. CI would then execute tests ONLY under \
         runtime-tokio, leaving the shipped runtime untested — the gap that let the \
         v0.8.6 inline-GET ACL bypass (#457) ship green.",
    );

    let tests = job
        .lines()
        .filter(|l| l.contains("cargo nextest run") || l.contains("cargo test"))
        .collect::<Vec<_>>();
    assert!(
        !tests.is_empty(),
        "`check-monoio` runs no test command at all; it would be theatre.\n{job}"
    );

    for line in &tests {
        assert!(
            !line.contains("--no-default-features"),
            "`check-monoio` must test the DEFAULT (monoio) feature set. This line opts out \
             of it, which silently makes the job a duplicate of the tokio `check` job:\n  {line}"
        );
        assert!(
            !line.contains("runtime-tokio"),
            "`check-monoio` must not select runtime-tokio:\n  {line}"
        );
    }
}

#[test]
fn the_monoio_job_uses_the_ci_profile_so_known_flakes_retry() {
    // The suite has a load-sensitive flake class (fixed-port listeners, kill-9
    // timing under full-suite parallel load). `.config/nextest.toml`'s `ci`
    // profile carries `retries = 2` for exactly that. A bare `cargo test` has
    // no retries, so it would redden the job intermittently — and an
    // intermittently-red required job gets disabled, which is worse than no
    // job because it still looks like coverage.
    let yaml = workflow();
    let job = job_block(&yaml, "check-monoio").expect("no `check-monoio` job");

    assert!(
        job.contains("cargo nextest run --profile ci"),
        "`check-monoio` must run `cargo nextest run --profile ci`, never a bare \
         `cargo test` — the profile is what supplies retries for the known flake class.\n{job}"
    );
}

#[test]
fn the_monoio_job_cannot_pass_without_running() {
    // Three ways a job can look green while proving nothing.
    let yaml = workflow();
    let job = job_block(&yaml, "check-monoio").expect("no `check-monoio` job");

    assert!(
        !job.contains("continue-on-error"),
        "`check-monoio` must not set continue-on-error — a monoio-only failure has to \
         be able to block a merge, or the job is advisory and will be ignored.\n{job}"
    );
    assert!(
        !job.contains("MOON_NO_URING"),
        "`check-monoio` must NOT set MOON_NO_URING. The tokio jobs set it; this job exists \
         to exercise the io_uring driver that actually ships on Linux.\n{job}"
    );
    // A clean job block is not enough: workflow-level `env:` merges into every
    // job, and a job cannot unset an inherited key (an empty value is still a
    // set variable to `env::var_os`). This assertion is the one the first cut of
    // this job was missing — the job block was clean, the comment said io_uring
    // was the point, and the workflow-level `MOON_NO_URING: "1"` silently forced
    // every `cooperative_yield()` onto the `sleep(ZERO)` timer fallback.
    // `monoio_yield_overhead_is_microscopic` caught it at 1.45ms/yield.
    assert!(
        !workflow_env_block(&yaml).contains("MOON_NO_URING"),
        "workflow-level `env:` must NOT define MOON_NO_URING — it merges into `check-monoio`, \
         which cannot unset it, and force-disables the io_uring driver that job exists to \
         exercise. Set it per-job on the tokio jobs instead."
    );
    // The runner label alone proves nothing: monoio falls back to epoll without
    // a word where io_uring is refused. This used to require `self-hosted`, on
    // the belief that only that machine could run io_uring, and the job then sat
    // queued for three months after the machine died. Require the proof instead.
    assert!(
        proves_uring_before_the_suite(&job),
        "`check-monoio` must run scripts/ci-assert-uring.sh before the suite — it is what \
         shows that moon is on the io_uring driver on this runner, not the epoll fallback.\n{job}"
    );
}

/// Does `job` run the io_uring proof, and run it before the suite? Comment lines
/// are dropped first: a commented-out step still contains its text.
fn proves_uring_before_the_suite(job: &str) -> bool {
    let live: Vec<&str> = job
        .lines()
        .filter(|l| !l.trim_start().starts_with('#'))
        .collect();
    let line_of = |needle: &str| live.iter().position(|l| l.contains(needle));
    matches!(
        (
            line_of("scripts/ci-assert-uring.sh"),
            line_of("cargo nextest run --profile ci"),
        ),
        (Some(proof), Some(suite)) if proof < suite
    )
}

#[test]
fn a_commented_out_uring_proof_does_not_count() {
    let yaml = workflow();
    let job = job_block(&yaml, "check-monoio").expect("no `check-monoio` job");
    let disabled = job.replace(
        "scripts/ci-assert-uring.sh \"",
        "# scripts/ci-assert-uring.sh \"",
    );
    assert_ne!(job, disabled, "the fixture changed nothing");
    assert!(!proves_uring_before_the_suite(&disabled));
}

#[test]
fn the_monoio_job_does_not_share_artifacts_with_the_tokio_job() {
    // `check` and `check-monoio` build INCOMPATIBLE feature sets. If they ever
    // share a machine again, sharing a target dir would make them invalidate each other's cache continuously,
    // and could let one job execute the other's binaries.
    let yaml = workflow();
    let mono = job_block(&yaml, "check-monoio").expect("no `check-monoio` job");
    let tokio = job_block(&yaml, "check").expect("no `check` job");

    let dir_of = |j: &str| -> Option<String> {
        j.lines()
            .find(|l| l.trim_start().starts_with("CARGO_TARGET_DIR:"))
            .map(|l| l.split(':').nth(1).unwrap_or("").trim().to_string())
    };

    let m = dir_of(&mono).expect("`check-monoio` must set its own CARGO_TARGET_DIR");
    let t = dir_of(&tokio);
    if let Some(t) = t {
        assert_ne!(
            m, t,
            "`check-monoio` and `check` must not share CARGO_TARGET_DIR ({m}) — they build \
             incompatible feature sets and may run concurrently on the same runner."
        );
    }
}

#[test]
fn the_tokio_job_is_still_covered() {
    // This task ADDS a runtime to CI; it must not trade one blind spot for
    // another. tokio remains a supported runtime (portability, Windows).
    let yaml = workflow();
    let tokio = job_block(&yaml, "check").expect("no `check` job");
    assert!(
        tokio.contains("runtime-tokio"),
        "the tokio `check` job must keep testing runtime-tokio — adding monoio coverage \
         must not remove tokio coverage.\n{tokio}"
    );
}

/// moon#732 moved `check-monoio` off the pre-merge dispatch matrix: it duplicated
/// what `ci-local` had just run, on the then shared self-hosted VM. That is only safe
/// while `ci-local` really does run the monoio suite — otherwise the shipped
/// runtime silently leaves the merge bar entirely, which is the exact failure
/// this file exists to prevent, just relocated from CI to the local script.
///
/// So the guard follows the coverage instead of the job: whichever gate owns
/// monoio, something must assert it runs.
///
/// Cheap and cross-platform, but it only proves the text is PRESENT — the same
/// match would come from a comment or a `--fast`-only branch. The executable
/// proof is `the_default_merge_bar_actually_reaches_the_monoio_suite` below.
#[test]
fn the_local_merge_bar_mentions_the_monoio_suite() {
    let sh = ci_local_source();
    assert!(
        sh.contains("VM monoio suite"),
        "scripts/ci-local.sh no longer runs a monoio suite. Since moon#732 the \
         hosted dispatch matrix does NOT run one either, so the runtime Moon \
         ships would have no gate at all. Restore it here, or put check-monoio \
         back on workflow_dispatch in .github/workflows/ci.yml."
    );
    assert!(
        sh.contains("$VM_TEST_MONOIO"),
        "ci-local mentions a monoio suite but never invokes $VM_TEST_MONOIO"
    );
}

fn ci_local_path() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("scripts/ci-local.sh")
}

fn ci_local_source() -> String {
    let path = ci_local_path();
    normalize_newlines(
        &std::fs::read_to_string(&path)
            .unwrap_or_else(|e| panic!("cannot read {}: {e}", path.display())),
    )
}

/// The executable half: run the script's REAL control flow and read back which
/// steps the default mode selects.
///
/// A text search cannot distinguish "the default merge bar runs the monoio
/// suite" from "the string `VM monoio suite` appears somewhere in the file" —
/// the step could sit behind a mode conditional no one reaches. `CI_LOCAL_DRY_RUN`
/// executes every conditional and prints the chosen steps without running them,
/// so this asserts selection rather than presence.
///
/// `cfg(unix)`: ci-local is a bash script that shells out to `orb`, and this
/// suite also runs on windows-latest, where a bash that satisfies it is not
/// guaranteed. The gate it protects is a unix-only workflow.
#[cfg(unix)]
#[test]
fn the_default_merge_bar_actually_reaches_the_monoio_suite() {
    use std::process::Command;

    let repo = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let run = |args: &[&str]| -> String {
        let out = Command::new("bash")
            .arg(ci_local_path())
            .args(args)
            .env("CI_LOCAL_DRY_RUN", "1")
            .env("CI_LOCAL_REPO", &repo)
            .output()
            .unwrap_or_else(|e| panic!("cannot run ci-local.sh: {e}"));
        String::from_utf8_lossy(&out.stdout).into_owned()
    };

    let default_mode = run(&[]);
    // Since 2026-08-31 the two VM suites run CONCURRENTLY under one step, so
    // the monoio suite is named inside that step rather than owning its own.
    // Asserted by the step this mode really selects — matching either name
    // would pass whether or not any monoio suite runs at all.
    assert!(
        default_mode.contains("would run: VM suites, concurrent (monoio + tokio)"),
        "the DEFAULT `scripts/ci-local.sh` does not select the monoio suite. \
         Since moon#732 the hosted matrix does not run it either, so nothing \
         would gate the runtime Moon ships before a merge.\nSteps selected:\n{default_mode}"
    );
    // The cut also made client-compat and the macOS suite local-only gates.
    for step in ["VM client-compat", "macOS host tokio suite"] {
        assert!(
            default_mode.contains(&format!("would run: {step}")),
            "the default merge bar no longer selects `{step}`, which moon#732 \
             removed from the pre-merge hosted matrix.\nSteps selected:\n{default_mode}"
        );
    }
    // The sequential fallback is the rollback path if concurrency ever proves
    // flaky, so it has to keep working: an escape hatch that stopped selecting
    // the suites would be discovered during an incident, which is the worst
    // possible time.
    let sequential = {
        let out = Command::new("bash")
            .arg(ci_local_path())
            .env("CI_LOCAL_DRY_RUN", "1")
            .env("CI_LOCAL_REPO", &repo)
            .env("CI_LOCAL_VM_SEQUENTIAL", "1")
            .output()
            .unwrap_or_else(|e| panic!("cannot run ci-local.sh: {e}"));
        String::from_utf8_lossy(&out.stdout).into_owned()
    };
    for step in ["VM monoio suite (shipped runtime)", "VM tokio suite"] {
        assert!(
            sequential.contains(&format!("would run: {step}")),
            "CI_LOCAL_VM_SEQUENTIAL=1 no longer selects `{step}`, so the \
             rollback from concurrent VM suites does not work.\nSteps selected:\n{sequential}"
        );
    }
    // And the escape hatches must stay honest about not being the merge bar:
    // a --quick that quietly grew test coverage would make its own warning lie.
    let quick = run(&["--quick"]);
    assert!(
        !quick.contains("would run: VM suites, concurrent"),
        "--quick now selects the VM suites, but still prints \"LINT ONLY\""
    );
}

/// moon#904: the single-process lib stage must actually be SELECTED, in every
/// mode that runs tests.
///
/// Every test gate in this repo runs `cargo nextest`, which forks a process
/// per test — so a bug that leaks process-global state from one test into
/// another has no second test to reach. moon#856 is exactly that class, and it
/// passes under nextest and fails under `cargo test --lib` on the same commit,
/// host and binary. A stage that stopped being selected would look identical
/// to a green build, which is the same silent-coverage-loss failure mode the
/// rest of this file guards against — so it is asserted the same way, by
/// running the script's REAL control flow rather than grepping its text.
#[cfg(unix)]
#[test]
fn the_merge_bar_selects_the_single_process_lib_stage() {
    use std::process::Command;

    let repo = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let run = |args: &[&str]| -> String {
        let out = Command::new("bash")
            .arg(ci_local_path())
            .args(args)
            .env("CI_LOCAL_DRY_RUN", "1")
            .env("CI_LOCAL_REPO", &repo)
            .output()
            .unwrap_or_else(|e| panic!("cannot run ci-local.sh: {e}"));
        String::from_utf8_lossy(&out.stdout).into_owned()
    };

    let default_mode = run(&[]);
    assert!(
        default_mode.contains("would run: VM lib tests, SINGLE process (moon#904)"),
        "the DEFAULT merge bar no longer runs the lib tests in one process. \
         Both VM suites run under nextest, which forks per test, so nothing \
         would gate process-global state leaks between tests.\n\
         Steps selected:\n{default_mode}"
    );
    let native = run(&["--native"]);
    assert!(
        native.contains("would run: native lib tests, SINGLE process (moon#904)"),
        "--native no longer runs the lib tests in one process.\nSteps selected:\n{native}"
    );
    // The waiver in that stage tolerates one known failure (moon#856). A waiver
    // whose refusal is never exercised is not a gate, so the gate's own
    // self-test must run before anything trusts its verdict — in EVERY mode,
    // --quick included, since it costs under a second.
    for mode in [vec![], vec!["--native"], vec!["--quick"], vec!["--fast"]] {
        let out = run(&mode);
        assert!(
            out.contains("would run: libtest-gate self"),
            "`{mode:?}` no longer self-tests scripts/libtest-singleproc-gate.sh, \
             so its moon#856 waiver could silently stop refusing anything.\n\
             Steps selected:\n{out}"
        );
    }
}
