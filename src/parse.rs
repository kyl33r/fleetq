//! Turning a check's output into failures an agent can act on, and shaping results.
//!
//! Each failure has a stable `key` that survives line-number shifts (tsc: code + file +
//! message; tests: file + test name), so a failure can be matched against the same check
//! on the base commit and tagged `new` or `also_on_base`.

use regex::Regex;
use serde::{Deserialize, Serialize};
use std::sync::LazyLock;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Failure {
    pub key: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub file: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub line: Option<u32>,
    /// Up to 10 lines of the failure's output.
    pub first_lines: String,
    /// `new` or `also_on_base` once a baseline exists.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub on_base: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct Parsed {
    pub failures: Vec<Failure>,
    /// Test files with failures, for a targeted re-run.
    pub failing_files: Vec<String>,
}

const MAX_FAILURES: usize = 50;

fn excerpt(lines: &[&str]) -> String {
    lines
        .iter()
        .take(10)
        .copied()
        .collect::<Vec<_>>()
        .join("\n")
}

static TSC: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"^(?P<file>[^\s(:][^(:]*?)(?:\((?P<l1>\d+),\d+\)|:(?P<l2>\d+):\d+)(?::| -) error (?P<code>TS\d+): (?P<msg>.*)$").unwrap()
});
static BUN_FILE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^(?P<file>\S+\.(?:test|spec)\.[cm]?[jt]sx?):$").unwrap());
static BUN_FAIL: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^\(fail\) (?P<name>.*?)(?: \[[\d.]+m?s\])?$").unwrap());
static CARGO_FAIL: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^test (?P<name>\S+) \.\.\. FAILED$").unwrap());

fn strip_ansi(s: &str) -> String {
    static ANSI: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"\x1b\[[0-9;]*[A-Za-z]").unwrap());
    ANSI.replace_all(s, "").into_owned()
}

pub fn parse(parser: crate::checks::Parser, output: &str, exit_ok: bool) -> Parsed {
    use crate::checks::Parser;
    let clean = strip_ansi(output);
    let lines: Vec<&str> = clean.lines().collect();
    let mut p = match parser {
        Parser::Tsc => tsc(&lines),
        Parser::Bun => bun(&lines),
        Parser::Cargo => cargo(&lines),
        Parser::Generic => Parsed::default(),
    };
    if p.failures.is_empty() && !exit_ok {
        // Nothing recognisable: report the tail of the output as one failure.
        let tail: Vec<&str> = lines.iter().rev().take(10).rev().copied().collect();
        p.failures.push(Failure {
            key: "nonzero exit".into(),
            file: None,
            line: None,
            first_lines: excerpt(&tail),
            on_base: None,
        });
    }
    p.failures.truncate(MAX_FAILURES);
    p
}

fn tsc(lines: &[&str]) -> Parsed {
    let mut p = Parsed::default();
    for (i, line) in lines.iter().enumerate() {
        let Some(c) = TSC.captures(line) else {
            continue;
        };
        let file = c["file"].trim().to_string();
        let line_no = c
            .name("l1")
            .or(c.name("l2"))
            .and_then(|m| m.as_str().parse().ok());
        let end = lines[i + 1..]
            .iter()
            .position(|l| l.trim().is_empty() || TSC.is_match(l))
            .map_or(lines.len(), |n| i + 1 + n);
        p.failures.push(Failure {
            key: format!("{} {}: {}", &c["code"], file, &c["msg"]),
            file: Some(file),
            line: line_no,
            first_lines: excerpt(&lines[i..end]),
            on_base: None,
        });
    }
    p
}

fn bun(lines: &[&str]) -> Parsed {
    let mut p = Parsed::default();
    let mut file: Option<String> = None;
    let mut block_start = 0;
    for (i, line) in lines.iter().enumerate() {
        if let Some(c) = BUN_FILE.captures(line) {
            file = Some(c["file"].to_string());
            block_start = i + 1;
        } else if let Some(c) = BUN_FAIL.captures(line) {
            let name = c["name"].to_string();
            let from = block_start.max(i.saturating_sub(9));
            p.failures.push(Failure {
                key: format!("{} > {name}", file.as_deref().unwrap_or("?")),
                file: file.clone(),
                line: None,
                first_lines: excerpt(&lines[from..=i]),
                on_base: None,
            });
            if let Some(f) = &file {
                if !p.failing_files.contains(f) {
                    p.failing_files.push(f.clone());
                }
            }
            block_start = i + 1;
        } else if line.starts_with("(pass)") || line.starts_with("(skip)") {
            block_start = i + 1;
        }
    }
    p
}

fn cargo(lines: &[&str]) -> Parsed {
    let mut p = Parsed::default();
    for line in lines {
        let Some(c) = CARGO_FAIL.captures(line) else {
            continue;
        };
        let name = c["name"].to_string();
        let header = format!("---- {name} stdout ----");
        let detail: Vec<&str> = lines
            .iter()
            .skip_while(|l| **l != header)
            .skip(1)
            .take_while(|l| !l.starts_with("---- ") && !l.trim().is_empty())
            .copied()
            .collect();
        p.failures.push(Failure {
            key: name.clone(),
            file: None,
            line: None,
            first_lines: if detail.is_empty() {
                line.to_string()
            } else {
                excerpt(&detail)
            },
            on_base: None,
        });
    }
    p
}

/// Tag each failure against the base commit's failures.
pub fn tag_against_base(failures: &mut [Failure], base: &[Failure]) -> (usize, usize) {
    let (mut new, mut old) = (0, 0);
    for f in failures {
        if base.iter().any(|b| b.key == f.key) {
            f.on_base = Some("also_on_base".into());
            old += 1;
        } else {
            f.on_base = Some("new".into());
            new += 1;
        }
    }
    (new, old)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::checks::Parser as P;

    #[test]
    fn tsc_both_formats_and_line_free_keys() {
        let out = "src/x.ts(41,7): error TS2345: Argument of type 'string' is not assignable.\n  more detail\n\nsrc/y.ts:3:1 - error TS2300: Duplicate identifier 'a'.\n";
        let p = parse(P::Tsc, out, false);
        assert_eq!(p.failures.len(), 2);
        assert_eq!(
            p.failures[0].key,
            "TS2345 src/x.ts: Argument of type 'string' is not assignable."
        );
        assert_eq!(
            (p.failures[0].line, p.failures[1].line),
            (Some(41), Some(3))
        );
        assert!(p.failures[0].first_lines.contains("more detail"));
        let shifted = parse(
            P::Tsc,
            "src/x.ts(99,1): error TS2345: Argument of type 'string' is not assignable.",
            false,
        );
        assert_eq!(shifted.failures[0].key, p.failures[0].key);
    }

    #[test]
    fn bun_failures_carry_their_file_and_error_block() {
        let out = "src/a.test.ts:\n(pass) ok one [1.00ms]\nerror: expect(received).toBe(expected)\nExpected: 2\nReceived: 1\n(fail) math > adds [0.50ms]\nsrc/b.test.ts:\n(pass) fine\n";
        let p = parse(P::Bun, out, false);
        assert_eq!(p.failures.len(), 1);
        assert_eq!(p.failures[0].key, "src/a.test.ts > math > adds");
        assert!(p.failures[0].first_lines.starts_with("error: expect"));
        assert_eq!(p.failing_files, ["src/a.test.ts"]);
    }

    #[test]
    fn cargo_and_generic_fallback() {
        let out =
            "test a::b ... FAILED\n\nfailures:\n\n---- a::b stdout ----\nassertion failed: x\n\n";
        let p = parse(P::Cargo, out, false);
        assert_eq!(p.failures[0].key, "a::b");
        assert_eq!(p.failures[0].first_lines, "assertion failed: x");
        let g = parse(P::Generic, "lots\nof\noutput\nboom", false);
        assert_eq!(g.failures[0].key, "nonzero exit");
        assert!(g.failures[0].first_lines.ends_with("boom"));
        assert!(parse(P::Generic, "fine", true).failures.is_empty());
    }

    #[test]
    fn baseline_tagging() {
        let mut mine = parse(
            P::Tsc,
            "a.ts(1,1): error TS1: x\nb.ts(1,1): error TS2: y",
            false,
        )
        .failures;
        let base = parse(P::Tsc, "b.ts(9,9): error TS2: y", false).failures;
        assert_eq!(tag_against_base(&mut mine, &base), (1, 1));
        assert_eq!(mine[0].on_base.as_deref(), Some("new"));
        assert_eq!(mine[1].on_base.as_deref(), Some("also_on_base"));
    }
}
