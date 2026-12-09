use regex::Regex;
use std::cmp::Ordering;
use std::sync::OnceLock;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FlexVersion {
    pub raw: String,
    pub major: u64,
    pub minor: u64,
    pub patch: u64,
    pub extra: Vec<u64>,
    pub flavor: Option<String>,
    pub prerelease: Option<String>,
}

impl Ord for FlexVersion {
    fn cmp(&self, other: &Self) -> Ordering {
        (self.major, self.minor, self.patch, &self.extra)
            .cmp(&(other.major, other.minor, other.patch, &other.extra))
            .then_with(|| match (&self.prerelease, &other.prerelease) {
                (None, Some(_)) => Ordering::Greater,
                (Some(_), None) => Ordering::Less,
                (a, b) => a.cmp(b),
            })
    }
}

impl PartialOrd for FlexVersion {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

fn is_prerelease_suffix(suffix: &str) -> bool {
    let lower = suffix.to_ascii_lowercase();
    let tokens: Vec<&str> = lower
        .split(|c: char| !c.is_ascii_alphanumeric())
        .filter(|s| !s.is_empty())
        .collect();
    tokens.iter().any(|tok| {
        matches!(
            *tok,
            "alpha"
                | "beta"
                | "rc"
                | "dev"
                | "pre"
                | "preview"
                | "snapshot"
                | "nightly"
                | "canary"
                | "edge"
                | "unstable"
        ) || tok.starts_with("alpha")
            || tok.starts_with("beta")
            || tok.starts_with("rc")
            || tok.starts_with("pre")
    })
}

fn strip_v_prefix(s: &str) -> &str {
    if let Some(rest) = s.strip_prefix('v').or_else(|| s.strip_prefix('V')) {
        if rest.chars().next().is_some_and(|c| c.is_ascii_digit()) {
            return rest;
        }
    }
    s
}

impl FlexVersion {
    pub fn parse(input: &str) -> Option<Self> {
        let trimmed = input.trim();
        if trimmed.is_empty() {
            return None;
        }
        let no_v = strip_v_prefix(trimmed);
        let without_build = no_v.split('+').next().unwrap_or(no_v);
        let (core_part, suffix_opt) = match without_build.split_once('-') {
            Some((core, suf)) if !suf.is_empty() => (core, Some(suf)),
            Some((_, _)) => return None,
            None => (without_build, None),
        };

        let parts: Vec<&str> = core_part.split('.').collect();
        if parts.is_empty()
            || parts
                .iter()
                .any(|p| p.is_empty() || !p.chars().all(|c| c.is_ascii_digit()))
        {
            return None;
        }
        let nums: Vec<u64> = parts
            .into_iter()
            .map(|p| p.parse::<u64>().ok())
            .collect::<Option<Vec<_>>>()?;

        let major = nums[0];
        let minor = nums.get(1).copied().unwrap_or(0);
        let patch = nums.get(2).copied().unwrap_or(0);
        let extra = if nums.len() > 3 {
            nums[3..].to_vec()
        } else {
            Vec::new()
        };

        let (flavor, prerelease) = match suffix_opt {
            Some(suf) if is_prerelease_suffix(suf) => (None, Some(suf.to_ascii_lowercase())),
            Some(suf) => (Some(suf.to_ascii_lowercase()), None),
            None => (None, None),
        };

        Some(Self {
            raw: trimmed.to_string(),
            major,
            minor,
            patch,
            extra,
            flavor,
            prerelease,
        })
    }

    pub fn is_prerelease(&self) -> bool {
        self.prerelease.is_some()
    }

    pub fn to_semver(&self) -> semver::Version {
        let mut v = semver::Version::new(self.major, self.minor, self.patch);
        if let Some(pre) = &self.prerelease {
            let sanitized: String = pre
                .chars()
                .map(|c| {
                    if c.is_ascii_alphanumeric() || c == '-' || c == '.' {
                        c
                    } else {
                        '-'
                    }
                })
                .collect();
            if let Ok(parsed_pre) = semver::Prerelease::new(&sanitized) {
                v.pre = parsed_pre;
            } else {
                v.pre = semver::Prerelease::new("pre").expect("valid prerelease");
            }
        }
        v
    }
}

#[derive(Clone, Debug)]
pub enum ConstraintKind {
    Exact(FlexVersion),
    Range { branches: Vec<semver::VersionReq> },
    NonSemver(String),
}

#[derive(Clone, Debug)]
pub struct Constraint {
    pub raw: String,
    pub flavor: Option<String>,
    pub kind: ConstraintKind,
}

fn has_range_syntax(s: &str) -> bool {
    s.contains('*')
        || s.contains('x')
        || s.contains('X')
        || s.contains('^')
        || s.contains('~')
        || s.contains('>')
        || s.contains('<')
        || s.contains("||")
        || s.contains(',')
        || s.starts_with('=')
}

fn split_constraint_flavor(input: &str) -> (&str, Option<String>) {
    // Extract trailing -flavor only on single-clause constraints (no spaces/||/,).
    if input.contains(' ') || input.contains("||") || input.contains(',') {
        return (input, None);
    }
    if let Some((head, suf)) = input.rsplit_once('-') {
        if !suf.is_empty()
            && !is_prerelease_suffix(suf)
            && suf
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '.')
        {
            return (head, Some(suf.to_ascii_lowercase()));
        }
    }
    (input, None)
}

fn normalize_branch_to_version_req(branch: &str) -> Result<semver::VersionReq, semver::Error> {
    static V_TOKEN_RE: OnceLock<Regex> = OnceLock::new();
    static OP_SPACE_RE: OnceLock<Regex> = OnceLock::new();
    let v_re = V_TOKEN_RE.get_or_init(|| Regex::new(r"(^|[,\s=<>^~])(?:v|V)(\d)").unwrap());
    let op_re = OP_SPACE_RE.get_or_init(|| Regex::new(r"([<>]=?|=|\^|~)\s+").unwrap());

    let compact_ops = op_re.replace_all(branch.trim(), "$1");
    let no_v = v_re.replace_all(&compact_ops, "$1$2");
    let normalized = no_v
        .replace("~>", "~")
        .split(',')
        .flat_map(|part| part.split_whitespace())
        .collect::<Vec<_>>()
        .join(", ");
    semver::VersionReq::parse(&normalized)
}

impl Constraint {
    pub fn parse(input: &str) -> Self {
        let trimmed = input.trim();
        if trimmed.is_empty() {
            return Self {
                raw: String::new(),
                flavor: None,
                kind: ConstraintKind::NonSemver(String::new()),
            };
        }

        if !has_range_syntax(trimmed) {
            if let Some(exact) = FlexVersion::parse(trimmed) {
                return Self {
                    raw: trimmed.to_string(),
                    flavor: exact.flavor.clone(),
                    kind: ConstraintKind::Exact(exact),
                };
            }
            return Self {
                raw: trimmed.to_string(),
                flavor: None,
                kind: ConstraintKind::NonSemver(trimmed.to_string()),
            };
        }

        let (expr_part, flavor) = split_constraint_flavor(trimmed);
        let branches_res: Result<Vec<semver::VersionReq>, _> = expr_part
            .split("||")
            .map(normalize_branch_to_version_req)
            .collect();

        match branches_res {
            Ok(branches) if !branches.is_empty() => Self {
                raw: trimmed.to_string(),
                flavor,
                kind: ConstraintKind::Range { branches },
            },
            _ => Self {
                raw: trimmed.to_string(),
                flavor: None,
                kind: ConstraintKind::NonSemver(trimmed.to_string()),
            },
        }
    }

    pub fn is_exact(&self) -> bool {
        matches!(self.kind, ConstraintKind::Exact(_))
    }

    pub fn is_range(&self) -> bool {
        matches!(self.kind, ConstraintKind::Range { .. })
    }

    pub fn is_non_semver(&self) -> bool {
        matches!(self.kind, ConstraintKind::NonSemver(_))
    }

    pub fn matches(&self, version: &FlexVersion) -> bool {
        if self.flavor != version.flavor {
            return false;
        }
        match &self.kind {
            ConstraintKind::Exact(exact) => {
                version.major == exact.major
                    && version.minor == exact.minor
                    && version.patch == exact.patch
                    && version.extra == exact.extra
                    && version.prerelease == exact.prerelease
            }
            ConstraintKind::Range { branches } => {
                let sv = version.to_semver();
                branches.iter().any(|req| req.matches(&sv))
            }
            ConstraintKind::NonSemver(_) => false,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_v_prefix_1_2_3_parts_and_flavors() {
        let v1 = FlexVersion::parse("v1.2.3").unwrap();
        assert_eq!((v1.major, v1.minor, v1.patch), (1, 2, 3));
        assert_eq!(v1.flavor, None);
        assert!(!v1.is_prerelease());

        let v2 = FlexVersion::parse("2025.2").unwrap();
        assert_eq!((v2.major, v2.minor, v2.patch), (2025, 2, 0));

        let v3 = FlexVersion::parse("10").unwrap();
        assert_eq!((v3.major, v3.minor, v3.patch), (10, 0, 0));

        let alpine = FlexVersion::parse("1.24.0-alpine").unwrap();
        assert_eq!(alpine.flavor.as_deref(), Some("alpine"));
        assert!(!alpine.is_prerelease());

        let ls = FlexVersion::parse("4.0.11-ls123").unwrap();
        assert_eq!(ls.flavor.as_deref(), Some("ls123"));
        assert!(!ls.is_prerelease());

        let rc = FlexVersion::parse("2.0.0-rc.1").unwrap();
        assert!(rc.is_prerelease());
        assert!(FlexVersion::parse("2.0.0").unwrap() > rc);
    }

    #[test]
    fn classifies_and_matches_helm_and_image_constraints() {
        let exact = Constraint::parse("1.21.1");
        assert!(exact.is_exact());
        assert!(exact.matches(&FlexVersion::parse("v1.21.1").unwrap()));
        assert!(!exact.matches(&FlexVersion::parse("1.21.2").unwrap()));

        let caret_two_part = Constraint::parse("^2025.2");
        assert!(caret_two_part.is_range());
        assert!(caret_two_part.matches(&FlexVersion::parse("2025.10.1").unwrap()));
        assert!(!caret_two_part.matches(&FlexVersion::parse("2026.2.0").unwrap()));

        let caret_one_part = Constraint::parse("^10");
        assert!(caret_one_part.is_range());
        assert!(caret_one_part.matches(&FlexVersion::parse("10.5.0").unwrap()));
        assert!(!caret_one_part.matches(&FlexVersion::parse("11.0.0").unwrap()));

        let wildcard_star = Constraint::parse("42.3.*");
        assert!(wildcard_star.is_range());
        assert!(wildcard_star.matches(&FlexVersion::parse("42.3.9").unwrap()));
        assert!(!wildcard_star.matches(&FlexVersion::parse("42.4.0").unwrap()));

        let v_wildcard = Constraint::parse("v1.x.x");
        assert!(v_wildcard.is_range());
        assert!(v_wildcard.matches(&FlexVersion::parse("v1.9.4").unwrap()));
        assert!(!v_wildcard.matches(&FlexVersion::parse("v2.0.0").unwrap()));

        let two_x = Constraint::parse("2.x");
        assert!(two_x.is_range());
        assert!(two_x.matches(&FlexVersion::parse("2.8.1").unwrap()));
        assert!(!two_x.matches(&FlexVersion::parse("3.0.0").unwrap()));

        let tilde = Constraint::parse("~1.2");
        assert!(tilde.is_range());
        assert!(tilde.matches(&FlexVersion::parse("1.2.9").unwrap()));
        assert!(!tilde.matches(&FlexVersion::parse("1.3.0").unwrap()));

        let space_range = Constraint::parse(">=1.0.0 <2.0.0");
        assert!(space_range.is_range());
        assert!(space_range.matches(&FlexVersion::parse("1.5.0").unwrap()));
        assert!(!space_range.matches(&FlexVersion::parse("2.0.0").unwrap()));

        let flavor_range = Constraint::parse("1.x-alpine");
        assert!(flavor_range.is_range());
        assert!(flavor_range.matches(&FlexVersion::parse("1.2.3-alpine").unwrap()));
        assert!(!flavor_range.matches(&FlexVersion::parse("1.2.3").unwrap()));

        let non_semver = Constraint::parse("master");
        assert!(non_semver.is_non_semver());
        assert!(!non_semver.matches(&FlexVersion::parse("1.0.0").unwrap()));
    }
}
