use regex::Regex;
use std::cmp::Ordering;
use std::sync::OnceLock;

#[derive(Clone, Debug)]
pub struct FlexVersion {
    pub raw: String,
    pub major: u64,
    pub minor: u64,
    pub patch: u64,
    pub extra: Vec<u64>,
    pub flavor: Option<String>,
    pub prerelease: Option<String>,
}

fn cmp_prerelease_ident(a: &str, b: &str) -> Ordering {
    match (a.parse::<u64>(), b.parse::<u64>()) {
        (Ok(na), Ok(nb)) => na.cmp(&nb).then_with(|| a.cmp(b)),
        (Ok(_), Err(_)) => Ordering::Less,
        (Err(_), Ok(_)) => Ordering::Greater,
        (Err(_), Err(_)) => a.cmp(b),
    }
}

fn cmp_prerelease(a: &str, b: &str) -> Ordering {
    let mut a_parts = a.split('.');
    let mut b_parts = b.split('.');
    loop {
        match (a_parts.next(), b_parts.next()) {
            (Some(ap), Some(bp)) => {
                let ord = cmp_prerelease_ident(ap, bp);
                if ord != Ordering::Equal {
                    return ord;
                }
            }
            (None, Some(_)) => return Ordering::Less,
            (Some(_), None) => return Ordering::Greater,
            (None, None) => return Ordering::Equal,
        }
    }
}

impl Ord for FlexVersion {
    fn cmp(&self, other: &Self) -> Ordering {
        (self.major, self.minor, self.patch, &self.extra)
            .cmp(&(other.major, other.minor, other.patch, &other.extra))
            .then_with(|| match (&self.prerelease, &other.prerelease) {
                (None, Some(_)) => Ordering::Greater,
                (Some(_), None) => Ordering::Less,
                (None, None) => Ordering::Equal,
                (Some(a), Some(b)) => cmp_prerelease(a, b),
            })
            .then_with(|| self.flavor.cmp(&other.flavor))
    }
}

impl PartialOrd for FlexVersion {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl PartialEq for FlexVersion {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl Eq for FlexVersion {}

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
        if trimmed.chars().any(|c| {
            c.is_whitespace() || matches!(c, ',' | '|' | '<' | '>' | '^' | '~' | '*' | '=')
        }) {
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

    pub fn numeric_segments(&self) -> usize {
        let no_v = strip_v_prefix(self.raw.trim());
        let without_build = no_v.split('+').next().unwrap_or(no_v);
        let core = without_build.split('-').next().unwrap_or(without_build);
        core.split('.').count()
    }

    pub fn cmp_candidate(&self, other: &Self) -> Ordering {
        self.cmp(other)
            .then_with(|| self.numeric_segments().cmp(&other.numeric_segments()))
            .then_with(|| self.raw.len().cmp(&other.raw.len()))
            .then_with(|| self.raw.cmp(&other.raw))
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

fn is_wildcard_any(s: &str) -> bool {
    let body = s
        .strip_prefix('v')
        .or_else(|| s.strip_prefix('V'))
        .unwrap_or(s);
    if body.is_empty() {
        return false;
    }
    body.split('.').all(|part| matches!(part, "*" | "x" | "X"))
}

fn split_constraint_flavor(token: &str) -> (&str, Option<String>) {
    if let Some((head, suf)) = token.split_once('-') {
        let valid_head = head
            .chars()
            .last()
            .is_some_and(|c| c.is_ascii_alphanumeric() || c == '*');
        if valid_head
            && !suf.is_empty()
            && !is_prerelease_suffix(suf)
            && suf
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '.' || c == '-')
        {
            return (head, Some(suf.to_ascii_lowercase()));
        }
    }
    (token, None)
}

fn parse_branch_with_flavor(
    branch: &str,
    is_or_branch: bool,
) -> Result<(semver::VersionReq, Option<String>), ()> {
    static V_TOKEN_RE: OnceLock<Regex> = OnceLock::new();
    static OP_SPACE_RE: OnceLock<Regex> = OnceLock::new();
    let v_re = V_TOKEN_RE.get_or_init(|| Regex::new(r"(^|[=<>^~])(?:v|V)(\d)").unwrap());
    let op_re = OP_SPACE_RE.get_or_init(|| Regex::new(r"([<>]=?|=|\^|~>?)\s+").unwrap());

    let trimmed = branch.trim();
    if trimmed.is_empty() {
        return Err(());
    }

    let compact_ops = op_re.replace_all(trimmed, "$1").replace("~>", "~");
    let mut comma_parts_valid = true;
    let mut tokens = Vec::new();
    for part in compact_ops.split(',') {
        let part_tokens: Vec<&str> = part.split_whitespace().collect();
        if part_tokens.is_empty() {
            comma_parts_valid = false;
            break;
        }
        tokens.extend(part_tokens);
    }
    if !comma_parts_valid || tokens.is_empty() {
        return Err(());
    }

    let mut branch_flavor: Option<Option<String>> = None;
    let mut normalized_tokens = Vec::with_capacity(tokens.len());

    for tok in &tokens {
        let (core, tok_flavor) = split_constraint_flavor(tok);
        match &branch_flavor {
            None => branch_flavor = Some(tok_flavor),
            Some(expected) if *expected != tok_flavor => return Err(()),
            Some(_) => {}
        }
        if is_wildcard_any(core) {
            normalized_tokens.push("*".to_string());
        } else {
            let no_v = v_re.replace_all(core, "$1$2");
            normalized_tokens.push(no_v.into_owned());
        }
    }

    if normalized_tokens.len() == 1 && normalized_tokens[0] == "*" {
        return Ok((semver::VersionReq::STAR, branch_flavor.unwrap_or(None)));
    }

    if is_or_branch && normalized_tokens.len() == 1 {
        let single = &normalized_tokens[0];
        if let Some(exact) = FlexVersion::parse(single) {
            if exact.extra.is_empty() {
                normalized_tokens[0] = format!("={}", exact.to_semver());
            }
        }
    }

    let normalized = normalized_tokens.join(", ");
    let req = semver::VersionReq::parse(&normalized).map_err(|_| ())?;
    Ok((req, branch_flavor.unwrap_or(None)))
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

        if let Some(exact) = FlexVersion::parse(trimmed) {
            return Self {
                raw: trimmed.to_string(),
                flavor: exact.flavor.clone(),
                kind: ConstraintKind::Exact(exact),
            };
        }

        if !has_range_syntax(trimmed) {
            return Self {
                raw: trimmed.to_string(),
                flavor: None,
                kind: ConstraintKind::NonSemver(trimmed.to_string()),
            };
        }

        let raw_branches: Vec<&str> = trimmed.split("||").collect();
        let is_or_branch = raw_branches.len() > 1;
        let mut branches = Vec::with_capacity(raw_branches.len());
        let mut consistent_flavor: Option<Option<String>> = None;

        for raw_branch in raw_branches {
            let Ok((req, branch_flavor)) = parse_branch_with_flavor(raw_branch, is_or_branch)
            else {
                return Self {
                    raw: trimmed.to_string(),
                    flavor: None,
                    kind: ConstraintKind::NonSemver(trimmed.to_string()),
                };
            };
            match &consistent_flavor {
                None => consistent_flavor = Some(branch_flavor),
                Some(expected) if *expected != branch_flavor => {
                    return Self {
                        raw: trimmed.to_string(),
                        flavor: None,
                        kind: ConstraintKind::NonSemver(trimmed.to_string()),
                    };
                }
                Some(_) => {}
            }
            branches.push(req);
        }

        if branches.is_empty() {
            Self {
                raw: trimmed.to_string(),
                flavor: None,
                kind: ConstraintKind::NonSemver(trimmed.to_string()),
            }
        } else {
            Self {
                raw: trimmed.to_string(),
                flavor: consistent_flavor.unwrap_or(None),
                kind: ConstraintKind::Range { branches },
            }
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
            ConstraintKind::Exact(exact) => version == exact,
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

    #[test]
    fn exact_version_with_x_in_flavor_is_not_range() {
        let c = Constraint::parse("1.2.3-linux");
        assert!(c.is_exact());
        assert_eq!(c.flavor.as_deref(), Some("linux"));
        assert!(c.matches(&FlexVersion::parse("1.2.3-linux").unwrap()));
        assert!(!c.matches(&FlexVersion::parse("1.9.0-linux").unwrap()));
        assert!(!c.matches(&FlexVersion::parse("1.2.3").unwrap()));
    }

    #[test]
    fn flex_version_ord_eq_consistency_and_numeric_prerelease() {
        let v_prefixed = FlexVersion::parse("v1.2.3").unwrap();
        let plain = FlexVersion::parse("1.2.3").unwrap();
        assert_eq!(v_prefixed, plain);
        assert_eq!(v_prefixed.cmp(&plain), Ordering::Equal);

        let alpine = FlexVersion::parse("1.2.3-alpine").unwrap();
        let bookworm = FlexVersion::parse("1.2.3-bookworm").unwrap();
        assert_ne!(alpine, bookworm);
        assert_ne!(alpine.cmp(&bookworm), Ordering::Equal);
        assert_ne!(plain, alpine);
        assert_ne!(plain.cmp(&alpine), Ordering::Equal);

        let rc2 = FlexVersion::parse("1.0.0-rc.2").unwrap();
        let rc10 = FlexVersion::parse("1.0.0-rc.10").unwrap();
        let release = FlexVersion::parse("1.0.0").unwrap();
        assert!(rc2 < rc10);
        assert!(rc10 < release);
    }

    #[test]
    fn hyphenated_and_multi_clause_flavored_ranges_match() {
        let bookworm = Constraint::parse("^1.2.3-bookworm-slim");
        assert!(bookworm.is_range());
        assert_eq!(bookworm.flavor.as_deref(), Some("bookworm-slim"));
        assert!(bookworm.matches(&FlexVersion::parse("1.2.4-bookworm-slim").unwrap()));
        assert!(!bookworm.matches(&FlexVersion::parse("2.0.0-bookworm-slim").unwrap()));
        assert!(!bookworm.matches(&FlexVersion::parse("1.2.4-alpine").unwrap()));

        let multi = Constraint::parse(">=1.0.0-alpine <2.0.0-alpine");
        assert!(multi.is_range());
        assert_eq!(multi.flavor.as_deref(), Some("alpine"));
        assert!(multi.matches(&FlexVersion::parse("1.5.0-alpine").unwrap()));
        assert!(!multi.matches(&FlexVersion::parse("2.0.0-alpine").unwrap()));
        assert!(!multi.matches(&FlexVersion::parse("1.5.0").unwrap()));

        let or_flavored = Constraint::parse("1.x-alpine || 2.x-alpine");
        assert!(or_flavored.is_range());
        assert_eq!(or_flavored.flavor.as_deref(), Some("alpine"));
        assert!(or_flavored.matches(&FlexVersion::parse("1.4.0-alpine").unwrap()));
        assert!(or_flavored.matches(&FlexVersion::parse("2.3.1-alpine").unwrap()));
        assert!(!or_flavored.matches(&FlexVersion::parse("3.0.0-alpine").unwrap()));
        assert!(!or_flavored.matches(&FlexVersion::parse("1.4.0").unwrap()));

        let conflicting = Constraint::parse(">=1.0.0-alpine <2.0.0-bookworm");
        assert!(conflicting.is_non_semver());
    }

    #[test]
    fn or_branches_treat_bare_versions_as_exact() {
        let or_exact = Constraint::parse("1.2.3 || 2.0.0");
        assert!(or_exact.is_range());
        assert!(or_exact.matches(&FlexVersion::parse("1.2.3").unwrap()));
        assert!(or_exact.matches(&FlexVersion::parse("2.0.0").unwrap()));
        assert!(!or_exact.matches(&FlexVersion::parse("1.5.0").unwrap()));
    }

    #[test]
    fn parses_wildcard_any_constraints_and_prefers_explicit_candidates() {
        for raw in [
            "*", "x", "X", "x.x", "x.x.x", "vx.x", "vx.x.x", "Vx.x.x", "*.*", "*.*.*",
        ] {
            let c = Constraint::parse(raw);
            assert!(c.is_range(), "{raw} should parse as Range");
            assert!(!c.is_non_semver(), "{raw} should not be NonSemver");
            assert_eq!(c.flavor, None, "{raw} should have no flavor");
            assert!(c.matches(&FlexVersion::parse("1.2.3").unwrap()));
            assert!(c.matches(&FlexVersion::parse("v2026.4.0").unwrap()));
            assert!(!c.matches(&FlexVersion::parse("1.2.3-alpine").unwrap()));
        }

        let flavored = Constraint::parse("x.x-alpine");
        assert!(flavored.is_range());
        assert!(!flavored.is_non_semver());
        assert_eq!(flavored.flavor.as_deref(), Some("alpine"));
        assert!(flavored.matches(&FlexVersion::parse("3.19.1-alpine").unwrap()));
        assert!(!flavored.matches(&FlexVersion::parse("3.19.1").unwrap()));
        assert!(!flavored.matches(&FlexVersion::parse("3.19.1-bookworm").unwrap()));

        let short = FlexVersion::parse("4.5").unwrap();
        let explicit = FlexVersion::parse("4.5.0").unwrap();
        assert_eq!(short.cmp(&explicit), Ordering::Equal);
        assert_eq!(explicit.cmp_candidate(&short), Ordering::Greater);
        assert_eq!(short.cmp_candidate(&explicit), Ordering::Less);
    }
}
