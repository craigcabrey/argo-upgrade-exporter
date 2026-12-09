use clap::{Parser, ValueEnum};
use std::net::SocketAddr;
use std::time::Duration;

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
pub enum OutputFormat {
    Table,
    Json,
}

fn parse_positive_usize(raw: &str) -> Result<usize, String> {
    let val: usize = raw
        .parse()
        .map_err(|e| format!("invalid integer '{raw}': {e}"))?;
    if val == 0 {
        return Err("concurrency must be at least 1".to_string());
    }
    Ok(val)
}

#[derive(Parser, Clone, Debug)]
#[command(name = "argo-upgrade-exporter", version, about)]
pub struct Config {
    #[arg(long, env = "LISTEN_ADDR", default_value = "0.0.0.0:9108")]
    pub listen_addr: SocketAddr,
    #[arg(long, env = "CHECK_INTERVAL", default_value = "12h")]
    pub interval: humantime::Duration,
    #[arg(long, env = "ARGO_NAMESPACE", default_value = "argo-cd")]
    pub argo_namespace: String,
    #[arg(long, env = "INCLUDE_SCALED_ZERO", default_value_t = false)]
    pub include_scaled_zero: bool,
    #[arg(long, env = "MAX_CONCURRENCY", default_value_t = 6, value_parser = parse_positive_usize)]
    pub concurrency: usize,
    #[arg(long, env = "HTTP_TIMEOUT", default_value = "20s")]
    pub http_timeout: humantime::Duration,
    #[arg(long, default_value_t = false)]
    pub once: bool,
    #[arg(long, value_enum, default_value_t = OutputFormat::Table)]
    pub format: OutputFormat,
    #[arg(long, env = "RUST_LOG", default_value = "info")]
    pub log_level: String,
}

impl Config {
    pub fn interval_std(&self) -> Duration {
        self.interval.into()
    }

    pub fn http_timeout_std(&self) -> Duration {
        self.http_timeout.into()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_match_specification() {
        let cfg = Config::try_parse_from(["argo-upgrade-exporter"]).expect("parse defaults");
        assert_eq!(
            cfg.listen_addr,
            "0.0.0.0:9108".parse::<SocketAddr>().unwrap()
        );
        assert_eq!(cfg.interval_std(), Duration::from_secs(12 * 3600));
        assert_eq!(cfg.argo_namespace, "argo-cd");
        assert!(!cfg.include_scaled_zero);
        assert_eq!(cfg.concurrency, 6);
        assert_eq!(cfg.http_timeout_std(), Duration::from_secs(20));
        assert!(!cfg.once);
        assert_eq!(cfg.format, OutputFormat::Table);
        assert_eq!(cfg.log_level, "info");
    }

    #[test]
    fn rejects_zero_concurrency() {
        let res = Config::try_parse_from(["argo-upgrade-exporter", "--concurrency", "0"]);
        assert!(res.is_err());
    }

    #[test]
    fn parses_once_json_and_custom_durations() {
        let cfg = Config::try_parse_from([
            "argo-upgrade-exporter",
            "--once",
            "--format",
            "json",
            "--interval",
            "30m",
            "--http-timeout",
            "5s",
            "--include-scaled-zero",
        ])
        .expect("parse custom args");
        assert!(cfg.once);
        assert_eq!(cfg.format, OutputFormat::Json);
        assert_eq!(cfg.interval_std(), Duration::from_secs(1800));
        assert_eq!(cfg.http_timeout_std(), Duration::from_secs(5));
        assert!(cfg.include_scaled_zero);
    }
}
