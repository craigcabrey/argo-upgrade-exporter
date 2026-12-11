use clap::{Parser, ValueEnum};
use std::fmt;
use std::net::SocketAddr;
use std::time::Duration;

const DEFAULT_MQTT_DISCOVERY_PREFIX: &str = "homeassistant";
const DEFAULT_MQTT_BASE_TOPIC: &str = "argo_upgrade_exporter";
const DEFAULT_MQTT_HA_STATUS_TOPIC: &str = "homeassistant/status";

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

fn redacted_opt(opt: &Option<String>) -> Option<&'static str> {
    opt.as_ref().map(|_| "[REDACTED]")
}

fn trim_topic(raw: &str, default: &str) -> String {
    let trimmed = raw.trim().trim_matches('/');
    if trimmed.is_empty() {
        default.to_string()
    } else {
        trimmed.to_string()
    }
}

#[derive(Clone, PartialEq, Eq)]
pub struct MqttConfig {
    pub host: String,
    pub port: u16,
    pub tls: bool,
    pub username: Option<String>,
    pub password: Option<String>,
    pub client_id: String,
    pub discovery_prefix: String,
    pub base_topic: String,
    pub ha_status_topic: String,
}

impl fmt::Debug for MqttConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MqttConfig")
            .field("host", &self.host)
            .field("port", &self.port)
            .field("tls", &self.tls)
            .field("username", &self.username)
            .field("password", &redacted_opt(&self.password))
            .field("client_id", &self.client_id)
            .field("discovery_prefix", &self.discovery_prefix)
            .field("base_topic", &self.base_topic)
            .field("ha_status_topic", &self.ha_status_topic)
            .finish()
    }
}

#[derive(Parser, Clone)]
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
    #[arg(long, env = "MQTT_HOST")]
    pub mqtt_host: Option<String>,
    #[arg(long, env = "MQTT_PORT", default_value_t = 1883)]
    pub mqtt_port: u16,
    #[arg(long, env = "MQTT_TLS", default_value_t = false)]
    pub mqtt_tls: bool,
    #[arg(long, env = "MQTT_USERNAME")]
    pub mqtt_username: Option<String>,
    #[arg(long, env = "MQTT_PASSWORD")]
    pub mqtt_password: Option<String>,
    #[arg(long, env = "MQTT_CLIENT_ID", default_value = "argo-upgrade-exporter")]
    pub mqtt_client_id: String,
    #[arg(
        long,
        env = "MQTT_DISCOVERY_PREFIX",
        default_value = "homeassistant"
    )]
    pub mqtt_discovery_prefix: String,
    #[arg(
        long,
        env = "MQTT_BASE_TOPIC",
        default_value = "argo_upgrade_exporter"
    )]
    pub mqtt_base_topic: String,
    #[arg(
        long,
        env = "MQTT_HA_STATUS_TOPIC",
        default_value = "homeassistant/status"
    )]
    pub mqtt_ha_status_topic: String,
}

impl fmt::Debug for Config {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Config")
            .field("listen_addr", &self.listen_addr)
            .field("interval", &self.interval)
            .field("argo_namespace", &self.argo_namespace)
            .field("include_scaled_zero", &self.include_scaled_zero)
            .field("concurrency", &self.concurrency)
            .field("http_timeout", &self.http_timeout)
            .field("once", &self.once)
            .field("format", &self.format)
            .field("log_level", &self.log_level)
            .field("mqtt_host", &self.mqtt_host)
            .field("mqtt_port", &self.mqtt_port)
            .field("mqtt_tls", &self.mqtt_tls)
            .field("mqtt_username", &self.mqtt_username)
            .field("mqtt_password", &redacted_opt(&self.mqtt_password))
            .field("mqtt_client_id", &self.mqtt_client_id)
            .field("mqtt_discovery_prefix", &self.mqtt_discovery_prefix)
            .field("mqtt_base_topic", &self.mqtt_base_topic)
            .field("mqtt_ha_status_topic", &self.mqtt_ha_status_topic)
            .finish()
    }
}

impl Config {
    pub fn interval_std(&self) -> Duration {
        self.interval.into()
    }

    pub fn http_timeout_std(&self) -> Duration {
        self.http_timeout.into()
    }

    pub fn mqtt_config(&self) -> Option<MqttConfig> {
        let host = self.mqtt_host.as_deref()?.trim();
        if host.is_empty() {
            return None;
        }
        Some(MqttConfig {
            host: host.to_string(),
            port: self.mqtt_port,
            tls: self.mqtt_tls,
            username: self.mqtt_username.clone(),
            password: self.mqtt_password.clone(),
            client_id: self.mqtt_client_id.clone(),
            discovery_prefix: trim_topic(
                &self.mqtt_discovery_prefix,
                DEFAULT_MQTT_DISCOVERY_PREFIX,
            ),
            base_topic: trim_topic(&self.mqtt_base_topic, DEFAULT_MQTT_BASE_TOPIC),
            ha_status_topic: trim_topic(&self.mqtt_ha_status_topic, DEFAULT_MQTT_HA_STATUS_TOPIC),
        })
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
        assert_eq!(cfg.mqtt_host, None);
        assert_eq!(cfg.mqtt_port, 1883);
        assert!(!cfg.mqtt_tls);
        assert_eq!(cfg.mqtt_username, None);
        assert_eq!(cfg.mqtt_password, None);
        assert_eq!(cfg.mqtt_client_id, "argo-upgrade-exporter");
        assert_eq!(cfg.mqtt_discovery_prefix, "homeassistant");
        assert_eq!(cfg.mqtt_base_topic, "argo_upgrade_exporter");
        assert_eq!(cfg.mqtt_ha_status_topic, "homeassistant/status");
        assert_eq!(cfg.mqtt_config(), None);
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

    #[test]
    fn parses_mqtt_flags_and_trims_topics() {
        let cfg = Config::try_parse_from([
            "argo-upgrade-exporter",
            "--mqtt-host",
            "  mqtt.example.local  ",
            "--mqtt-port",
            "8883",
            "--mqtt-tls",
            "--mqtt-username",
            "argo",
            "--mqtt-password",
            "super-secret-password",
            "--mqtt-client-id",
            "custom-client",
            "--mqtt-discovery-prefix",
            "/ha/discovery/",
            "--mqtt-base-topic",
            "//argo/exporter//",
            "--mqtt-ha-status-topic",
            "/ha/status/",
        ])
        .expect("parse mqtt args");

        let mqtt = cfg.mqtt_config().expect("mqtt config should be Some");
        assert_eq!(mqtt.host, "mqtt.example.local");
        assert_eq!(mqtt.port, 8883);
        assert!(mqtt.tls);
        assert_eq!(mqtt.username.as_deref(), Some("argo"));
        assert_eq!(mqtt.password.as_deref(), Some("super-secret-password"));
        assert_eq!(mqtt.client_id, "custom-client");
        assert_eq!(mqtt.discovery_prefix, "ha/discovery");
        assert_eq!(mqtt.base_topic, "argo/exporter");
        assert_eq!(mqtt.ha_status_topic, "ha/status");
    }

    #[test]
    fn empty_or_whitespace_mqtt_host_returns_none_and_empty_topics_fallback() {
        for raw_host in ["", "   ", "\t\n"] {
            let cfg = Config::try_parse_from(["argo-upgrade-exporter", "--mqtt-host", raw_host])
                .expect("parse empty host");
            assert_eq!(cfg.mqtt_config(), None);
        }

        let cfg = Config::try_parse_from([
            "argo-upgrade-exporter",
            "--mqtt-host",
            "broker.local",
            "--mqtt-discovery-prefix",
            "///",
            "--mqtt-base-topic",
            " / ",
            "--mqtt-ha-status-topic",
            "//",
        ])
        .expect("parse fallback topics");
        let mqtt = cfg.mqtt_config().expect("mqtt config should be Some");
        assert_eq!(mqtt.discovery_prefix, "homeassistant");
        assert_eq!(mqtt.base_topic, "argo_upgrade_exporter");
        assert_eq!(mqtt.ha_status_topic, "homeassistant/status");
    }

    #[test]
    fn debug_redacts_mqtt_password() {
        let cfg_with_pw = Config::try_parse_from([
            "argo-upgrade-exporter",
            "--mqtt-host",
            "broker.local",
            "--mqtt-password",
            "top-secret-value",
        ])
        .expect("parse with password");
        let cfg_dbg = format!("{cfg_with_pw:?}");
        assert!(!cfg_dbg.contains("top-secret-value"));
        assert!(cfg_dbg.contains("mqtt_password: Some(\"[REDACTED]\")"));

        let mqtt_dbg = format!("{:?}", cfg_with_pw.mqtt_config().unwrap());
        assert!(!mqtt_dbg.contains("top-secret-value"));
        assert!(mqtt_dbg.contains("password: Some(\"[REDACTED]\")"));

        let cfg_no_pw = Config::try_parse_from(["argo-upgrade-exporter", "--mqtt-host", "broker.local"])
            .expect("parse without password");
        let cfg_no_pw_dbg = format!("{cfg_no_pw:?}");
        assert!(cfg_no_pw_dbg.contains("mqtt_password: None"));
        let mqtt_no_pw_dbg = format!("{:?}", cfg_no_pw.mqtt_config().unwrap());
        assert!(mqtt_no_pw_dbg.contains("password: None"));
    }
}
