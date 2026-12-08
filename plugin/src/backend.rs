//! UPower and power-profiles-daemon over the system bus.
//!
//! [`Upower`] reads the supply and every device UPower knows, and says when any of them changed. The
//! profile is power-profiles-daemon's, under either of the two names it has carried; a host without it
//! has no profile, and says so.

use std::collections::HashMap;
use std::sync::Arc;

use async_trait::async_trait;
use futures_util::StreamExt;
use tokio::sync::broadcast;
use zbus::Connection;
use zvariant::{OwnedObjectPath, OwnedValue};

const UPOWER: &str = "org.freedesktop.UPower";
const UPOWER_PATH: &str = "/org/freedesktop/UPower";
const DEVICE: &str = "org.freedesktop.UPower.Device";
/// power-profiles-daemon's bus names, the current one first.
const PROFILES: [(&str, &str); 2] = [
    ("org.freedesktop.UPower.PowerProfiles", "/org/freedesktop/UPower/PowerProfiles"),
    ("net.hadess.PowerProfiles", "/net/hadess/PowerProfiles"),
];

#[derive(Debug)]
pub enum PowerError {
    /// The service is not on the bus.
    Unavailable(String),
    /// The host has no such thing: no profile daemon, no such profile.
    NotFound(String),
    /// polkit said no.
    PermissionDenied,
    Bus(String),
}

impl std::fmt::Display for PowerError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            PowerError::Unavailable(m) => write!(f, "unavailable: {m}"),
            PowerError::NotFound(m) => write!(f, "{m}"),
            PowerError::PermissionDenied => write!(f, "the account may not do it (polkit)"),
            PowerError::Bus(m) => write!(f, "{m}"),
        }
    }
}

impl From<zbus::Error> for PowerError {
    fn from(e: zbus::Error) -> Self {
        let s = e.to_string();
        if s.contains("AccessDenied") || s.contains("NotAuthorized") || s.contains("PermissionDenied") {
            PowerError::PermissionDenied
        } else {
            PowerError::Bus(s)
        }
    }
}

impl From<zbus::fdo::Error> for PowerError {
    fn from(e: zbus::fdo::Error) -> Self {
        PowerError::from(zbus::Error::from(e))
    }
}

/// One device UPower knows: the supply, a battery, a mouse's battery, a UPS.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Device {
    /// UPower's name for it, stable while it is plugged: `battery_BAT0`, `line_power_AC`.
    pub id: String,
    pub kind: &'static str,
    pub vendor: String,
    pub model: String,
    /// It powers the host, rather than being a peripheral's battery.
    pub power_supply: bool,
    pub present: bool,
    /// A supply: plugged in.
    pub online: bool,
    pub percentage: f64,
    pub state: &'static str,
    /// Seconds; zero where UPower does not know.
    pub time_to_empty: i64,
    pub time_to_full: i64,
    /// Watts.
    pub energy_rate: f64,
    pub warning_level: &'static str,
    /// A battery's: what it holds now against what it held new, in percent; zero where UPower does not know.
    pub capacity: f64,
    /// A battery's charge cycles; negative where the battery does not say.
    pub cycles: i32,
    /// Watt-hours: now, when full, and when full while new.
    pub energy: f64,
    pub energy_full: f64,
    pub energy_full_design: f64,
    pub voltage: f64,
    /// Degrees Celsius; zero where the battery does not say.
    pub temperature: f64,
    /// `lithium-ion`, `lithium-polymer`…, `unknown`.
    pub technology: &'static str,
    pub rechargeable: bool,
    /// UPower keeps this device's charge and rate over time.
    pub has_history: bool,
    pub charge_limit: ChargeLimit,
}

/// A battery's charge limit: charging stops at `end` and starts again under `start`, while enabled. UPower
/// takes the thresholds from the system's configuration; the Plugin turns them on and off.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct ChargeLimit {
    pub supported: bool,
    pub enabled: bool,
    pub start: u32,
    pub end: u32,
}

/// One point of a device's history: when, the value (percent, or watts), and the state then.
#[derive(Debug, Clone, PartialEq)]
pub struct Point {
    pub at_ms: u64,
    pub value: f64,
    pub state: &'static str,
}

/// The supply as a whole: UPower's display device, and whether the host runs on battery.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Supply {
    pub on_battery: bool,
    /// The composite battery; `present` is false on a host with none.
    pub battery: Device,
    /// The host's first own battery, whose health, cycles and charge limit the composite one does not carry.
    pub physical: Option<Device>,
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct Profiles {
    pub active: String,
    pub available: Vec<String>,
    /// Why the performance profile is held back, where it is: `lap-detected`, `high-operating-temperature`.
    pub degraded: String,
}

#[async_trait]
pub trait PowerBackend: Send + Sync + 'static {
    async fn supply(&self) -> Result<Supply, PowerError>;
    async fn devices(&self) -> Result<Vec<Device>, PowerError>;
    async fn profiles(&self) -> Result<Profiles, PowerError>;
    async fn set_profile(&self, profile: &str) -> Result<(), PowerError>;
    /// A device's charge (`charge`, percent) or rate (`rate`, watts) over the last `seconds`, in at most
    /// `points` points, oldest first.
    async fn history(&self, _device: &str, _kind: &str, _seconds: u32, _points: u32) -> Result<Vec<Point>, PowerError> {
        Err(PowerError::NotFound("this host keeps no history of its batteries".into()))
    }
    /// Turns a battery's charge limit on or off.
    async fn set_charge_limit(&self, _device: &str, _enabled: bool) -> Result<(), PowerError> {
        Err(PowerError::NotFound("this battery has no charge limit".into()))
    }
    /// Says that something changed, without saying what: the caller reads again.
    fn subscribe(&self) -> broadcast::Receiver<()>;
}

pub fn kind(n: u32) -> &'static str {
    const KINDS: [&str; 30] = [
        "unknown", "line-power", "battery", "ups", "monitor", "mouse", "keyboard", "pda", "phone", "media-player",
        "tablet", "computer", "gaming-input", "pen", "touchpad", "modem", "network", "headset", "speakers",
        "headphones", "video", "other-audio", "remote-control", "printer", "scanner", "camera", "wearable", "toy",
        "bluetooth-generic", "unknown",
    ];
    KINDS.get(n as usize).copied().unwrap_or("unknown")
}

pub fn state(n: u32) -> &'static str {
    match n {
        1 => "charging",
        2 => "discharging",
        3 => "empty",
        4 => "fully-charged",
        5 => "pending-charge",
        6 => "pending-discharge",
        _ => "unknown",
    }
}

pub fn technology(n: u32) -> &'static str {
    match n {
        1 => "lithium-ion",
        2 => "lithium-polymer",
        3 => "lithium-iron-phosphate",
        4 => "lead-acid",
        5 => "nickel-cadmium",
        6 => "nickel-metal-hydride",
        _ => "unknown",
    }
}

pub fn warning(n: u32) -> &'static str {
    match n {
        1 => "none",
        2 => "discharging",
        3 => "low",
        4 => "critical",
        5 => "action",
        _ => "unknown",
    }
}

fn get<T: TryFrom<OwnedValue>>(m: &HashMap<String, OwnedValue>, key: &str) -> Option<T> {
    m.get(key).and_then(|v| v.try_clone().ok()).and_then(|v| T::try_from(v).ok())
}

pub struct Upower {
    conn: Connection,
    changed: broadcast::Sender<()>,
}

impl Upower {
    /// Finds UPower on the system bus, and starts listening for its changes. A UPower the bus starts on
    /// demand — its service not enabled, as on many distributions — is started here: it is not there yet
    /// when nobody has asked for it, and the session's first asker may well be this Plugin.
    pub async fn connect() -> Result<Arc<Upower>, PowerError> {
        let conn = Connection::system().await.map_err(|e| PowerError::Unavailable(format!("the system bus: {e}")))?;
        let dbus = zbus::fdo::DBusProxy::new(&conn).await?;
        let names: Vec<String> = dbus.list_names().await?.into_iter().map(|n| n.to_string()).collect();
        if !names.iter().any(|n| n == UPOWER) {
            let activatable: Vec<String> =
                dbus.list_activatable_names().await?.into_iter().map(|n| n.to_string()).collect();
            if !activatable.iter().any(|n| n == UPOWER) {
                return Err(PowerError::Unavailable("UPower is not on the system bus".into()));
            }
            let name = zbus::names::WellKnownName::try_from(UPOWER).map_err(|e| PowerError::Bus(e.to_string()))?;
            dbus.start_service_by_name(name, 0)
                .await
                .map_err(|e| PowerError::Unavailable(format!("UPower could not be started: {e}")))?;
        }
        let (changed, _) = broadcast::channel(16);
        let me = Arc::new(Upower { conn, changed });
        let (conn, tx) = (me.conn.clone(), me.changed.clone());
        tokio::spawn(async move {
            let _ = listen(conn, tx).await;
        });
        Ok(me)
    }

    async fn device(&self, path: &OwnedObjectPath) -> Result<Device, PowerError> {
        let props = zbus::fdo::PropertiesProxy::builder(&self.conn).destination(UPOWER)?.path(path.as_str())?.build().await?;
        let m = props.get_all(zbus::names::InterfaceName::try_from(DEVICE).map_err(|e| PowerError::Bus(e.to_string()))?).await?;
        let id = path.as_str().rsplit('/').next().unwrap_or_default().to_string();
        Ok(Device {
            id,
            kind: kind(get(&m, "Type").unwrap_or(0)),
            vendor: get(&m, "Vendor").unwrap_or_default(),
            model: get(&m, "Model").unwrap_or_default(),
            power_supply: get(&m, "PowerSupply").unwrap_or(false),
            present: get(&m, "IsPresent").unwrap_or(false),
            online: get(&m, "Online").unwrap_or(false),
            percentage: get(&m, "Percentage").unwrap_or(0.0),
            state: state(get(&m, "State").unwrap_or(0)),
            time_to_empty: get(&m, "TimeToEmpty").unwrap_or(0),
            time_to_full: get(&m, "TimeToFull").unwrap_or(0),
            energy_rate: get(&m, "EnergyRate").unwrap_or(0.0),
            warning_level: warning(get(&m, "WarningLevel").unwrap_or(0)),
            capacity: get(&m, "Capacity").unwrap_or(0.0),
            cycles: get(&m, "ChargeCycles").unwrap_or(-1),
            energy: get(&m, "Energy").unwrap_or(0.0),
            energy_full: get(&m, "EnergyFull").unwrap_or(0.0),
            energy_full_design: get(&m, "EnergyFullDesign").unwrap_or(0.0),
            voltage: get(&m, "Voltage").unwrap_or(0.0),
            temperature: get(&m, "Temperature").unwrap_or(0.0),
            technology: technology(get(&m, "Technology").unwrap_or(0)),
            rechargeable: get(&m, "IsRechargeable").unwrap_or(false),
            has_history: get(&m, "HasHistory").unwrap_or(false),
            charge_limit: ChargeLimit {
                supported: get(&m, "ChargeThresholdSupported").unwrap_or(false),
                enabled: get(&m, "ChargeThresholdEnabled").unwrap_or(false),
                start: get(&m, "ChargeStartThreshold").unwrap_or(0),
                end: get(&m, "ChargeEndThreshold").unwrap_or(0),
            },
        })
    }

    async fn path_of(&self, id: &str) -> Result<OwnedObjectPath, PowerError> {
        let proxy = zbus::Proxy::new(&self.conn, UPOWER, UPOWER_PATH, UPOWER).await?;
        let paths: Vec<OwnedObjectPath> = proxy.call("EnumerateDevices", &()).await?;
        paths
            .into_iter()
            .find(|p| p.as_str().rsplit('/').next() == Some(id))
            .ok_or_else(|| PowerError::NotFound(format!("no device {id}")))
    }

    /// power-profiles-daemon, under whichever name this host carries it.
    async fn profiles_proxy(&self) -> Result<(zbus::fdo::PropertiesProxy<'static>, &'static str), PowerError> {
        let dbus = zbus::fdo::DBusProxy::new(&self.conn).await?;
        let names: Vec<String> = dbus.list_names().await?.into_iter().map(|n| n.to_string()).collect();
        let activatable: Vec<String> =
            dbus.list_activatable_names().await?.into_iter().map(|n| n.to_string()).collect();
        for (bus, path) in PROFILES {
            if names.iter().chain(activatable.iter()).any(|n| n == bus) {
                let p = zbus::fdo::PropertiesProxy::builder(&self.conn).destination(bus)?.path(path)?.build().await?;
                return Ok((p, bus));
            }
        }
        Err(PowerError::NotFound("this host has no power profile daemon".into()))
    }
}

/// Every PropertiesChanged UPower and the profile daemon send, and every device added or removed, is one
/// "something changed".
async fn listen(conn: Connection, tx: broadcast::Sender<()>) -> zbus::Result<()> {
    let mut streams = Vec::new();
    for (sender, namespace) in [(UPOWER, UPOWER_PATH), (PROFILES[0].0, PROFILES[0].1), (PROFILES[1].0, PROFILES[1].1)] {
        let rule = zbus::MatchRule::builder()
            .msg_type(zbus::message::Type::Signal)
            .sender(sender)?
            .path_namespace(namespace)?
            .build();
        streams.push(zbus::MessageStream::for_match_rule(rule, &conn, None).await?);
    }
    let mut all = futures_util::stream::select_all(streams);
    while let Some(msg) = all.next().await {
        if msg.is_ok() {
            let _ = tx.send(());
        }
    }
    Ok(())
}

#[async_trait]
impl PowerBackend for Upower {
    async fn supply(&self) -> Result<Supply, PowerError> {
        let proxy = zbus::Proxy::new(&self.conn, UPOWER, UPOWER_PATH, UPOWER).await?;
        let on_battery: bool = proxy.get_property("OnBattery").await?;
        let display: OwnedObjectPath = proxy.call("GetDisplayDevice", &()).await?;
        let mut battery = self.device(&display).await?;
        battery.id = "display".into();
        let mut physical = None;
        if battery.present {
            let paths: Vec<OwnedObjectPath> = proxy.call("EnumerateDevices", &()).await?;
            for p in paths.iter().filter(|p| p.as_str().contains("/battery_")) {
                if let Ok(d) = self.device(p).await {
                    if d.power_supply && d.kind == "battery" {
                        physical = Some(d);
                        break;
                    }
                }
            }
        }
        Ok(Supply { on_battery, battery, physical })
    }

    async fn devices(&self) -> Result<Vec<Device>, PowerError> {
        let proxy = zbus::Proxy::new(&self.conn, UPOWER, UPOWER_PATH, UPOWER).await?;
        let paths: Vec<OwnedObjectPath> = proxy.call("EnumerateDevices", &()).await?;
        let mut out = Vec::with_capacity(paths.len());
        for p in &paths {
            // A device removed between the two calls is not an error.
            if let Ok(d) = self.device(p).await {
                out.push(d);
            }
        }
        Ok(out)
    }

    async fn profiles(&self) -> Result<Profiles, PowerError> {
        let (p, bus) = self.profiles_proxy().await?;
        let iface = zbus::names::InterfaceName::try_from(bus).map_err(|e| PowerError::Bus(e.to_string()))?;
        let m = p.get_all(iface).await?;
        let available: Vec<HashMap<String, OwnedValue>> = get(&m, "Profiles").unwrap_or_default();
        Ok(Profiles {
            active: get(&m, "ActiveProfile").unwrap_or_default(),
            available: available.iter().filter_map(|e| get::<String>(e, "Profile")).collect(),
            degraded: get(&m, "PerformanceDegraded").unwrap_or_default(),
        })
    }

    async fn set_profile(&self, profile: &str) -> Result<(), PowerError> {
        let known = self.profiles().await?;
        if !known.available.iter().any(|p| p == profile) {
            return Err(PowerError::NotFound(format!(
                "no profile {profile}: this host offers {}",
                known.available.join(", ")
            )));
        }
        let (p, bus) = self.profiles_proxy().await?;
        let iface = zbus::names::InterfaceName::try_from(bus).map_err(|e| PowerError::Bus(e.to_string()))?;
        p.set(iface, "ActiveProfile", zvariant::Value::from(profile)).await?;
        Ok(())
    }

    async fn history(&self, device: &str, kind: &str, seconds: u32, points: u32) -> Result<Vec<Point>, PowerError> {
        let path = self.path_of(device).await?;
        let d = zbus::Proxy::new(&self.conn, UPOWER, path.as_str(), DEVICE).await?;
        let has: bool = d.get_property("HasHistory").await.unwrap_or(false);
        if !has {
            return Err(PowerError::NotFound(format!("UPower keeps no history of {device}")));
        }
        let mut list: Vec<(u32, f64, u32)> = d.call("GetHistory", &(kind, seconds, points)).await?;
        list.sort_by_key(|p| p.0);
        // A point of state unknown at zero is UPower's "no reading", never a battery gone flat.
        list.retain(|p| !(p.2 == 0 && p.1 == 0.0));
        Ok(list.into_iter().map(|(t, v, st)| Point { at_ms: t as u64 * 1000, value: v, state: state(st) }).collect())
    }

    async fn set_charge_limit(&self, device: &str, enabled: bool) -> Result<(), PowerError> {
        let path = self.path_of(device).await?;
        let d = zbus::Proxy::new(&self.conn, UPOWER, path.as_str(), DEVICE).await?;
        let supported: bool = d.get_property("ChargeThresholdSupported").await.unwrap_or(false);
        if !supported {
            return Err(PowerError::NotFound(format!("{device} has no charge limit this host can set")));
        }
        d.call::<_, _, ()>("EnableChargeThreshold", &(enabled)).await?;
        Ok(())
    }

    fn subscribe(&self) -> broadcast::Receiver<()> {
        self.changed.subscribe()
    }
}
