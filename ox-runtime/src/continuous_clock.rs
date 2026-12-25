use crate::Error;
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Stamp {
    version: u32,
    scheme: String,
    os_boot: String,
    ticks: u64,
    numer: u32,
    denom: u32,
}
impl Stamp {
    fn validate(&self) -> Result<(), Error> {
        if self.denom == 0 {
            return Err(Error::Custody(
                "continuous clock evidence unavailable".into(),
            ));
        }
        Ok(())
    }
    pub(crate) fn elapsed_ms(&self, current: &Self) -> Result<u64, Error> {
        self.validate()?;
        current.validate()?;
        if self.os_boot != current.os_boot
            || self.scheme != current.scheme
            || self.numer != current.numer
            || self.denom != current.denom
            || current.ticks < self.ticks
        {
            return Err(Error::Custody(
                "continuous clock boot/timebase/ordering mismatch".into(),
            ));
        }
        let numerator = u128::from(current.ticks - self.ticks) * u128::from(self.numer);
        let denominator = u128::from(self.denom) * 1_000_000;
        u64::try_from(numerator.div_ceil(denominator))
            .map_err(|_| Error::Custody("continuous elapsed overflow".into()))
    }
}
#[cfg(target_os = "macos")]
pub(crate) fn capture() -> Result<Stamp, Error> {
    #[repr(C)]
    struct Timebase {
        numer: u32,
        denom: u32,
    }
    unsafe extern "C" {
        fn mach_continuous_time() -> u64;
        fn mach_timebase_info(info: *mut Timebase) -> i32;
    }
    let mut boot = [0u8; 128];
    let mut size = boot.len();
    let mut base = Timebase { numer: 0, denom: 0 };
    let (status, ticks) = unsafe {
        if libc::sysctlbyname(
            c"kern.bootsessionuuid".as_ptr(),
            boot.as_mut_ptr().cast(),
            &mut size,
            std::ptr::null_mut(),
            0,
        ) != 0
        {
            return Err(Error::Custody("OS boot identity unavailable".into()));
        }
        (mach_timebase_info(&mut base), mach_continuous_time())
    };
    if status != 0 || size == 0 || size > boot.len() || boot[size - 1] != 0 {
        return Err(Error::Custody(
            "continuous timebase/boot response invalid".into(),
        ));
    }
    let os_boot = std::str::from_utf8(&boot[..size - 1])
        .map_err(|_| Error::Custody("invalid OS boot encoding".into()))?
        .to_owned();
    let stamp = Stamp {
        version: 1,
        scheme: "mach_continuous".into(),
        os_boot,
        ticks,
        numer: base.numer,
        denom: base.denom,
    };
    stamp.validate()?;
    Ok(stamp)
}
#[cfg(target_os = "linux")]
pub(crate) fn capture() -> Result<Stamp, Error> {
    let os_boot = std::fs::read_to_string("/proc/sys/kernel/random/boot_id")
        .map_err(|_| Error::Custody("OS boot identity unavailable".into()))?
        .trim()
        .to_owned();
    let mut value = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    if unsafe { libc::clock_gettime(libc::CLOCK_BOOTTIME, &mut value) } != 0
        || value.tv_sec < 0
        || value.tv_nsec < 0
        || value.tv_nsec >= 1_000_000_000
    {
        return Err(Error::Custody(
            "suspend-inclusive Linux clock unavailable".into(),
        ));
    }
    let ticks = u64::try_from(value.tv_sec)
        .ok()
        .and_then(|s| s.checked_mul(1_000_000_000))
        .and_then(|s| s.checked_add(value.tv_nsec as u64))
        .ok_or_else(|| Error::Custody("Linux continuous clock overflow".into()))?;
    let stamp = Stamp {
        version: 1,
        scheme: "linux_boottime".into(),
        os_boot,
        ticks,
        numer: 1,
        denom: 1,
    };
    stamp.validate()?;
    Ok(stamp)
}
#[cfg(windows)]
pub(crate) fn capture() -> Result<Stamp, Error> {
    let stamp = Stamp {
        version: 1,
        scheme: "windows_interrupt".into(),
        os_boot: ox_native::boot_identity()
            .map_err(|_| Error::Custody("OS boot identity unavailable".into()))?,
        ticks: u64::try_from(ox_native::since_boot().as_nanos())
            .map_err(|_| Error::Custody("Windows continuous clock overflow".into()))?,
        numer: 1,
        denom: 1,
    };
    stamp.validate()?;
    Ok(stamp)
}
#[cfg(not(any(target_os = "macos", target_os = "linux", windows)))]
pub(crate) fn capture() -> Result<Stamp, Error> {
    Err(Error::Custody(
        "suspend-inclusive clock backend unavailable on this platform".into(),
    ))
}

#[cfg(any(target_os = "macos", target_os = "linux", windows))]
pub(crate) fn broker_sample() -> Result<ox_host_wire::remote_broker::ClockSample, Error> {
    use ox_host_wire::{
        remote::DecimalU64,
        remote_broker::{ClockDomain, ClockSample, NativeClock},
    };
    let before = capture()?;
    let namespace_before = broker_time_namespace()?;
    let wall_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .ok()
        .and_then(|duration| u64::try_from(duration.as_millis()).ok())
        .ok_or_else(|| Error::Custody("broker wall-clock observation unavailable".into()))?;
    let after = capture()?;
    let namespace_after = broker_time_namespace()?;
    before.elapsed_ms(&after)?;
    if namespace_before != namespace_after {
        return Err(Error::Custody(
            "broker native clock namespace changed".into(),
        ));
    }
    let continuous_ns =
        u64::try_from(u128::from(after.ticks) * u128::from(after.numer) / u128::from(after.denom))
            .map_err(|_| Error::Custody("broker continuous clock overflow".into()))?;
    let clock = match after.scheme.as_str() {
        "mach_continuous" => NativeClock::MacosContinuousNs,
        "linux_boottime" => NativeClock::LinuxBoottimeNs,
        "windows_interrupt" => NativeClock::WindowsInterruptNs,
        _ => return Err(Error::Custody("broker clock scheme unavailable".into())),
    };
    Ok(ClockSample {
        domain: ClockDomain {
            clock,
            machine_boot_id: after.os_boot.to_ascii_lowercase(),
            namespace_identity: namespace_after,
        },
        continuous_ns: DecimalU64(continuous_ns),
        wall_ms: DecimalU64(wall_ms),
    })
}

#[cfg(any(target_os = "macos", windows))]
fn broker_time_namespace() -> Result<Option<String>, Error> {
    Ok(None)
}

#[cfg(target_os = "linux")]
fn broker_time_namespace() -> Result<Option<String>, Error> {
    use std::os::unix::fs::MetadataExt;
    let identity = std::fs::metadata("/proc/self/ns/time")
        .map_err(|_| Error::Custody("broker time namespace identity unavailable".into()))?;
    Ok(Some(format!(
        "linux-time-ns:{}:{}",
        identity.dev(),
        identity.ino()
    )))
}

#[cfg(not(any(target_os = "macos", target_os = "linux", windows)))]
pub(crate) fn broker_sample() -> Result<ox_host_wire::remote_broker::ClockSample, Error> {
    Err(Error::Custody(
        "broker native clock is unsupported on this platform".into(),
    ))
}

