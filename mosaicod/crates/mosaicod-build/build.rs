use std::env;

use jiff::{Timestamp, fmt::rfc2822, tz::TimeZone};

#[path = "src/version.rs"]
mod version;

fn main() {
    let opt_level = env::var("OPT_LEVEL").unwrap();
    println!("cargo:rustc-env=MOSAICOD_BUILD_OPT_LEVEL={opt_level}");

    let debug = env::var("DEBUG").unwrap();
    println!("cargo:rustc-env=MOSAICOD_BUILD_DEBUG={debug}");

    let arch = env::var("CARGO_CFG_TARGET_ARCH").unwrap();
    let os = env::var("CARGO_CFG_TARGET_OS").unwrap();
    let target_env = env::var("CARGO_CFG_TARGET_ENV").unwrap_or_else(|_| "unknown".to_string());
    println!("cargo:rustc-env=MOSAICOD_BUILD_ARCH={os}-{arch}-{target_env}");

    let profile = env::var("PROFILE").unwrap();
    println!("cargo:rustc-env=MOSAICOD_BUILD_PROFILE={profile}");

    let build_time =
        rfc2822::to_string(&Timestamp::now().to_zoned_datetime(TimeZone::UTC)).unwrap();
    println!("cargo:rustc-env=MOSAICOD_BUILD_TIME={build_time}");

    let version = version::describe(env!("CARGO_PKG_VERSION"));
    println!("cargo:rustc-env=MOSAICOD_VERSION={version}");
}
