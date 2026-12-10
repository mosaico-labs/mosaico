pub mod version;

pub const BUILD_PROFILE: &str = env!("MOSAICOD_BUILD_PROFILE");
pub const BUILD_OPT_LEVEL: &str = env!("MOSAICOD_BUILD_OPT_LEVEL");
pub const BUILD_DEBUG: &str = env!("MOSAICOD_BUILD_DEBUG");
pub const BUILD_ARCH: &str = env!("MOSAICOD_BUILD_ARCH");

pub const SEMVER: &str = env!("CARGO_PKG_VERSION");
/// The version and commit of this build, e.g. `0.10.0-dev (904d7de5)`. See
/// [`version::describe`].
pub const VERSION: &str = env!("MOSAICOD_VERSION");
pub const BUILD_TIME: &str = env!("MOSAICOD_BUILD_TIME");

#[must_use]
pub fn version_description() -> &'static str {
    concat!(
        "version ",
        env!("MOSAICOD_VERSION"),
        "\n\nProfile:  ",
        env!("MOSAICOD_BUILD_PROFILE"),
        "-opt",
        env!("MOSAICOD_BUILD_OPT_LEVEL"),
        "\nArch:     ",
        env!("MOSAICOD_BUILD_ARCH"),
        "\nBuilt:    ",
        env!("MOSAICOD_BUILD_TIME"),
    )
}
