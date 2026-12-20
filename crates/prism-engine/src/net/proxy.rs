//! Installing a SOCKS proxy disables reqwest's own system proxy discovery.

use crate::request::ProxyConfig;

pub(super) fn skip_reason(proxy: &ProxyConfig) -> Option<&'static str> {
    match proxy {
        ProxyConfig::None => None,
        ProxyConfig::System => match system_proxy() {
            Some(false) => None,
            Some(true) => Some("a system or environment proxy is configured"),
            None => Some("could not verify the system proxy settings"),
        },
        _ => Some("an explicit proxy is configured"),
    }
}

fn system_proxy() -> Option<bool> {
    if env_proxy(|key| std::env::var_os(key)) {
        return Some(true);
    }
    platform_proxy()
}

fn env_proxy(get: impl Fn(&str) -> Option<std::ffi::OsString>) -> bool {
    [
        "HTTP_PROXY",
        "HTTPS_PROXY",
        "ALL_PROXY",
        "http_proxy",
        "https_proxy",
        "all_proxy",
    ]
    .into_iter()
    .any(|key| get(key).is_some_and(|value| !value.is_empty()))
}

#[cfg(windows)]
fn platform_proxy() -> Option<bool> {
    let settings = windows_registry::CURRENT_USER
        .open(r"Software\Microsoft\Windows\CurrentVersion\Internet Settings")
        .ok()?;
    if settings.get_u32("ProxyEnable").ok()? == 0 {
        return Some(false);
    }
    let server = settings.get_string("ProxyServer").ok()?;
    // An enabled proxy with incomplete settings is ambiguous. Leave it to reqwest.
    (!server.trim().is_empty()).then_some(true)
}

#[cfg(target_os = "macos")]
fn platform_proxy() -> Option<bool> {
    use system_configuration::core_foundation::{
        base::TCFType, number::CFNumber, string::CFString,
    };
    use system_configuration::dynamic_store::SCDynamicStoreBuilder;

    let settings = SCDynamicStoreBuilder::new("Prism").build()?.get_proxies()?;
    for key in [
        "HTTPEnable",
        "HTTPSEnable",
        "SOCKSEnable",
        "ProxyAutoConfigEnable",
        "ProxyAutoDiscoveryEnable",
    ] {
        if let Some(flag) = settings.find(CFString::new(key).as_concrete_TypeRef())
            && flag.downcast::<CFNumber>()?.to_i32()? != 0
        {
            return Some(true);
        }
    }
    Some(false)
}

#[cfg(not(any(windows, target_os = "macos")))]
fn platform_proxy() -> Option<bool> {
    Some(false)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn detects_proxy_environment_without_mutating_the_process() {
        for key in [
            "HTTP_PROXY",
            "https_proxy",
            "ALL_PROXY",
            "http_proxy",
            "HTTPS_PROXY",
            "all_proxy",
        ] {
            assert!(env_proxy(
                |name| (name == key).then(|| "http://proxy".into())
            ));
        }
        assert!(!env_proxy(|_| Some("".into())));
        assert!(!env_proxy(|_| None));
    }
}
